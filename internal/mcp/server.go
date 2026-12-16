package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/Medhansh404/seismo/internal/version"
)

const maxLineBytes = 4 * 1024 * 1024

var nullID = json.RawMessage("null")

// Server handles newline-delimited JSON-RPC 2.0 MCP requests over stdio.
type Server struct {
	cfg        ServerConfig
	dispatcher *Dispatcher
	writeMu    sync.Mutex
}

type initializeResult struct {
	ProtocolVersion string             `json:"protocolVersion"`
	Capabilities    serverCapabilities `json:"capabilities"`
	ServerInfo      serverInfo         `json:"serverInfo"`
}

type serverCapabilities struct {
	Tools struct{} `json:"tools"`
}

type serverInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type toolsListResult struct {
	Tools []Tool `json:"tools"`
}

// NewServer constructs a zero-port stdio MCP server backed by a tool dispatcher.
func NewServer(cfg ServerConfig) *Server {
	return &Server{
		cfg:        cfg,
		dispatcher: NewDispatcher(cfg),
	}
}

// Serve reads JSON-RPC 2.0 lines from r and writes compact responses to w until EOF or cancellation.
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), maxLineBytes)

	for {
		if ctx.Err() != nil {
			return nil
		}
		if !scanner.Scan() {
			if err := scanner.Err(); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			return nil
		}

		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}

		resp, emit := s.handleLine(ctx, line)
		if !emit {
			continue
		}
		if err := s.writeResponse(w, resp); err != nil {
			return err
		}
	}
}

func (s *Server) handleLine(ctx context.Context, line []byte) (Response, bool) {
	var req Request
	if err := json.Unmarshal(line, &req); err != nil {
		s.logf("mcp parse error: %v", err)
		return errorResponse(nullID, ErrCodeParse, "parse error"), true
	}

	if strings.HasPrefix(req.Method, "notifications/") || len(bytes.TrimSpace(req.ID)) == 0 {
		return Response{}, false
	}

	if req.JSONRPC != "2.0" {
		return errorResponse(req.ID, ErrCodeInvalidRequest, "invalid jsonrpc version"), true
	}

	switch req.Method {
	case "initialize":
		return okResponse(req.ID, initializeResult{
			ProtocolVersion: ProtocolVersion,
			Capabilities:    serverCapabilities{Tools: struct{}{}},
			ServerInfo:      serverInfo{Name: "seismo", Version: version.Version},
		}), true
	case "ping":
		return okResponse(req.ID, struct{}{}), true
	case "tools/list":
		return okResponse(req.ID, toolsListResult{Tools: ToolDefinitions()}), true
	case "tools/call":
		return s.handleToolCall(ctx, req), true
	default:
		return errorResponse(req.ID, ErrCodeMethodNotFound, fmt.Sprintf("method not found: %s", req.Method)), true
	}
}

func (s *Server) handleToolCall(ctx context.Context, req Request) Response {
	if len(bytes.TrimSpace(req.Params)) == 0 {
		return errorResponse(req.ID, ErrCodeInvalidParams, "missing params")
	}
	var params CallToolParams
	if err := json.Unmarshal(req.Params, &params); err != nil {
		return errorResponse(req.ID, ErrCodeInvalidParams, "invalid params")
	}
	if strings.TrimSpace(params.Name) == "" {
		return errorResponse(req.ID, ErrCodeInvalidParams, "missing tool name")
	}
	return okResponse(req.ID, s.dispatcher.Call(ctx, params.Name, params.Arguments))
}

func (s *Server) writeResponse(w io.Writer, resp Response) error {
	payload, err := json.Marshal(resp)
	if err != nil {
		s.logf("mcp marshal error: %v", err)
		return err
	}
	payload = append(payload, '\n')

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err = w.Write(payload)
	return err
}

func (s *Server) logf(format string, args ...any) {
	if s.cfg.Stderr == nil {
		return
	}
	fmt.Fprintf(s.cfg.Stderr, format+"\n", args...)
}

func okResponse(id json.RawMessage, result any) Response {
	return Response{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	}
}

func errorResponse(id json.RawMessage, code int, msg string) Response {
	return Response{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &RPCError{Code: code, Message: msg},
	}
}
