package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/Medhansh404/seismo/internal/analytics"
	"github.com/Medhansh404/seismo/internal/diagnostics"
	"github.com/Medhansh404/seismo/internal/version"
)

const maxLineBytes = 4 * 1024 * 1024

var nullID = json.RawMessage("null")

// Server handles newline-delimited JSON-RPC 2.0 MCP requests over stdio.
type Server struct {
	cfg           ServerConfig
	dispatcher    *Dispatcher
	recorder      *analytics.MCPRecorder
	diagConfigDir string
	writeMu       sync.Mutex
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

type toolAnalyticsArgs struct {
	File          string `json:"file"`
	Backend       string `json:"backend"`
	Trace         string `json:"trace"`
	Base          string `json:"base"`
	Head          string `json:"head"`
	BaseTrace     string `json:"base_trace"`
	HeadTrace     string `json:"head_trace"`
	IdleThreshold string `json:"idle_threshold"`
	Format        string `json:"format"`
	Fast          *bool  `json:"fast"`
	By            string `json:"by"`
	Limit         *int   `json:"limit"`
	ToSpan        string `json:"to_span"`
	Before        int    `json:"before"`
	After         int    `json:"after"`
	NoRedact      *bool  `json:"no_redact"`
}

// NewServer constructs a zero-port stdio MCP server backed by a tool dispatcher.
func NewServer(cfg ServerConfig) *Server {
	var rec *analytics.MCPRecorder
	if !cfg.DisableAnalytics {
		rec = analytics.NewMCPRecorder(analytics.NewStore(cfg.AnalyticsConfigDir))
	}
	return &Server{
		cfg:           cfg,
		dispatcher:    NewDispatcher(cfg),
		recorder:      rec,
		diagConfigDir: cfg.DiagnosticsConfigDir,
	}
}

// Close releases background dispatcher resources.
func (s *Server) Close() {
	if s == nil || s.dispatcher == nil {
		return
	}
	s.dispatcher.Close()
}

// Serve reads JSON-RPC 2.0 lines from r and writes compact responses to w until EOF or cancellation.
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	defer s.Close()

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

func (s *Server) handleLine(ctx context.Context, line []byte) (resp Response, emit bool) {
	var req Request
	defer func() {
		if r := recover(); r != nil {
			_, _, _ = diagnostics.SaveCrash(s.diagConfigDir, "mcp", req.Method, r, debug.Stack())
			s.logf("mcp panic: %s", diagnostics.ScrubText(fmt.Sprint(r), 256))
			id := req.ID
			if len(bytes.TrimSpace(id)) == 0 {
				id = nullID
			}
			resp = errorResponse(id, ErrCodeInternal, "internal error")
			emit = true
		}
	}()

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
		// Explicitly ignore req.Params / clientInfo; never read or store client identity.
		s.recorder.ResetSession()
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

	start := time.Now()
	var res CallToolResult
	var panicked bool
	func() {
		defer func() {
			if r := recover(); r != nil {
				panicked = true
				_, _, _ = diagnostics.SaveCrash(s.diagConfigDir, "mcp", params.Name, r, debug.Stack())
				s.logf("mcp tool %q panic: %s", diagnostics.ScrubText(params.Name, 64), diagnostics.ScrubText(fmt.Sprint(r), 256))
			}
		}()
		res = s.dispatcher.Call(ctx, params.Name, params.Arguments)
	}()
	durMs := time.Since(start).Milliseconds()

	if panicked {
		s.recordToolCall(params.Name, params.Arguments, durMs, false, "internal")
		return errorResponse(req.ID, ErrCodeInternal, "internal tool error")
	}

	errKind := "none"
	if res.IsError {
		errKind = classifyToolErrorResult(res)
	}
	s.recordToolCall(params.Name, params.Arguments, durMs, !res.IsError, errKind)
	return okResponse(req.ID, res)
}

func (s *Server) recordToolCall(name string, rawArgs json.RawMessage, durMs int64, ok bool, errKind string) {
	if s.recorder == nil {
		return
	}
	tool := analytics.NormalizeTool(name)
	if tool == "" {
		return
	}
	sourceKind, targetKey, flags := s.extractToolAnalytics(tool, rawArgs)
	_ = s.recorder.Record(analytics.CallInput{
		Tool:       tool,
		TargetKey:  targetKey,
		DurationMs: durMs,
		OK:         ok,
		ErrorKind:  errKind,
		SourceKind: sourceKind,
		Flags:      flags,
	})
}

func (s *Server) extractToolAnalytics(tool string, raw json.RawMessage) (string, string, analytics.CallFlags) {
	var a toolAnalyticsArgs
	_ = decodeArgs(raw, &a)

	var sourceKind, targetKey string
	if tool == "diff" {
		baseFile := firstNonEmpty(a.Base, a.File)
		headFile := strings.TrimSpace(a.Head)
		baseTrace := strings.TrimSpace(a.BaseTrace)
		headTrace := strings.TrimSpace(a.HeadTrace)
		if baseFile == "" && baseTrace == "" {
			baseFile = strings.TrimSpace(s.cfg.DefaultFile)
			baseTrace = strings.TrimSpace(s.cfg.DefaultTraceID)
		}
		hasFile := baseFile != "" || headFile != ""
		backend := strings.TrimSpace(a.Backend)
		if backend == "" && !hasFile {
			backend = s.defaultBackendName()
		}
		sourceKind = analytics.NormalizeSourceKind(backend, hasFile)
		if hasFile {
			targetKey = "diff:file:" + cleanOptionalPath(baseFile) + "->" + cleanOptionalPath(headFile)
		} else if backend != "" || baseTrace != "" || headTrace != "" {
			targetKey = "diff:backend:" + strings.ToLower(backend) + ":" + baseTrace + "->" + headTrace
		}
	} else {
		file := strings.TrimSpace(a.File)
		backend := strings.TrimSpace(a.Backend)
		trace := strings.TrimSpace(a.Trace)
		if file == "" && backend == "" && trace == "" {
			file = strings.TrimSpace(s.cfg.DefaultFile)
		}
		hasFile := file != ""
		effectiveBackend := backend
		if effectiveBackend == "" && (!hasFile || trace != "") {
			effectiveBackend = s.defaultBackendName()
		}
		effectiveTrace := firstNonEmpty(trace, s.cfg.DefaultTraceID)
		sourceKind = analytics.NormalizeSourceKind(effectiveBackend, hasFile)
		if effectiveBackend != "" && (!hasFile || trace != "") {
			targetKey = "backend:" + strings.ToLower(effectiveBackend) + ":" + effectiveTrace
		} else if hasFile {
			targetKey = "file:" + cleanOptionalPath(file)
		} else if effectiveBackend != "" {
			targetKey = "backend:" + strings.ToLower(effectiveBackend) + ":" + effectiveTrace
		}
	}

	var flags analytics.CallFlags
	if f := strings.TrimSpace(a.Format); f != "" {
		flags.Format = f
	}
	if tool == "hotspots" && strings.TrimSpace(a.By) != "" {
		flags.HotspotsBy = a.By
	}
	if tool == "slice" {
		switch {
		case strings.TrimSpace(a.ToSpan) != "":
			flags.SliceMode = "range"
		case a.Before > 0 || a.After > 0:
			flags.SliceMode = "window"
		default:
			flags.SliceMode = "single"
		}
		if a.NoRedact != nil {
			v := *a.NoRedact
			flags.NoRedact = &v
		}
	}
	if tool == "triage" && a.Fast != nil {
		v := *a.Fast
		flags.Fast = &v
	}
	if a.Limit != nil && *a.Limit > 0 {
		v := true
		flags.HasLimit = &v
	}
	if strings.TrimSpace(a.IdleThreshold) != "" {
		v := true
		flags.HasThreshold = &v
	}
	return sourceKind, targetKey, flags
}

func (s *Server) defaultBackendName() string {
	if s.cfg.Connector != nil {
		return s.cfg.Connector.Name()
	}
	return strings.TrimSpace(s.cfg.DefaultBackend)
}

func cleanOptionalPath(p string) string {
	if p == "" {
		return ""
	}
	return filepath.Clean(p)
}

func classifyToolErrorResult(res CallToolResult) string {
	if !res.IsError {
		return "none"
	}
	if len(res.Content) == 0 || strings.TrimSpace(res.Content[0].Text) == "" {
		return "internal"
	}
	return analytics.ClassifyError(errors.New(res.Content[0].Text))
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
