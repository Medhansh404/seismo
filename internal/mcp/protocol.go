package mcp

import (
	"encoding/json"
	"io"
	"time"

	"github.com/Medhansh404/seismo/internal/ingest"
)

const (
	ProtocolVersion       = "2024-11-05"
	ErrCodeParse          = -32700
	ErrCodeInvalidRequest = -32600
	ErrCodeMethodNotFound = -32601
	ErrCodeInvalidParams  = -32602
	ErrCodeInternal       = -32603
)

// Request represents an incoming JSON-RPC 2.0 request or notification.
type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// Response represents an outgoing JSON-RPC 2.0 response.
type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

// RPCError carries a JSON-RPC 2.0 error payload.
type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

// Tool describes one MCP tool exposed via tools/list.
type Tool struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
}

// TextContent is a single text item inside a CallToolResult.
type TextContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// CallToolParams holds the arguments for a tools/call request.
type CallToolParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

// CallToolResult is the MCP tool execution result envelope.
type CallToolResult struct {
	Content []TextContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

// ServerConfig configures default trace sources and I/O for the stdio MCP server.
type ServerConfig struct {
	DefaultFile          string
	DefaultBackend       string
	DefaultTraceID       string
	DefaultURL           string
	Connector            ingest.Connector
	IdleThreshold        time.Duration
	Stderr               io.Writer
	AnalyticsConfigDir   string
	DiagnosticsConfigDir string
	DisableAnalytics     bool
}
