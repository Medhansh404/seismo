package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/version"
)

const testTracePath = "../../testdata/traces/multiday_agent.jsonl"

type rawRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

func TestServerServeSession(t *testing.T) {
	pr, pw := io.Pipe()
	var stdout, stderr bytes.Buffer

	srv := NewServer(ServerConfig{
		DefaultFile: testTracePath,
		Stderr:      &stderr,
	})

	requests := []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":"ignored-notify","method":"notifications/cancelled"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"triage","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"errors","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"graph","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"span","arguments":{"span_id":"span-002"}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"sql","arguments":{"query":"SELECT span_id, name FROM spans LIMIT 3"}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"slice","arguments":{"span_id":"span-002"}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"ping"}`,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(context.Background(), pr, &stdout)
	}()

	for _, line := range requests {
		if _, err := io.WriteString(pw, line+"\n"); err != nil {
			t.Fatalf("write request: %v", err)
		}
	}
	if err := pw.Close(); err != nil {
		t.Fatalf("close pipe: %v", err)
	}

	if err := <-errCh; err != nil {
		t.Fatalf("Serve returned error on clean EOF: %v", err)
	}

	responses := parseResponseLines(t, stdout.Bytes())
	if len(responses) != 9 {
		t.Fatalf("expected 9 responses (notifications omitted), got %d:\n%s", len(responses), stdout.String())
	}

	assertInitializeResponse(t, responses[0])
	assertToolsListResponse(t, responses[1])

	toolIDs := []string{"3", "4", "5", "6", "7", "8"}
	for i, wantID := range toolIDs {
		resp := responses[i+2]
		assertValidID(t, resp, wantID)
		if resp.Error != nil {
			t.Fatalf("tool call id=%s returned RPC error: %+v", wantID, resp.Error)
		}
		var callRes CallToolResult
		if err := json.Unmarshal(resp.Result, &callRes); err != nil {
			t.Fatalf("unmarshal tool call id=%s result: %v", wantID, err)
		}
		if callRes.IsError {
			t.Fatalf("tool call id=%s returned tool error: %+v", wantID, callRes.Content)
		}
		if len(callRes.Content) == 0 || strings.TrimSpace(callRes.Content[0].Text) == "" {
			t.Fatalf("tool call id=%s returned empty content", wantID)
		}
	}

	pingResp := responses[8]
	assertValidID(t, pingResp, "9")
	if pingResp.Error != nil {
		t.Fatalf("ping returned error: %+v", pingResp.Error)
	}
	if strings.TrimSpace(string(pingResp.Result)) != "{}" {
		t.Fatalf("expected ping result {}, got %s", string(pingResp.Result))
	}
}

func TestServerServeErrors(t *testing.T) {
	input := strings.Join([]string{
		`{not valid json`,
		`{"jsonrpc":"2.0","id":10,"method":"unknown/method"}`,
		`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":"bad"}`,
		`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"arguments":{}}}`,
		`{"jsonrpc":"2.0","id":13,"method":"tools/call"}`,
		`{"jsonrpc":"1.0","id":14,"method":"ping"}`,
		``,
	}, "\n") + "\n"

	var stdout, stderr bytes.Buffer
	srv := NewServer(ServerConfig{
		DefaultFile: testTracePath,
		Stderr:      &stderr,
	})

	if err := srv.Serve(context.Background(), strings.NewReader(input), &stdout); err != nil {
		t.Fatalf("Serve returned error: %v", err)
	}

	responses := parseResponseLines(t, stdout.Bytes())
	if len(responses) != 6 {
		t.Fatalf("expected 6 error responses, got %d:\n%s", len(responses), stdout.String())
	}

	cases := []struct {
		id   string
		code int
	}{
		{id: "null", code: ErrCodeParse},
		{id: "10", code: ErrCodeMethodNotFound},
		{id: "11", code: ErrCodeInvalidParams},
		{id: "12", code: ErrCodeInvalidParams},
		{id: "13", code: ErrCodeInvalidParams},
		{id: "14", code: ErrCodeInvalidRequest},
	}

	for i, tc := range cases {
		resp := responses[i]
		assertValidID(t, resp, tc.id)
		if resp.Error == nil {
			t.Fatalf("case %d (id=%s): expected error, got result=%s", i, tc.id, string(resp.Result))
		}
		if resp.Error.Code != tc.code {
			t.Fatalf("case %d (id=%s): expected code %d, got %d (%s)", i, tc.id, tc.code, resp.Error.Code, resp.Error.Message)
		}
	}

	if stderr.Len() == 0 {
		t.Fatalf("expected parse error diagnostic on stderr")
	}
}

func TestServerContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var stdout bytes.Buffer
	srv := NewServer(ServerConfig{DefaultFile: testTracePath})
	if err := srv.Serve(ctx, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n"), &stdout); err != nil {
		t.Fatalf("expected nil on canceled context, got %v", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("expected no output on canceled context, got %q", stdout.String())
	}
}

func parseResponseLines(t *testing.T, data []byte) []rawRPCResponse {
	t.Helper()
	var out []rawRPCResponse
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var resp rawRPCResponse
		if err := json.Unmarshal(line, &resp); err != nil {
			t.Fatalf("invalid JSON-RPC line %q: %v", string(line), err)
		}
		if resp.JSONRPC != "2.0" {
			t.Fatalf("expected jsonrpc 2.0, got %q in line %q", resp.JSONRPC, string(line))
		}
		out = append(out, resp)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan responses: %v", err)
	}
	return out
}

func assertValidID(t *testing.T, resp rawRPCResponse, want string) {
	t.Helper()
	if strings.TrimSpace(string(resp.ID)) != want {
		t.Fatalf("expected id %s, got %s", want, string(resp.ID))
	}
}

func assertInitializeResponse(t *testing.T, resp rawRPCResponse) {
	t.Helper()
	assertValidID(t, resp, "1")
	if resp.Error != nil {
		t.Fatalf("initialize error: %+v", resp.Error)
	}
	var initRes struct {
		ProtocolVersion string                 `json:"protocolVersion"`
		Capabilities    map[string]interface{} `json:"capabilities"`
		ServerInfo      struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"serverInfo"`
	}
	if err := json.Unmarshal(resp.Result, &initRes); err != nil {
		t.Fatalf("unmarshal initialize result: %v", err)
	}
	if initRes.ProtocolVersion != ProtocolVersion {
		t.Fatalf("expected protocolVersion %q, got %q", ProtocolVersion, initRes.ProtocolVersion)
	}
	if _, ok := initRes.Capabilities["tools"]; !ok {
		t.Fatalf("expected capabilities.tools in %s", string(resp.Result))
	}
	if initRes.ServerInfo.Name != "seismo" || initRes.ServerInfo.Version != version.Version {
		t.Fatalf("unexpected serverInfo: %+v", initRes.ServerInfo)
	}
}

func assertToolsListResponse(t *testing.T, resp rawRPCResponse) {
	t.Helper()
	assertValidID(t, resp, "2")
	if resp.Error != nil {
		t.Fatalf("tools/list error: %+v", resp.Error)
	}
	var listRes struct {
		Tools []Tool `json:"tools"`
	}
	if err := json.Unmarshal(resp.Result, &listRes); err != nil {
		t.Fatalf("unmarshal tools/list result: %v", err)
	}
	if len(listRes.Tools) != 10 {
		t.Fatalf("expected 10 tools, got %d", len(listRes.Tools))
	}
}

type mockRemoteTriager struct {
	remoteCalls int
	fetchCalls  int
	estimate    ingest.TraceEstimate
}

func (m *mockRemoteTriager) Name() string { return "langfuse-ch" }
func (m *mockRemoteTriager) ListTraces(context.Context, ingest.ListOptions) ([]ingest.TraceMeta, error) {
	return nil, nil
}
func (m *mockRemoteTriager) FetchHeaders(context.Context, string) ([]model.SpanHeader, error) {
	m.fetchCalls++
	return nil, nil
}
func (m *mockRemoteTriager) FetchPayload(context.Context, model.PayloadRef) (ingest.RawPayload, error) {
	return ingest.RawPayload{}, nil
}
func (m *mockRemoteTriager) EstimateFetch(context.Context, string) (ingest.TraceEstimate, error) {
	return m.estimate, nil
}
func (m *mockRemoteTriager) TriageRemote(_ context.Context, traceID string, _ ingest.RemoteTriageOptions) (model.TraceSummary, error) {
	m.remoteCalls++
	return model.TraceSummary{
		TraceID:        traceID,
		SpanCount:      50000,
		ErrorCount:     3,
		WallDuration:   2 * time.Minute,
		ActiveDuration: 2 * time.Minute,
		CostUSD:        2.5,
		Approximate:    true,
	}, nil
}

func TestTriageFastUsesRemoteTriager(t *testing.T) {
	mock := &mockRemoteTriager{}
	d := NewDispatcher(ServerConfig{
		Connector:      mock,
		DefaultTraceID: "tr-remote-1",
	})
	res := d.Call(context.Background(), "triage", json.RawMessage(`{"fast":true}`))
	if res.IsError {
		t.Fatalf("fast triage returned error: %+v", res.Content)
	}
	if mock.remoteCalls != 1 || mock.fetchCalls != 0 {
		t.Fatalf("remoteCalls=%d fetchCalls=%d, want 1 and 0", mock.remoteCalls, mock.fetchCalls)
	}
	if len(res.Content) == 0 || !strings.Contains(res.Content[0].Text, "[approximate]") {
		t.Fatalf("expected [approximate] marker, got %+v", res.Content)
	}
}

func TestMCPTriageAutoFastOnLargeV1Trace(t *testing.T) {
	mock := &mockRemoteTriager{
		estimate: ingest.TraceEstimate{
			TotalSpans: 33736,
			TotalPages: 338,
			Estimated:  28 * time.Minute,
			APIMode:    "v1",
		},
	}
	d := NewDispatcher(ServerConfig{
		Connector:      mock,
		DefaultTraceID: "tr-huge-v1",
	})
	res := d.Call(context.Background(), "triage", json.RawMessage(`{}`))
	if res.IsError {
		t.Fatalf("auto-fast triage returned error: %+v", res.Content)
	}
	if mock.remoteCalls != 1 || mock.fetchCalls != 0 {
		t.Fatalf("expected auto-fast remoteCalls=1 fetchCalls=0, got %d / %d", mock.remoteCalls, mock.fetchCalls)
	}
	if len(res.Content) == 0 || !strings.Contains(res.Content[0].Text, "auto-fast mode") || !strings.Contains(res.Content[0].Text, "slice(span_id=...)") {
		t.Fatalf("expected auto-fast guidance note, got %+v", res.Content)
	}
}
