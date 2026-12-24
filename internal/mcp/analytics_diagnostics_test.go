package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Medhansh404/seismo/internal/analytics"
	"github.com/Medhansh404/seismo/internal/diagnostics"
	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/model"
)

type panickingConnector struct {
	name string
	msg  string
}

func (p panickingConnector) Name() string { return p.name }
func (p panickingConnector) ListTraces(context.Context, ingest.ListOptions) ([]ingest.TraceMeta, error) {
	return nil, nil
}
func (p panickingConnector) FetchHeaders(context.Context, string) ([]model.SpanHeader, error) {
	panic(p.msg)
}
func (p panickingConnector) FetchPayload(context.Context, model.PayloadRef) (ingest.RawPayload, error) {
	panic(p.msg)
}

func clearAnalyticsOptOutEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DO_NOT_TRACK", "")
	t.Setenv("SEISMO_NO_ANALYTICS", "")
}

func readAllFilesContent(t *testing.T, root string) string {
	t.Helper()
	var b strings.Builder
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		data, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		b.Write(data)
		b.WriteByte('\n')
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return b.String()
}

func TestMCPAnalyticsSessionAndTargetSlots(t *testing.T) {
	clearAnalyticsOptOutEnv(t)
	analyticsDir := t.TempDir()
	diagDir := t.TempDir()

	clientSentinel := "SECRET_CLIENT_" + "AGENT_IDENTITY"
	sqlSentinel := "SELECT span_id, name FROM spans WHERE name != 'PRIVATE_QUERY_MARKER' LIMIT 2"

	requests := []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"` + clientSentinel + `","version":"9.9.9"}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"triage","arguments":{"idle_threshold":"5m"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"hotspots","arguments":{"by":"tokens","limit":3}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"slice","arguments":{"file":"` + testHealthyTrace + `","span_id":"span-001","before":1,"after":1,"no_redact":true}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"` + clientSentinel + `_2","version":"9.9.9"}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"sql","arguments":{"query":"` + sqlSentinel + `","limit":2}}}`,
	}

	var stdout, stderr bytes.Buffer
	srv := NewServer(ServerConfig{
		DefaultFile:          testMultidayTrace,
		Stderr:               &stderr,
		AnalyticsConfigDir:   analyticsDir,
		DiagnosticsConfigDir: diagDir,
	})
	if err := srv.Serve(context.Background(), strings.NewReader(strings.Join(requests, "\n")+"\n"), &stdout); err != nil {
		t.Fatalf("Serve: %v", err)
	}

	responses := parseResponseLines(t, stdout.Bytes())
	if len(responses) != len(requests) {
		t.Fatalf("expected %d responses, got %d", len(requests), len(responses))
	}
	for _, resp := range responses {
		if resp.Error != nil {
			t.Fatalf("unexpected RPC error on id=%s: %+v", string(resp.ID), resp.Error)
		}
	}

	store := analytics.NewStore(analyticsDir)
	summary, err := store.Summary()
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if summary.TotalSessions != 2 || summary.MCPSessions != 2 || summary.CLISessions != 0 {
		t.Fatalf("expected 2 MCP sessions, got total=%d mcp=%d cli=%d", summary.TotalSessions, summary.MCPSessions, summary.CLISessions)
	}
	if summary.TotalCalls != 4 {
		t.Fatalf("expected 4 total calls, got %d", summary.TotalCalls)
	}

	var firstSess, secondSess *analytics.SessionRecord
	for i := range summary.Sessions {
		sess := &summary.Sessions[i]
		switch len(sess.Calls) {
		case 3:
			firstSess = sess
		case 1:
			secondSess = sess
		}
	}
	if firstSess == nil || secondSess == nil {
		t.Fatalf("expected sessions with 3 and 1 calls, got %+v", summary.Sessions)
	}

	if firstSess.Calls[0].Seq != 1 || firstSess.Calls[1].Seq != 2 || firstSess.Calls[2].Seq != 3 {
		t.Fatalf("expected seq 1,2,3, got %d,%d,%d", firstSess.Calls[0].Seq, firstSess.Calls[1].Seq, firstSess.Calls[2].Seq)
	}
	if firstSess.Calls[0].TargetSlot != 1 || firstSess.Calls[1].TargetSlot != 1 || firstSess.Calls[2].TargetSlot != 2 {
		t.Fatalf("expected target_slot 1,1,2, got %d,%d,%d",
			firstSess.Calls[0].TargetSlot, firstSess.Calls[1].TargetSlot, firstSess.Calls[2].TargetSlot)
	}
	if firstSess.Calls[0].Tool != "triage" || firstSess.Calls[0].Flags.HasThreshold == nil || !*firstSess.Calls[0].Flags.HasThreshold {
		t.Fatalf("unexpected triage call record: %+v", firstSess.Calls[0])
	}
	if firstSess.Calls[1].Tool != "hotspots" || firstSess.Calls[1].Flags.HotspotsBy != "tokens" || firstSess.Calls[1].Flags.HasLimit == nil || !*firstSess.Calls[1].Flags.HasLimit {
		t.Fatalf("unexpected hotspots call record: %+v", firstSess.Calls[1])
	}
	if firstSess.Calls[2].Tool != "slice" || firstSess.Calls[2].Flags.SliceMode != "window" || firstSess.Calls[2].Flags.NoRedact == nil || !*firstSess.Calls[2].Flags.NoRedact {
		t.Fatalf("unexpected slice call record: %+v", firstSess.Calls[2])
	}
	if secondSess.Calls[0].Seq != 1 || secondSess.Calls[0].Tool != "sql" || secondSess.Calls[0].TargetSlot != 1 {
		t.Fatalf("unexpected second session call: %+v", secondSess.Calls[0])
	}

	rawOnDisk := readAllFilesContent(t, analyticsDir)
	summaryJSON, err := json.Marshal(summary)
	if err != nil {
		t.Fatalf("marshal summary: %v", err)
	}
	combined := rawOnDisk + "\n" + string(summaryJSON)
	for _, forbidden := range []string{
		clientSentinel,
		"multiday_agent.jsonl",
		"healthy_baseline.jsonl",
		"PRIVATE_QUERY_MARKER",
		"span-001",
	} {
		if strings.Contains(combined, forbidden) {
			t.Fatalf("analytics output leaked forbidden token %q", forbidden)
		}
	}
}

func TestMCPPanicRecoveryAndCrashScrubbing(t *testing.T) {
	clearAnalyticsOptOutEnv(t)
	analyticsDir := t.TempDir()
	diagDir := t.TempDir()

	synthSecret := "sk-" + "live-" + strings.Repeat("q", 24)
	synthPass := "pw" + "_secret_987"
	synthToken := "tok" + "_query_555"
	panicMsg := "boom key=" + synthSecret + " path=/Users/alice/private/trace.jsonl url=https://admin:" + synthPass + "@api.example.com/v1?token=" + synthToken

	requests := []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"triage","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"ping"}`,
	}

	var stdout, stderr bytes.Buffer
	srv := NewServer(ServerConfig{
		Connector:            panickingConnector{name: "langfuse", msg: panicMsg},
		DefaultTraceID:       "trace-sensitive-id-001",
		Stderr:               &stderr,
		AnalyticsConfigDir:   analyticsDir,
		DiagnosticsConfigDir: diagDir,
	})
	if err := srv.Serve(context.Background(), strings.NewReader(strings.Join(requests, "\n")+"\n"), &stdout); err != nil {
		t.Fatalf("Serve: %v", err)
	}

	responses := parseResponseLines(t, stdout.Bytes())
	if len(responses) != 3 {
		t.Fatalf("expected 3 cleanly framed responses, got %d:\n%s", len(responses), stdout.String())
	}
	assertInitializeResponse(t, responses[0])

	panicResp := responses[1]
	assertValidID(t, panicResp, "2")
	if panicResp.Error == nil || panicResp.Error.Code != ErrCodeInternal {
		t.Fatalf("expected JSON-RPC -32603 error, got %+v", panicResp)
	}

	pingResp := responses[2]
	assertValidID(t, pingResp, "3")
	if pingResp.Error != nil || strings.TrimSpace(string(pingResp.Result)) != "{}" {
		t.Fatalf("expected ping to succeed after panic, got %+v", pingResp)
	}

	crash, count, err := diagnostics.LatestCrash(diagDir)
	if err != nil {
		t.Fatalf("LatestCrash: %v", err)
	}
	if count != 1 || crash == nil {
		t.Fatalf("expected 1 crash report, got count=%d crash=%+v", count, crash)
	}
	if crash.Surface != "mcp" || crash.Command != "triage" || strings.TrimSpace(crash.Stack) == "" {
		t.Fatalf("unexpected crash metadata: %+v", crash)
	}

	crashDisk := readAllFilesContent(t, diagDir)
	for _, forbidden := range []string{synthSecret, synthPass, synthToken, "/Users/alice/"} {
		if strings.Contains(crashDisk, forbidden) {
			t.Fatalf("crash report leaked sensitive token %q", forbidden)
		}
		if strings.Contains(stderr.String(), forbidden) {
			t.Fatalf("stderr panic log leaked sensitive token %q", forbidden)
		}
	}

	summary, err := analytics.NewStore(analyticsDir).Summary()
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if summary.TotalCalls != 1 || len(summary.Sessions) != 1 {
		t.Fatalf("expected 1 recorded call, got total=%d sessions=%d", summary.TotalCalls, len(summary.Sessions))
	}
	rec := summary.Sessions[0].Calls[0]
	if rec.OK || rec.ErrorKind != "internal" || rec.SourceKind != "langfuse" {
		t.Fatalf("unexpected panicked call record: %+v", rec)
	}
}

func TestMCPAnalyticsOptOutZeroWrite(t *testing.T) {
	cases := []struct {
		name    string
		envKey  string
		envVal  string
		disable bool
	}{
		{name: "DO_NOT_TRACK", envKey: "DO_NOT_TRACK", envVal: "1"},
		{name: "SEISMO_NO_ANALYTICS", envKey: "SEISMO_NO_ANALYTICS", envVal: "1"},
		{name: "DisableAnalytics_config", disable: true},
	}

	requests := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"triage","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"errors","arguments":{}}}`,
	}, "\n") + "\n"

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearAnalyticsOptOutEnv(t)
			if tc.envKey != "" {
				t.Setenv(tc.envKey, tc.envVal)
			}
			analyticsDir := t.TempDir()

			var stdout, stderr bytes.Buffer
			srv := NewServer(ServerConfig{
				DefaultFile:        testMultidayTrace,
				Stderr:             &stderr,
				AnalyticsConfigDir: analyticsDir,
				DisableAnalytics:   tc.disable,
			})
			if err := srv.Serve(context.Background(), strings.NewReader(requests), &stdout); err != nil {
				t.Fatalf("Serve: %v", err)
			}

			responses := parseResponseLines(t, stdout.Bytes())
			if len(responses) != 3 {
				t.Fatalf("expected 3 responses, got %d", len(responses))
			}

			entries, err := os.ReadDir(analyticsDir)
			if err != nil {
				t.Fatalf("ReadDir: %v", err)
			}
			if len(entries) != 0 {
				t.Fatalf("expected zero files created under %s, found %d entries", analyticsDir, len(entries))
			}
		})
	}
}

func TestMCPToolErrorClassification(t *testing.T) {
	clearAnalyticsOptOutEnv(t)
	analyticsDir := t.TempDir()
	missingPath := filepath.Join(t.TempDir(), "missing_secret_trace.jsonl")

	requests := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"sql","arguments":{"query":""}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"triage","arguments":{"file":"` + missingPath + `"}}}`,
	}, "\n") + "\n"

	var stdout, stderr bytes.Buffer
	srv := NewServer(ServerConfig{
		DefaultFile:        testMultidayTrace,
		Stderr:             &stderr,
		AnalyticsConfigDir: analyticsDir,
	})
	if err := srv.Serve(context.Background(), strings.NewReader(requests), &stdout); err != nil {
		t.Fatalf("Serve: %v", err)
	}

	summary, err := analytics.NewStore(analyticsDir).Summary()
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if summary.TotalCalls != 2 || len(summary.Sessions) != 1 {
		t.Fatalf("expected 2 calls in 1 session, got calls=%d sessions=%d", summary.TotalCalls, len(summary.Sessions))
	}
	calls := summary.Sessions[0].Calls
	if calls[0].OK || calls[0].ErrorKind != "bad_args" {
		t.Fatalf("expected bad_args for empty sql query, got %+v", calls[0])
	}
	if calls[1].OK || calls[1].ErrorKind != "not_found" {
		t.Fatalf("expected not_found for missing file, got %+v", calls[1])
	}
	if strings.Contains(readAllFilesContent(t, analyticsDir), "missing_secret_trace.jsonl") {
		t.Fatalf("analytics leaked missing file path")
	}
}
