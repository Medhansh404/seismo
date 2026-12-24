package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/mcp"
	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/profiler"
	"github.com/Medhansh404/seismo/internal/version"
)

const (
	multidayFixture = "../../testdata/traces/multiday_agent.jsonl"
	baselineFixture = "../../testdata/traces/healthy_baseline.jsonl"
)

func TestRunVersionPlainAndJSON(t *testing.T) {
	t.Run("plain", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"version"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), version.Version) {
			t.Fatalf("stdout %q does not contain version %q", stdout.String(), version.Version)
		}
		if stderr.Len() != 0 {
			t.Fatalf("expected empty stderr, got %q", stderr.String())
		}
	})

	t.Run("json", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"version", "--json"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var info version.Info
		if err := json.Unmarshal(stdout.Bytes(), &info); err != nil {
			t.Fatalf("failed to parse version JSON: %v\nraw: %s", err, stdout.String())
		}
		if info.Version != version.Version {
			t.Fatalf("info.Version = %q, want %q", info.Version, version.Version)
		}
	})
}

func TestRunHelpVariants(t *testing.T) {
	for _, args := range [][]string{nil, {"help"}, {"-h"}, {"--help"}} {
		var stdout, stderr bytes.Buffer
		code := Run(args, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("args=%v exit code = %d, want 0", args, code)
		}
		if !strings.Contains(stdout.String(), "Usage:") {
			t.Fatalf("args=%v stdout missing Usage: %q", args, stdout.String())
		}
		if stderr.Len() != 0 {
			t.Fatalf("args=%v expected empty stderr, got %q", args, stderr.String())
		}
	}
}

func TestRunUnknownCommandAndFlag(t *testing.T) {
	t.Run("unknown command", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"does-not-exist"}, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("exit code = %d, want 2", code)
		}
		if !strings.Contains(stderr.String(), "unknown command") {
			t.Fatalf("stderr %q missing unknown command message", stderr.String())
		}
	})

	t.Run("unknown flag on version", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"version", "--bogus"}, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("exit code = %d, want 2", code)
		}
		if !strings.Contains(stderr.String(), "unknown flag") {
			t.Fatalf("stderr %q missing unknown flag message", stderr.String())
		}
	})
}

func TestPhase1TriageCommand(t *testing.T) {
	for _, tc := range []struct {
		name        string
		fixture     string
		wantTraceID string
		minEpisodes int
	}{
		{"multiday", multidayFixture, "trace-multiday-001", 3},
		{"baseline", baselineFixture, "trace-baseline-001", 1},
	} {
		path := filepath.Clean(tc.fixture)

		t.Run(tc.name+"_human_compact", func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run([]string{"triage", "--file", path, "--compact", "--idle-threshold", "5m"}, &stdout, &stderr)
			if code != 0 {
				t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
			}
			if stderr.Len() != 0 {
				t.Fatalf("expected empty stderr, got %q", stderr.String())
			}
			out := stdout.String()
			if strings.TrimSpace(out) == "" {
				t.Fatalf("expected non-empty triage output")
			}
			if tokens := profiler.EstimateTokens(out); tokens > 300 {
				t.Fatalf("compact triage tokens = %d, want <= 300\noutput:\n%s", tokens, out)
			}
		})

		t.Run(tc.name+"_json", func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run([]string{"triage", "--file", path, "--json"}, &stdout, &stderr)
			if code != 0 {
				t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
			}
			var summary model.TraceSummary
			if err := json.Unmarshal(stdout.Bytes(), &summary); err != nil {
				t.Fatalf("invalid JSON: %v\nraw: %s", err, stdout.String())
			}
			if summary.TraceID != tc.wantTraceID {
				t.Fatalf("trace_id = %q, want %q", summary.TraceID, tc.wantTraceID)
			}
			if len(summary.Episodes) < tc.minEpisodes {
				t.Fatalf("episodes = %d, want >= %d", len(summary.Episodes), tc.minEpisodes)
			}
		})
	}
}

func TestPhase1ProfileCommand(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fixture string
	}{
		{"multiday", multidayFixture},
		{"baseline", baselineFixture},
	} {
		path := filepath.Clean(tc.fixture)

		t.Run(tc.name+"_human", func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run([]string{"profile", "--file", path}, &stdout, &stderr)
			if code != 0 {
				t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
			}
			if !strings.Contains(stdout.String(), "Trace:") {
				t.Fatalf("expected Trace header in output: %q", stdout.String())
			}
		})

		t.Run(tc.name+"_json", func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run([]string{"profile", "--file", path, "--json"}, &stdout, &stderr)
			if code != 0 {
				t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
			}
			var report profiler.ProfileReport
			if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
				t.Fatalf("invalid JSON: %v\nraw: %s", err, stdout.String())
			}
			if report.Summary.SpanCount == 0 {
				t.Fatalf("expected non-zero span_count in profile report")
			}
		})
	}
}

func TestPhase1HotspotsCommand(t *testing.T) {
	path := filepath.Clean(multidayFixture)

	t.Run("human_tokens", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"hotspots", "--file", path, "--by", "tokens", "--limit", "5"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		if strings.TrimSpace(stdout.String()) == "" {
			t.Fatalf("expected non-empty hotspots output")
		}
	})

	for _, metric := range []string{"tokens", "cost", "duration", "p95", "cache_misses", "errors"} {
		t.Run("json_"+metric, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run([]string{"hotspots", "--file", path, "--by", metric, "--limit", "5", "--json"}, &stdout, &stderr)
			if code != 0 {
				t.Fatalf("metric=%s exit code = %d, want 0 (stderr=%q)", metric, code, stderr.String())
			}
			var items []profiler.Hotspot
			if err := json.Unmarshal(stdout.Bytes(), &items); err != nil {
				t.Fatalf("metric=%s invalid JSON: %v\nraw: %s", metric, err, stdout.String())
			}
			if len(items) > 5 {
				t.Fatalf("metric=%s len(items) = %d, want <= 5", metric, len(items))
			}
		})
	}

	t.Run("invalid_metric", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"hotspots", "--file", path, "--by", "bogus"}, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("exit code = %d, want 2", code)
		}
		if stderr.Len() == 0 {
			t.Fatalf("expected error message on stderr")
		}
	})
}

func TestPhase1ErrorsCommand(t *testing.T) {
	t.Run("multiday_human", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"errors", "--file", filepath.Clean(multidayFixture)}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "db_timeout") {
			t.Fatalf("expected db_timeout in errors output: %q", stdout.String())
		}
	})

	t.Run("multiday_json", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"errors", "--file", filepath.Clean(multidayFixture), "--json"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var groups []profiler.ErrorGroup
		if err := json.Unmarshal(stdout.Bytes(), &groups); err != nil {
			t.Fatalf("invalid JSON: %v\nraw: %s", err, stdout.String())
		}
		if len(groups) == 0 {
			t.Fatalf("expected at least one error group in multiday fixture")
		}
	})

	t.Run("baseline_json_empty", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"errors", "--file", filepath.Clean(baselineFixture), "--json"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var groups []profiler.ErrorGroup
		if err := json.Unmarshal(stdout.Bytes(), &groups); err != nil {
			t.Fatalf("invalid JSON: %v\nraw: %s", err, stdout.String())
		}
		if len(groups) != 0 {
			t.Fatalf("expected 0 error groups in baseline fixture, got %d", len(groups))
		}
	})
}

func TestPhase1EpisodesCommand(t *testing.T) {
	t.Run("multiday_human", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"episodes", "--file", filepath.Clean(multidayFixture)}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "ID") {
			t.Fatalf("expected episode table header: %q", stdout.String())
		}
	})

	t.Run("multiday_json", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"episodes", "--file", filepath.Clean(multidayFixture), "--json"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var episodes []model.Episode
		if err := json.Unmarshal(stdout.Bytes(), &episodes); err != nil {
			t.Fatalf("invalid JSON: %v\nraw: %s", err, stdout.String())
		}
		if len(episodes) < 3 {
			t.Fatalf("episodes = %d, want >= 3", len(episodes))
		}
	})
}

func TestPhase1GraphCommand(t *testing.T) {
	path := filepath.Clean(multidayFixture)

	t.Run("human", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"graph", "--file", path, "--limit", "10"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "FROM") {
			t.Fatalf("expected graph table header: %q", stdout.String())
		}
	})

	t.Run("json", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"graph", "--file", path, "--limit", "5", "--json"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var edges []model.StateEdge
		if err := json.Unmarshal(stdout.Bytes(), &edges); err != nil {
			t.Fatalf("invalid JSON: %v\nraw: %s", err, stdout.String())
		}
		if len(edges) == 0 || len(edges) > 5 {
			t.Fatalf("len(edges) = %d, want 1..5", len(edges))
		}
	})
}

func TestPhase1DiffCommand(t *testing.T) {
	base := filepath.Clean(baselineFixture)
	head := filepath.Clean(multidayFixture)

	t.Run("human", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"diff", "--base", base, "--head", head}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "trace-baseline-001") || !strings.Contains(stdout.String(), "trace-multiday-001") {
			t.Fatalf("diff output missing trace IDs: %q", stdout.String())
		}
	})

	t.Run("json", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"diff", "--base", base, "--head", head, "--json"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var diff profiler.TraceDiff
		if err := json.Unmarshal(stdout.Bytes(), &diff); err != nil {
			t.Fatalf("invalid JSON: %v\nraw: %s", err, stdout.String())
		}
		if diff.BaseTraceID != "trace-baseline-001" || diff.HeadTraceID != "trace-multiday-001" {
			t.Fatalf("unexpected diff IDs: base=%q head=%q", diff.BaseTraceID, diff.HeadTraceID)
		}
		if diff.DeltaTokens <= 0 || diff.DeltaErrors <= 0 {
			t.Fatalf("expected positive token and error regression, got tokens=%d errors=%d", diff.DeltaTokens, diff.DeltaErrors)
		}
	})
}

func TestPhase1SpanCommand(t *testing.T) {
	path := filepath.Clean(multidayFixture)

	t.Run("human", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"span", "--file", path, "--id", "span-024"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "span-024") || !strings.Contains(stdout.String(), "execute_db_migration") {
			t.Fatalf("unexpected span output: %q", stdout.String())
		}
	})

	t.Run("json", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"span", "--file", path, "--id", "span-041", "--json"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var detail profiler.SpanDetail
		if err := json.Unmarshal(stdout.Bytes(), &detail); err != nil {
			t.Fatalf("invalid JSON: %v\nraw: %s", err, stdout.String())
		}
		if detail.Header.SpanID != "span-041" {
			t.Fatalf("span_id = %q, want span-041", detail.Header.SpanID)
		}
	})

	t.Run("unknown_span_id", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"span", "--file", path, "--id", "span-does-not-exist"}, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("exit code = %d, want 2 (stderr=%q)", code, stderr.String())
		}
		if stderr.Len() == 0 {
			t.Fatalf("expected error message on stderr for unknown span ID")
		}
	})
}

func TestPhase1MissingRequiredFlagsReturnExit2(t *testing.T) {
	cases := [][]string{
		{"triage"},
		{"profile"},
		{"hotspots"},
		{"errors"},
		{"episodes"},
		{"graph"},
		{"diff"},
		{"diff", "--base", filepath.Clean(baselineFixture)},
		{"diff", "--head", filepath.Clean(multidayFixture)},
		{"span"},
		{"span", "--file", filepath.Clean(multidayFixture)},
		{"span", "--id", "span-001"},
		{"ingest"},
		{"ingest", "pull"},
		{"ingest", "pull", "--backend", "tempo"},
		{"slice"},
		{"slice", "--id", "span-001"},
		{"slice", "--backend", "tempo", "--id", "span-001"},
		{"sql"},
		{"sql", "--file", filepath.Clean(multidayFixture)},
		{"sql", "--query", "SELECT * FROM spans"},
		{"mcp", "--backend", "tempo"},
		{"ui", "--backend", "tempo"},
	}

	for _, args := range cases {
		var stdout, stderr bytes.Buffer
		code := Run(args, &stdout, &stderr)
		if code != 2 {
			t.Errorf("args=%v exit code = %d, want 2 (stdout=%q stderr=%q)", args, code, stdout.String(), stderr.String())
		}
		if stderr.Len() == 0 {
			t.Errorf("args=%v expected error message on stderr", args)
		}
	}
}

func TestPhase2IngestPullLangfuseAndTempo(t *testing.T) {
	t.Run("langfuse_triage_and_out", func(t *testing.T) {
		t.Setenv("LANGFUSE_PUBLIC_KEY", "pk-lf-"+strings.Repeat("a", 16))
		t.Setenv("LANGFUSE_SECRET_KEY", "sk-lf-"+strings.Repeat("b", 16))

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/public/observations" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{
					"data": [
						{
							"id": "obs-1",
							"traceId": "tr-lf-1",
							"type": "GENERATION",
							"name": "plan_step",
							"model": "gpt-4o",
							"startTime": "2026-01-01T00:00:00Z",
							"endTime": "2026-01-01T00:00:02Z",
							"usageDetails": {"input": 1200, "output": 300},
							"calculatedTotalCost": 0.015
						}
					],
					"meta": {"page": 1, "totalPages": 1}
				}`))
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		outPath := filepath.Join(t.TempDir(), "langfuse.jsonl")
		var stdout, stderr bytes.Buffer
		code := Run([]string{
			"ingest", "pull",
			"--backend", "langfuse",
			"--trace", "tr-lf-1",
			"--url", srv.URL,
			"--out", outPath,
			"--triage",
		}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "tr-lf-1") {
			t.Fatalf("triage output missing trace id: %q", stdout.String())
		}
		loaded, err := profiler.LoadFile(outPath)
		if err != nil {
			t.Fatalf("LoadFile(%q): %v", outPath, err)
		}
		if len(loaded.Spans) != 1 || loaded.Spans[0].SpanID != "obs-1" {
			t.Fatalf("loaded spans = %+v, want 1 span obs-1", loaded.Spans)
		}

		stdout.Reset()
		stderr.Reset()
		code = Run([]string{
			"ingest", "pull",
			"--backend", "langfuse",
			"--trace", "tr-lf-1",
			"--url", srv.URL,
			"--triage",
			"--json",
		}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("triage --json exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var summary model.TraceSummary
		if err := json.Unmarshal(stdout.Bytes(), &summary); err != nil {
			t.Fatalf("invalid summary JSON: %v\nraw=%s", err, stdout.String())
		}
		if summary.TraceID != "tr-lf-1" || summary.SpanCount != 1 {
			t.Fatalf("unexpected summary: %+v", summary)
		}
	})

	t.Run("tempo_pull_json_and_out", func(t *testing.T) {
		t.Setenv("TEMPO_TOKEN", "dummy_"+strings.Repeat("t", 16))

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/traces/tr-tempo-1" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{
					"batches": [{
						"scopeSpans": [{
							"spans": [{
								"traceId": "tr-tempo-1",
								"spanId": "sp-tempo-1",
								"name": "tool_lookup",
								"startTimeUnixNano": "1735689600000000000",
								"endTimeUnixNano": "1735689601000000000",
								"attributes": [
									{"key": "gen_ai.operation.name", "value": {"stringValue": "execute_tool"}}
								]
							}]
						}]
					}]
				}`))
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		outPath := filepath.Join(t.TempDir(), "tempo.jsonl")
		var stdout, stderr bytes.Buffer
		code := Run([]string{
			"ingest", "pull",
			"--backend", "tempo",
			"--trace", "tr-tempo-1",
			"--url", srv.URL,
			"--out", outPath,
			"--json",
		}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var res ingestPullResult
		if err := json.Unmarshal(stdout.Bytes(), &res); err != nil {
			t.Fatalf("invalid pull JSON: %v\nraw=%s", err, stdout.String())
		}
		if res.Backend != "tempo" || res.SpanCount != 1 {
			t.Fatalf("unexpected pull result: %+v", res)
		}
		if _, err := profiler.LoadFile(outPath); err != nil {
			t.Fatalf("LoadFile(%q): %v", outPath, err)
		}
	})
}

func TestPhase2IngestOTLPNonLoopbackRefusal(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"ingest", "otlp", "--addr", "0.0.0.0:4318"}, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("expected non-zero exit code for non-loopback OTLP bind without auth")
	}
	if stderr.Len() == 0 {
		t.Fatalf("expected refusal message on stderr")
	}
}

func TestPhase2SliceCommand(t *testing.T) {
	apiKey := "sk-" + "proj-" + strings.Repeat("z", 24)
	bearer := "Bearer " + "dummy_" + strings.Repeat("q", 16)
	email := "ops.user" + "@" + "example.com"

	tracePath := filepath.Join(t.TempDir(), "payloads.jsonl")
	rec := map[string]any{
		"span_id": "s-slice-1",
		"input":   "line1 " + bearer + "\nline2 " + email + "\nline3 trailing",
		"output":  "result key=" + apiKey,
	}
	rawLine, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	if err := os.WriteFile(tracePath, append(rawLine, '\n'), 0o600); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	t.Run("local_default_redacted_json", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"slice", "--file", tracePath, "--id", "s-slice-1", "--json"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var got ingest.PayloadSlice
		if err := json.Unmarshal(stdout.Bytes(), &got); err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		if !got.Redacted || got.RedactedCount != 3 {
			t.Fatalf("redacted=%v count=%d, want true / 3", got.Redacted, got.RedactedCount)
		}
		for _, secret := range []string{apiKey, bearer, email} {
			if strings.Contains(got.InputSlice, secret) || strings.Contains(got.OutputSlice, secret) {
				t.Fatalf("secret leaked in default slice output")
			}
		}
	})

	t.Run("local_no_redact_and_caps", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{
			"slice", "--file", tracePath, "--id", "s-slice-1",
			"--max-lines", "2", "--max-bytes", "40", "--no-redact", "--json",
		}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var got ingest.PayloadSlice
		if err := json.Unmarshal(stdout.Bytes(), &got); err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		if got.Redacted || got.RedactedCount != 0 {
			t.Fatalf("redacted=%v count=%d, want false / 0", got.Redacted, got.RedactedCount)
		}
		if !got.InputTruncated || len(got.InputSlice) > 40 {
			t.Fatalf("expected bounded input slice <= 40 bytes, got len=%d truncated=%v", len(got.InputSlice), got.InputTruncated)
		}
	})

	t.Run("local_human_output", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"slice", "--file", tracePath, "--id", "s-slice-1"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(out, "[s-slice-1]") || !strings.Contains(out, "in:") || !strings.Contains(out, "[REDACTED_API_KEY]") {
			t.Fatalf("unexpected compact slice output: %q", out)
		}
		for _, secret := range []string{apiKey, bearer, email} {
			if strings.Contains(out, secret) {
				t.Fatalf("secret leaked in compact slice output")
			}
		}
	})

	t.Run("remote_backend_langfuse", func(t *testing.T) {
		t.Setenv("LANGFUSE_PUBLIC_KEY", "pk-lf-"+strings.Repeat("c", 16))
		t.Setenv("LANGFUSE_SECRET_KEY", "sk-lf-"+strings.Repeat("d", 16))

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/public/observations/obs-9" {
				w.Header().Set("Content-Type", "application/json")
				payload, _ := json.Marshal(map[string]any{
					"id":     "obs-9",
					"input":  "contact " + email,
					"output": "token " + apiKey,
				})
				_, _ = w.Write(payload)
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		var stdout, stderr bytes.Buffer
		code := Run([]string{
			"slice",
			"--backend", "langfuse",
			"--trace", "tr-lf-9",
			"--id", "obs-9",
			"--url", srv.URL,
			"--json",
		}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var got ingest.PayloadSlice
		if err := json.Unmarshal(stdout.Bytes(), &got); err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		if !got.Redacted || got.RedactedCount != 2 {
			t.Fatalf("redacted=%v count=%d, want true / 2", got.Redacted, got.RedactedCount)
		}
		if strings.Contains(got.OutputSlice, apiKey) || strings.Contains(got.InputSlice, email) {
			t.Fatalf("remote slice leaked unredacted data: %+v", got)
		}
	})
}

func TestPhase3SQLCommand(t *testing.T) {
	path := filepath.Clean(multidayFixture)

	t.Run("tabular_output", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{
			"sql", "--file", path,
			"--query", "SELECT span_id, kind, total_tokens FROM spans ORDER BY total_tokens DESC LIMIT 5",
		}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(out, "span_id") || !strings.Contains(out, "total_tokens") {
			t.Fatalf("tabular output missing column headers: %q", out)
		}
		if len(strings.Split(strings.TrimSpace(out), "\n")) < 2 {
			t.Fatalf("expected header and data rows, got: %q", out)
		}
	})

	t.Run("json_output", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{
			"sql", "--file", path,
			"--query", "SELECT kind, COUNT(*) AS cnt FROM spans GROUP BY kind ORDER BY cnt DESC",
			"--limit", "10",
			"--json",
		}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		var res profiler.QueryResult
		if err := json.Unmarshal(stdout.Bytes(), &res); err != nil {
			t.Fatalf("invalid JSON: %v\nraw: %s", err, stdout.String())
		}
		if res.RowCount == 0 || len(res.Columns) != 2 || res.Columns[0] != "kind" {
			t.Fatalf("unexpected query result: %+v", res)
		}
	})

	t.Run("write_query_rejected", func(t *testing.T) {
		for _, q := range []string{
			"DELETE FROM spans",
			"DROP TABLE spans",
			"SELECT * FROM spans; DELETE FROM spans",
		} {
			var stdout, stderr bytes.Buffer
			code := Run([]string{"sql", "--file", path, "--query", q}, &stdout, &stderr)
			if code != 2 {
				t.Errorf("query=%q exit code = %d, want 2 (stdout=%q stderr=%q)", q, code, stdout.String(), stderr.String())
			}
			if stderr.Len() == 0 {
				t.Errorf("query=%q expected error message on stderr", q)
			}
		}
	})
}

func TestPhase3MCPCommand(t *testing.T) {
	path := filepath.Clean(multidayFixture)

	t.Run("help", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"mcp", "--help"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "Usage: seismo mcp") {
			t.Fatalf("unexpected help output: %q", stdout.String())
		}
	})

	t.Run("stdio_session", func(t *testing.T) {
		input := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
			`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
			`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
			`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"triage","arguments":{}}}`,
		}, "\n") + "\n"

		var stdout, stderr bytes.Buffer
		code := RunWithIO([]string{"mcp", "--file", path}, strings.NewReader(input), &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}

		lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
		if len(lines) != 3 {
			t.Fatalf("got %d JSON-RPC responses, want 3:\n%s", len(lines), stdout.String())
		}

		var initResp struct {
			ID     int `json:"id"`
			Result struct {
				ProtocolVersion string `json:"protocolVersion"`
			} `json:"result"`
		}
		if err := json.Unmarshal([]byte(lines[0]), &initResp); err != nil {
			t.Fatalf("unmarshal initialize response: %v\nraw=%s", err, lines[0])
		}
		if initResp.ID != 1 || initResp.Result.ProtocolVersion != mcp.ProtocolVersion {
			t.Fatalf("unexpected initialize response: %+v", initResp)
		}

		var listResp struct {
			ID     int `json:"id"`
			Result struct {
				Tools []mcp.Tool `json:"tools"`
			} `json:"result"`
		}
		if err := json.Unmarshal([]byte(lines[1]), &listResp); err != nil {
			t.Fatalf("unmarshal tools/list response: %v\nraw=%s", err, lines[1])
		}
		if listResp.ID != 2 || len(listResp.Result.Tools) != 10 {
			t.Fatalf("tools/list got id=%d tools=%d, want id=2 tools=10", listResp.ID, len(listResp.Result.Tools))
		}

		var callResp struct {
			ID     int                `json:"id"`
			Result mcp.CallToolResult `json:"result"`
		}
		if err := json.Unmarshal([]byte(lines[2]), &callResp); err != nil {
			t.Fatalf("unmarshal tools/call response: %v\nraw=%s", err, lines[2])
		}
		if callResp.ID != 3 || callResp.Result.IsError || len(callResp.Result.Content) == 0 {
			t.Fatalf("unexpected triage call response: %+v", callResp)
		}
		if !strings.Contains(callResp.Result.Content[0].Text, "trace-multiday-001") {
			t.Fatalf("triage output missing trace id: %q", callResp.Result.Content[0].Text)
		}
	})
}

func TestPhase4UICommand(t *testing.T) {
	path := filepath.Clean(multidayFixture)

	t.Run("help", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"ui", "--help"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "Usage: seismo ui") {
			t.Fatalf("unexpected help output: %q", stdout.String())
		}
	})

	t.Run("mutually_exclusive_file_and_backend_exit_2", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"ui", "--file", path, "--backend", "langfuse"}, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("exit code = %d, want 2 (stdout=%q stderr=%q)", code, stdout.String(), stderr.String())
		}
		if stderr.Len() == 0 {
			t.Fatalf("expected error message on stderr")
		}
	})

	t.Run("non_loopback_refusal_exit_2", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"ui", "--file", path, "--addr", "0.0.0.0:8787"}, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("exit code = %d, want 2 (stdout=%q stderr=%q)", code, stdout.String(), stderr.String())
		}
		if stderr.Len() == 0 {
			t.Fatalf("expected refusal message on stderr")
		}
	})
}

func TestValidateBrowserURL(t *testing.T) {
	valid := []string{
		"http://127.0.0.1:8787/?token=abc",
		"https://localhost:8443/path",
	}
	for _, raw := range valid {
		if err := validateBrowserURL(raw); err != nil {
			t.Errorf("validateBrowserURL(%q) unexpected error: %v", raw, err)
		}
	}

	invalid := []string{
		"",
		"file:///etc/passwd",
		"javascript:alert(1)",
		"http:///no-host",
		"http://127.0.0.1:8787/\r\nInjected",
		"http://127.0.0.1:8787/\x00bad",
	}
	for _, raw := range invalid {
		if err := validateBrowserURL(raw); err == nil {
			t.Errorf("validateBrowserURL(%q) = nil, want error", raw)
		}
		if err := openBrowser(raw); err == nil {
			t.Errorf("openBrowser(%q) = nil, want error", raw)
		}
	}
}

func TestNonPositiveTimeoutReturnsExit2(t *testing.T) {
	path := filepath.Clean(baselineFixture)
	cases := [][]string{
		{"ingest", "pull", "--backend", "tempo", "--trace", "tr-1", "--timeout", "-5s"},
		{"slice", "--file", path, "--id", "span-001", "--timeout", "0s"},
		{"slice", "--backend", "tempo", "--trace", "tr-1", "--id", "span-001", "--timeout", "-5s"},
		{"ui", "--timeout", "-1s"},
	}

	for _, args := range cases {
		var stdout, stderr bytes.Buffer
		code := Run(args, &stdout, &stderr)
		if code != 2 {
			t.Errorf("args=%v exit code = %d, want 2 (stdout=%q stderr=%q)", args, code, stdout.String(), stderr.String())
		}
		if !strings.Contains(stderr.String(), "--timeout") {
			t.Errorf("args=%v stderr %q missing --timeout message", args, stderr.String())
		}
	}

	var stdout, stderr bytes.Buffer
	code := Run([]string{"ingest", "pull", "--backend", "tempo", "--timeout", "0s"}, &stdout, &stderr)
	if code != 2 || strings.Contains(stderr.String(), "--timeout must be") {
		t.Errorf("ingest pull --timeout 0s should pass timeout validation and fail only on missing --trace; code=%d stderr=%q", code, stderr.String())
	}
}

func TestCacheCommandLsAndClear(t *testing.T) {
	tmpHome := t.TempDir()
	t.Setenv("HOME", tmpHome)
	t.Setenv("XDG_CACHE_HOME", filepath.Join(tmpHome, "cache"))

	var stdout, stderr bytes.Buffer
	if code := Run([]string{"cache", "ls"}, &stdout, &stderr); code != 0 {
		t.Fatalf("cache ls exit=%d want 0 (stderr=%q)", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "Cache is empty.") {
		t.Fatalf("unexpected empty cache output: %q", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"cache", "ls", "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("cache ls --json exit=%d want 0 (stderr=%q)", code, stderr.String())
	}
	var entries []ingest.CacheEntryInfo
	if err := json.Unmarshal(stdout.Bytes(), &entries); err != nil {
		t.Fatalf("decode cache ls json: %v (raw=%q)", err, stdout.String())
	}
	if len(entries) != 0 {
		t.Fatalf("expected 0 entries, got %d", len(entries))
	}

	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"cache", "clear", "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("cache clear --json exit=%d want 0 (stderr=%q)", code, stderr.String())
	}
	var cleared struct {
		Removed int `json:"removed"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &cleared); err != nil {
		t.Fatalf("decode cache clear json: %v (raw=%q)", err, stdout.String())
	}
	if cleared.Removed != 0 {
		t.Fatalf("removed=%d want 0", cleared.Removed)
	}

	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"cache", "unknown"}, &stdout, &stderr); code != 2 {
		t.Fatalf("cache unknown exit=%d want 2", code)
	}
}

func TestIngestPullWindowValidation(t *testing.T) {
	cases := [][]string{
		{"ingest", "pull", "--backend", "tempo", "--trace", "tr-1", "--from", "not-a-time"},
		{"ingest", "pull", "--backend", "tempo", "--trace", "tr-1", "--to", "not-a-time"},
		{"ingest", "pull", "--backend", "tempo", "--trace", "tr-1", "--from", "2026-03-10T12:00:00Z", "--to", "2026-03-10T11:00:00Z"},
	}
	for _, args := range cases {
		var stdout, stderr bytes.Buffer
		if code := Run(args, &stdout, &stderr); code != 2 {
			t.Errorf("args=%v exit=%d want 2 (stderr=%q)", args, code, stderr.String())
		}
	}
}

func TestIngestPullFastTriageLangfuseCH(t *testing.T) {
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawSQL, _ := io.ReadAll(r.Body)
		sql := string(rawSQL)
		if strings.HasPrefix(sql, "DESCRIBE TABLE") {
			_, _ = io.WriteString(w, strings.Join([]string{
				`{"name":"id","type":"String"}`,
				`{"name":"trace_id","type":"String"}`,
				`{"name":"project_id","type":"String"}`,
				`{"name":"type","type":"LowCardinality(String)"}`,
				`{"name":"start_time","type":"DateTime64(3)"}`,
			}, "\n")+"\n")
			return
		}
		_, _ = io.WriteString(w, `{"span_count":"12000","min_start":"2026-03-05 12:00:00.000","max_end":"2026-03-05 12:02:00.000","total_cost":"1.50","input_tokens":"100000","output_tokens":"25000","error_count":"2","p95_ms":420.0}`+"\n")
	}))
	defer mock.Close()

	var stdout, stderr bytes.Buffer
	code := Run([]string{
		"ingest", "pull",
		"--backend", "langfuse-ch",
		"--url", mock.URL,
		"--project", "proj-fast-1",
		"--trace", "tr-fast-1",
		"--triage", "--fast", "--no-cache",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit=%d want 0 (stderr=%q)", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "[approximate]") {
		t.Fatalf("expected [approximate] note in fast triage output, got %q", stdout.String())
	}
	if !strings.Contains(stdout.String(), "tr-fast-1") {
		t.Fatalf("expected trace id in fast triage output, got %q", stdout.String())
	}
}

func TestIngestPullPartialFetchNonZeroExitAndNoCache(t *testing.T) {
	tmpHome := t.TempDir()
	t.Setenv("HOME", tmpHome)
	t.Setenv("XDG_CACHE_HOME", filepath.Join(tmpHome, "cache"))
	t.Setenv("LANGFUSE_PUBLIC_KEY", "pk-lf-"+strings.Repeat("x", 16))
	t.Setenv("LANGFUSE_SECRET_KEY", "sk-lf-"+strings.Repeat("y", 16))

	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		// Claim totalItems=30 on a single page but return only 20 unique spans -> permanent hole.
		data := make([]map[string]any, 20)
		for i := 0; i < 20; i++ {
			data[i] = map[string]any{
				"id":        fmt.Sprintf("sp-%02d", i),
				"traceId":   "tr-partial-cli",
				"type":      "TOOL",
				"name":      "op",
				"startTime": fmt.Sprintf("2026-03-10T10:00:%02dZ", i),
				"endTime":   fmt.Sprintf("2026-03-10T10:00:%02dZ", i+1),
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": data,
			"meta": map[string]any{"page": 1, "limit": 100, "totalItems": 30, "totalPages": 1},
		})
	}))
	defer mock.Close()

	for _, extra := range [][]string{{"--triage"}, {"--refresh"}} {
		var stdout, stderr bytes.Buffer
		args := append([]string{
			"ingest", "pull",
			"--backend", "langfuse",
			"--url", mock.URL,
			"--trace", "tr-partial-cli",
		}, extra...)
		code := Run(args, &stdout, &stderr)
		if code != 1 {
			t.Fatalf("args=%v exit=%d want 1 (stdout=%q stderr=%q)", args, code, stdout.String(), stderr.String())
		}
		if stdout.Len() != 0 {
			t.Fatalf("args=%v expected empty stdout on partial error, got %q", args, stdout.String())
		}
		if !strings.Contains(stderr.String(), "Partial/incomplete fetch: 20 / 30 spans") {
			t.Fatalf("args=%v stderr missing partial summary: %q", args, stderr.String())
		}
	}

	var lsOut, lsErr bytes.Buffer
	if code := Run([]string{"cache", "ls"}, &lsOut, &lsErr); code != 0 {
		t.Fatalf("cache ls exit=%d stderr=%q", code, lsErr.String())
	}
	if !strings.Contains(lsOut.String(), "Cache is empty.") {
		t.Fatalf("partial fetch must not populate cache, cache ls=%q", lsOut.String())
	}
}

func TestSliceWindowDescentAndFileBackendParity(t *testing.T) {
	secret := "sk-" + "proj-" + strings.Repeat("k", 24)
	tracePath := filepath.Join(t.TempDir(), "window.jsonl")
	records := []map[string]any{
		{
			"span_id": "sp-root", "trace_id": "tr-cli-win", "name": "root_wrap", "kind": "workflow",
			"start_time": "2026-03-01T10:00:00Z", "end_time": "2026-03-01T10:00:10Z", "status": "ok",
		},
		{
			"span_id": "sp-1", "parent_span_id": "sp-root", "trace_id": "tr-cli-win", "name": "step_1", "kind": "llm",
			"start_time": "2026-03-01T10:00:01Z", "end_time": "2026-03-01T10:00:02Z", "status": "ok",
			"input": "hello " + secret, "output": "resp 1",
		},
		{
			"span_id": "sp-2", "parent_span_id": "sp-root", "trace_id": "tr-cli-win", "name": "step_2", "kind": "tool",
			"start_time": "2026-03-01T10:00:03Z", "end_time": "2026-03-01T10:00:04Z", "status": "ok",
			"input": "query 2", "output": "result 2",
		},
		{
			"span_id": "sp-3", "parent_span_id": "sp-root", "trace_id": "tr-cli-win", "name": "step_3", "kind": "llm",
			"start_time": "2026-03-01T10:00:05Z", "end_time": "2026-03-01T10:00:06Z", "status": "ok",
			"input": "prompt 3", "output": "resp 3",
		},
	}
	var buf bytes.Buffer
	for _, rec := range records {
		b, err := json.Marshal(rec)
		if err != nil {
			t.Fatalf("marshal rec: %v", err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(tracePath, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("write window fixture: %v", err)
	}

	t.Run("around_compact_and_redacted", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"slice", "--file", tracePath, "--id", "sp-2", "--around", "1"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit=%d want 0 (stderr=%q)", code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(out, "window anchor=sp-2") || !strings.Contains(out, "[sp-1]") || !strings.Contains(out, "[sp-3]") {
			t.Fatalf("unexpected compact window:\n%s", out)
		}
		if strings.Contains(out, secret) {
			t.Fatalf("secret leaked in compact window output")
		}
	})

	t.Run("to_id_and_before_after_json", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{
			"slice", "--file", tracePath, "--id", "sp-1", "--to-id", "sp-3",
			"--max-spans", "2", "--json",
		}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit=%d want 0 (stderr=%q)", code, stderr.String())
		}
		var win ingest.PayloadWindow
		if err := json.Unmarshal(stdout.Bytes(), &win); err != nil {
			t.Fatalf("decode window json: %v\nraw=%s", err, stdout.String())
		}
		if win.AnchorSpanID != "sp-1" || win.ToSpanID != "sp-3" || !win.Truncated || len(win.Spans) != 2 {
			t.Fatalf("unexpected range window: %+v", win)
		}
		if win.NextSpanID != "sp-3" || win.PrevSpanID != "sp-root" {
			t.Fatalf("unexpected cursors prev=%q next=%q", win.PrevSpanID, win.NextSpanID)
		}
		if win.RedactedCount < 1 {
			t.Fatalf("expected redacted_count >= 1, got %d", win.RedactedCount)
		}
	})

	t.Run("depth_descent_and_disable", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"slice", "--file", tracePath, "--id", "sp-root", "--json"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit=%d want 0 (stderr=%q)", code, stderr.String())
		}
		var got ingest.PayloadSlice
		if err := json.Unmarshal(stdout.Bytes(), &got); err != nil {
			t.Fatalf("decode descent json: %v", err)
		}
		if len(got.Descendants) == 0 {
			t.Fatalf("expected descendants attached for empty wrapper sp-root")
		}
		for _, d := range got.Descendants {
			if strings.Contains(d.InputSlice, secret) {
				t.Fatalf("secret leaked in descendant %s", d.SpanID)
			}
		}

		stdout.Reset()
		stderr.Reset()
		code = Run([]string{"slice", "--file", tracePath, "--id", "sp-root", "--depth", "0", "--json"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("depth=0 exit=%d want 0 (stderr=%q)", code, stderr.String())
		}
		var noDesc ingest.PayloadSlice
		if err := json.Unmarshal(stdout.Bytes(), &noDesc); err != nil {
			t.Fatalf("decode depth=0 json: %v", err)
		}
		if len(noDesc.Descendants) != 0 {
			t.Fatalf("expected 0 descendants with --depth 0, got %d", len(noDesc.Descendants))
		}
	})

	t.Run("file_plus_backend_remote_resolution", func(t *testing.T) {
		t.Setenv("LANGFUSE_PUBLIC_KEY", "pk-lf-"+strings.Repeat("e", 16))
		t.Setenv("LANGFUSE_SECRET_KEY", "sk-lf-"+strings.Repeat("f", 16))

		headerFile := filepath.Join(t.TempDir(), "headers.jsonl")
		headerRecs := []model.SpanHeader{
			{
				SpanID: "obs-a", TraceID: "tr-remote-1", Name: "step_a", Kind: model.SpanKindLLM,
				StartTime: mustParseTime(t, "2026-03-01T10:00:00Z"), EndTime: mustParseTime(t, "2026-03-01T10:00:01Z"),
				Status: model.SpanStatusOK, Payload: model.PayloadRef{Backend: "langfuse", TraceID: "tr-remote-1", SpanID: "obs-a"},
			},
			{
				SpanID: "obs-b", TraceID: "tr-remote-1", Name: "step_b", Kind: model.SpanKindTool,
				StartTime: mustParseTime(t, "2026-03-01T10:00:02Z"), EndTime: mustParseTime(t, "2026-03-01T10:00:03Z"),
				Status: model.SpanStatusOK, Payload: model.PayloadRef{Backend: "langfuse", TraceID: "tr-remote-1", SpanID: "obs-b"},
			},
		}
		if err := writeHeadersJSONL(headerFile, headerRecs); err != nil {
			t.Fatalf("write headers: %v", err)
		}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/public/observations/obs-a":
				_ = json.NewEncoder(w).Encode(map[string]any{"id": "obs-a", "input": "remote in a " + secret, "output": "remote out a"})
			case "/api/public/observations/obs-b":
				_ = json.NewEncoder(w).Encode(map[string]any{"id": "obs-b", "input": "remote in b", "output": "remote out b"})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		var stdout, stderr bytes.Buffer
		code := Run([]string{
			"slice", "--file", headerFile, "--backend", "langfuse", "--url", srv.URL,
			"--id", "obs-a", "--after", "1", "--json",
		}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit=%d want 0 (stderr=%q)", code, stderr.String())
		}
		var win ingest.PayloadWindow
		if err := json.Unmarshal(stdout.Bytes(), &win); err != nil {
			t.Fatalf("decode file+backend window: %v\nraw=%s", err, stdout.String())
		}
		if len(win.Spans) != 2 || win.Spans[0].OutputSlice != "remote out a" || win.Spans[1].OutputSlice != "remote out b" {
			t.Fatalf("unexpected remote window spans: %+v", win.Spans)
		}
		if strings.Contains(win.Spans[0].InputSlice, secret) || win.RedactedCount < 1 {
			t.Fatalf("expected redaction on file+backend remote slice: %+v", win.Spans[0])
		}
	})
}

func mustParseTime(t *testing.T, s string) time.Time {
	t.Helper()
	tm, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("parse time %q: %v", s, err)
	}
	return tm
}
