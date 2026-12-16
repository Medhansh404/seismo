package cli

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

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

func TestRunPlannedSubcommands(t *testing.T) {
	commands := []string{"ingest", "mcp", "ui"}

	for _, cmd := range commands {
		t.Run(cmd+"_plain", func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run([]string{cmd}, &stdout, &stderr)
			if code != 0 {
				t.Fatalf("%s exit code = %d, want 0 (stderr=%q)", cmd, code, stderr.String())
			}
			if !strings.Contains(stdout.String(), "Phase") {
				t.Fatalf("%s stdout missing phase roadmap info: %q", cmd, stdout.String())
			}
		})

		t.Run(cmd+"_json", func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run([]string{cmd, "--json"}, &stdout, &stderr)
			if code != 0 {
				t.Fatalf("%s --json exit code = %d, want 0 (stderr=%q)", cmd, code, stderr.String())
			}
			var resp stubCommand
			if err := json.Unmarshal(stdout.Bytes(), &resp); err != nil {
				t.Fatalf("%s --json invalid JSON: %v", cmd, err)
			}
			if resp.Name != cmd || resp.Status != "planned" {
				t.Fatalf("%s --json unexpected payload: %+v", cmd, resp)
			}
		})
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
