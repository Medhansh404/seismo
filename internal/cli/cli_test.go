package cli

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Medhansh404/seismo/internal/version"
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
	commands := []string{"triage", "profile", "mcp", "ui", "ingest"}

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
		if code == 0 {
			t.Fatalf("expected non-zero exit code for unknown command")
		}
		if !strings.Contains(stderr.String(), "unknown command") {
			t.Fatalf("stderr %q missing unknown command message", stderr.String())
		}
	})

	t.Run("unknown flag on version", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"version", "--bogus"}, &stdout, &stderr)
		if code == 0 {
			t.Fatalf("expected non-zero exit code for unknown flag")
		}
		if !strings.Contains(stderr.String(), "unknown flag") {
			t.Fatalf("stderr %q missing unknown flag message", stderr.String())
		}
	})
}
