// Package cli implements the command-line dispatcher for seismo.
package cli

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/Medhansh404/seismo/internal/version"
)

type stubCommand struct {
	Name    string `json:"command"`
	Phase   string `json:"phase"`
	Status  string `json:"status"`
	Summary string `json:"summary"`
}

var plannedCommands = map[string]stubCommand{
	"ingest": {
		Name:    "ingest",
		Phase:   "Phase 1",
		Status:  "planned",
		Summary: "Read-only external pull connectors (Langfuse, LangSmith, MLflow, OTel) and local OTLP receiver.",
	},
	"triage": {
		Name:    "triage",
		Phase:   "Phase 2",
		Status:  "planned",
		Summary: "Zoom 0 Run MRI digest with idle-gap folding and deterministic anomaly bookmarks.",
	},
	"profile": {
		Name:    "profile",
		Phase:   "Phase 2",
		Status:  "planned",
		Summary: "Multi-scale trace profiler (episodes, compressed state-transition graph, dual-currency flamegraph, redacted slices).",
	},
	"mcp": {
		Name:    "mcp",
		Phase:   "Phase 3",
		Status:  "planned",
		Summary: "Zero-port stdio MCP server exposing token-budgeted progressive zoom tools for debugging agents.",
	},
	"ui": {
		Name:    "ui",
		Phase:   "Phase 4",
		Status:  "planned",
		Summary: "Loopback-only (127.0.0.1) embedded Canvas/WebGL trace profiler UI.",
	},
}

// Run executes the seismo CLI with the given arguments and writes output to
// stdout and stderr, returning the process exit code.
func Run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stdout)
		return 0
	}

	cmd := args[0]
	rest := args[1:]

	switch cmd {
	case "help", "-h", "--help":
		printUsage(stdout)
		return 0
	case "version":
		return runVersion(rest, stdout, stderr)
	}

	if stub, ok := plannedCommands[cmd]; ok {
		return runStub(stub, rest, stdout, stderr)
	}

	fmt.Fprintf(stderr, "seismo: unknown command %q\nRun 'seismo help' for usage.\n", cmd)
	return 2
}

func runVersion(args []string, stdout, stderr io.Writer) int {
	asJSON := false
	for _, arg := range args {
		switch arg {
		case "--json":
			asJSON = true
		case "-h", "--help":
			fmt.Fprintln(stdout, "Usage: seismo version [--json]")
			return 0
		default:
			fmt.Fprintf(stderr, "seismo version: unknown flag %q\n", arg)
			return 2
		}
	}

	if asJSON {
		if err := writeJSON(stdout, version.Current()); err != nil {
			fmt.Fprintf(stderr, "seismo version: %v\n", err)
			return 1
		}
		return 0
	}

	fmt.Fprintln(stdout, version.String())
	return 0
}

func runStub(stub stubCommand, args []string, stdout, stderr io.Writer) int {
	asJSON := false
	for _, arg := range args {
		switch arg {
		case "--json":
			asJSON = true
		case "-h", "--help":
			fmt.Fprintf(stdout, "Usage: seismo %s [--json]\n\n%s (%s - %s)\n", stub.Name, stub.Summary, stub.Phase, stub.Status)
			return 0
		default:
			fmt.Fprintf(stderr, "seismo %s: unknown flag %q\n", stub.Name, arg)
			return 2
		}
	}

	if asJSON {
		if err := writeJSON(stdout, stub); err != nil {
			fmt.Fprintf(stderr, "seismo %s: %v\n", stub.Name, err)
			return 1
		}
		return 0
	}

	fmt.Fprintf(stdout, "seismo %s: scheduled for %s (%s)\n  %s\n", stub.Name, stub.Phase, stub.Status, stub.Summary)
	return 0
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func printUsage(w io.Writer) {
	fmt.Fprint(w, `seismo - Agent-Native & Human-Minimal Telemetry Profiler

Usage:
  seismo <command> [flags]

Commands:
  version    Print version and build metadata (supports --json)
  help       Show this help message

Roadmap Commands (Phase 0 stubs, support --json):
  ingest     External pull connectors & local OTLP receiver (Phase 1)
  triage     Zoom 0 Run MRI digest & anomaly bookmarks (Phase 2)
  profile    Multi-scale episode, graph & flamegraph profiler (Phase 2)
  mcp        Zero-port stdio MCP server for debugging agents (Phase 3)
  ui         Loopback-only embedded Canvas/WebGL UI (Phase 4)
`)
}
