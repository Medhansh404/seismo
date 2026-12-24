package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"

	"github.com/Medhansh404/seismo/internal/analytics"
)

const analyticsUsage = `Usage: seismo analytics <status|enable|disable|show|export|clear> [flags]
  status   Show local analytics status, env override, and counts (--json)
  enable   Enable local CLI/MCP tool analytics (--json)
  disable  Disable local CLI/MCP tool analytics (--json)
  show     Show aggregated local tool usage summary (--json)
  export   Export anonymized Summary JSON to stdout or --out <file>
  clear    Remove all recorded local analytics sessions (--json)`

func runAnalytics(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintf(stderr, "seismo analytics: subcommand required\n%s\n", analyticsUsage)
		return 2
	}
	sub := args[0]
	rest := args[1:]

	switch sub {
	case "-h", "--help", "help":
		fmt.Fprintln(stdout, analyticsUsage)
		return 0
	case "status":
		return runAnalyticsStatus(rest, stdout, stderr)
	case "enable":
		return runAnalyticsToggle(true, rest, stdout, stderr)
	case "disable":
		return runAnalyticsToggle(false, rest, stdout, stderr)
	case "show":
		return runAnalyticsShow(rest, stdout, stderr)
	case "export":
		return runAnalyticsExport(rest, stdout, stderr)
	case "clear":
		return runAnalyticsClear(rest, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "seismo analytics: unknown subcommand %q\n%s\n", sub, analyticsUsage)
		return 2
	}
}

func getCLIAnalyticsStore(stderr io.Writer, cmd string) (*analytics.Store, bool) {
	if cliAnalyticsStore == nil {
		fmt.Fprintf(stderr, "seismo analytics %s: store unavailable\n", cmd)
		return nil, false
	}
	st := cliAnalyticsStore()
	if st == nil {
		fmt.Fprintf(stderr, "seismo analytics %s: store unavailable\n", cmd)
		return nil, false
	}
	return st, true
}

func runAnalyticsStatus(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("seismo analytics status", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "Output analytics status as JSON")
	if code, ok := parseFlags("analytics status", "Usage: seismo analytics status [--json]", fs, args, stdout, stderr); !ok {
		return code
	}
	st, ok := getCLIAnalyticsStore(stderr, "status")
	if !ok {
		return 1
	}
	status, err := st.Status()
	if err != nil {
		fmt.Fprintf(stderr, "seismo analytics status: %v\n", err)
		return 1
	}
	if *asJSON {
		if err := writeJSON(stdout, status); err != nil {
			fmt.Fprintf(stderr, "seismo analytics status: %v\n", err)
			return 1
		}
		return 0
	}
	state := "disabled"
	if status.Enabled {
		state = "enabled"
	}
	fmt.Fprintf(stdout, "Analytics: %s\n", state)
	if status.EnvDisabled && status.EnvReason != "" {
		fmt.Fprintf(stdout, "Env override: %s\n", status.EnvReason)
	}
	fmt.Fprintf(stdout, "Sessions: %d\n", status.SessionCount)
	fmt.Fprintf(stdout, "Total calls: %d\n", status.TotalCalls)
	fmt.Fprintf(stdout, "Storage dir: %s\n", status.StorageDir)
	return 0
}

func runAnalyticsToggle(enable bool, args []string, stdout, stderr io.Writer) int {
	verb := "disable"
	if enable {
		verb = "enable"
	}
	fs := flag.NewFlagSet("seismo analytics "+verb, flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "Output updated status as JSON")
	if code, ok := parseFlags("analytics "+verb, "Usage: seismo analytics "+verb+" [--json]", fs, args, stdout, stderr); !ok {
		return code
	}
	st, ok := getCLIAnalyticsStore(stderr, verb)
	if !ok {
		return 1
	}
	if err := st.SetEnabled(enable); err != nil {
		fmt.Fprintf(stderr, "seismo analytics %s: %v\n", verb, err)
		return 1
	}
	status, err := st.Status()
	if err != nil {
		fmt.Fprintf(stderr, "seismo analytics %s: %v\n", verb, err)
		return 1
	}
	if *asJSON {
		if err := writeJSON(stdout, status); err != nil {
			fmt.Fprintf(stderr, "seismo analytics %s: %v\n", verb, err)
			return 1
		}
		return 0
	}
	if enable {
		fmt.Fprintln(stdout, "Local analytics enabled.")
		if status.EnvDisabled && status.EnvReason != "" {
			fmt.Fprintf(stdout, "Note: currently overridden by %s.\n", status.EnvReason)
		}
	} else {
		fmt.Fprintln(stdout, "Local analytics disabled.")
	}
	return 0
}

func runAnalyticsShow(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("seismo analytics show", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "Output analytics summary as JSON")
	if code, ok := parseFlags("analytics show", "Usage: seismo analytics show [--json]", fs, args, stdout, stderr); !ok {
		return code
	}
	st, ok := getCLIAnalyticsStore(stderr, "show")
	if !ok {
		return 1
	}
	summary, err := st.Summary()
	if err != nil {
		fmt.Fprintf(stderr, "seismo analytics show: %v\n", err)
		return 1
	}
	if *asJSON {
		if err := writeJSON(stdout, summary); err != nil {
			fmt.Fprintf(stderr, "seismo analytics show: %v\n", err)
			return 1
		}
		return 0
	}
	fmt.Fprintf(stdout, "Sessions: %d (MCP: %d, CLI: %d) | Total calls: %d | Avg calls/session: %.2f\n",
		summary.TotalSessions, summary.MCPSessions, summary.CLISessions, summary.TotalCalls, summary.AvgCallsPerSession)

	fmt.Fprintln(stdout, "\nTools:")
	tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "TOOL\tCALLS\tSESSIONS\tADOPTION\tERRORS\tAVG_MS")
	for _, ts := range summary.ByTool {
		fmt.Fprintf(tw, "%s\t%d\t%d\t%.1f%%\t%d\t%.1f\n",
			ts.Tool, ts.Calls, ts.Sessions, ts.SessionPct, ts.ErrorCount, ts.AvgDurationMs)
	}
	_ = tw.Flush()

	if len(summary.UnusedTools) > 0 {
		fmt.Fprintf(stdout, "\nUnused tools: %s\n", strings.Join(summary.UnusedTools, ", "))
	}
	if len(summary.TopTransitions) > 0 {
		fmt.Fprintln(stdout, "\nTop transitions:")
		for _, tr := range summary.TopTransitions {
			fmt.Fprintf(stdout, "  %s -> %s: %d\n", tr.From, tr.To, tr.Count)
		}
	}
	if len(summary.TopSequences) > 0 {
		fmt.Fprintln(stdout, "\nTop sequences:")
		for _, seq := range summary.TopSequences {
			fmt.Fprintf(stdout, "  %s: %d\n", seq.Sequence, seq.Count)
		}
	}
	return 0
}

func runAnalyticsExport(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("seismo analytics export", flag.ContinueOnError)
	outPath := fs.String("out", "", "Write anonymized Summary JSON to file (0600)")
	if code, ok := parseFlags("analytics export", "Usage: seismo analytics export [--out <file>]", fs, args, stdout, stderr); !ok {
		return code
	}
	st, ok := getCLIAnalyticsStore(stderr, "export")
	if !ok {
		return 1
	}
	summary, err := st.Summary()
	if err != nil {
		fmt.Fprintf(stderr, "seismo analytics export: %v\n", err)
		return 1
	}
	if target := strings.TrimSpace(*outPath); target != "" {
		data, err := json.MarshalIndent(summary, "", "  ")
		if err != nil {
			fmt.Fprintf(stderr, "seismo analytics export: %v\n", err)
			return 1
		}
		data = append(data, '\n')
		if err := writeSecureFile(target, data); err != nil {
			fmt.Fprintf(stderr, "seismo analytics export: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "Wrote analytics summary to %s\n", target)
		if summary.ShareURL != "" {
			fmt.Fprintf(stderr, "Share URL: %s\n", summary.ShareURL)
		}
		return 0
	}
	if err := writeJSON(stdout, summary); err != nil {
		fmt.Fprintf(stderr, "seismo analytics export: %v\n", err)
		return 1
	}
	return 0
}

func runAnalyticsClear(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("seismo analytics clear", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "Output result as JSON")
	if code, ok := parseFlags("analytics clear", "Usage: seismo analytics clear [--json]", fs, args, stdout, stderr); !ok {
		return code
	}
	st, ok := getCLIAnalyticsStore(stderr, "clear")
	if !ok {
		return 1
	}
	removed, err := st.Clear()
	if err != nil {
		fmt.Fprintf(stderr, "seismo analytics clear: %v\n", err)
		return 1
	}
	if *asJSON {
		if err := writeJSON(stdout, map[string]int{"removed": removed}); err != nil {
			fmt.Fprintf(stderr, "seismo analytics clear: %v\n", err)
			return 1
		}
		return 0
	}
	fmt.Fprintf(stdout, "Cleared %d analytics session(s)\n", removed)
	return 0
}

// writeSecureFile writes data atomically with 0600 permissions and rejects symlink targets.
func writeSecureFile(path string, data []byte) error {
	clean := filepath.Clean(path)
	if err := rejectSymlinkTarget(clean); err != nil {
		return err
	}
	dir := filepath.Dir(clean)
	tmp, err := os.CreateTemp(dir, ".seismo-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpPath) }
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("chmod temp file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := rejectSymlinkTarget(clean); err != nil {
		cleanup()
		return err
	}
	if err := os.Rename(tmpPath, clean); err != nil {
		cleanup()
		return fmt.Errorf("rename temp file: %w", err)
	}
	return nil
}

func rejectSymlinkTarget(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("stat target %q: %w", path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing symlink target %q", path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("refusing non-regular target %q", path)
	}
	return nil
}
