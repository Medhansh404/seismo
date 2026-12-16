// Package cli implements the command-line dispatcher for seismo.
package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/profiler"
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
		Phase:   "Phase 2",
		Status:  "planned",
		Summary: "Read-only external pull connectors (Langfuse, LangSmith, MLflow, OTel) and local OTLP receiver.",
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
	case "triage":
		return runTriage(rest, stdout, stderr)
	case "profile":
		return runProfile(rest, stdout, stderr)
	case "hotspots":
		return runHotspots(rest, stdout, stderr)
	case "errors":
		return runErrors(rest, stdout, stderr)
	case "episodes":
		return runEpisodes(rest, stdout, stderr)
	case "graph":
		return runGraph(rest, stdout, stderr)
	case "diff":
		return runDiff(rest, stdout, stderr)
	case "span":
		return runSpan(rest, stdout, stderr)
	}

	if stub, ok := plannedCommands[cmd]; ok {
		return runStub(stub, rest, stdout, stderr)
	}

	fmt.Fprintf(stderr, "seismo: unknown command %q\nRun 'seismo help' for usage.\n", cmd)
	return 2
}

func parseFlags(cmd, usage string, fs *flag.FlagSet, args []string, stdout, stderr io.Writer) (int, bool) {
	fs.SetOutput(io.Discard)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(stdout, usage)
			return 0, false
		}
		fmt.Fprintf(stderr, "seismo %s: %v\n", cmd, err)
		return 2, false
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "seismo %s: unexpected argument %q\n", cmd, fs.Arg(0))
		return 2, false
	}
	return 0, true
}

func runTriage(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo triage --file <path> [--json] [--compact] [--idle-threshold 5m]"
	fs := flag.NewFlagSet("seismo triage", flag.ContinueOnError)
	filePath := fs.String("file", "", "Path to JSONL trace file")
	asJSON := fs.Bool("json", false, "Output TraceSummary as JSON")
	_ = fs.Bool("compact", true, "Output compact Run MRI triage digest")
	idleThreshold := fs.Duration("idle-threshold", profiler.DefaultConfig().IdleGapThreshold, "Idle gap threshold for episode folding")

	if code, ok := parseFlags("triage", usage, fs, args, stdout, stderr); !ok {
		return code
	}
	if strings.TrimSpace(*filePath) == "" {
		fmt.Fprintf(stderr, "seismo triage: --file is required\n%s\n", usage)
		return 2
	}

	trace, err := profiler.LoadFile(*filePath)
	if err != nil {
		fmt.Fprintf(stderr, "seismo triage: %v\n", err)
		return 1
	}

	cfg := profiler.DefaultConfig()
	cfg.IdleGapThreshold = *idleThreshold
	summary := profiler.Triage(trace, cfg)

	if *asJSON {
		if err := writeJSON(stdout, summary); err != nil {
			fmt.Fprintf(stderr, "seismo triage: %v\n", err)
			return 1
		}
		return 0
	}

	out := profiler.FormatTriageCompact(summary)
	if !strings.HasSuffix(out, "\n") {
		out += "\n"
	}
	fmt.Fprint(stdout, out)
	return 0
}

func runProfile(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo profile --file <path> [--json]"
	fs := flag.NewFlagSet("seismo profile", flag.ContinueOnError)
	filePath := fs.String("file", "", "Path to JSONL trace file")
	asJSON := fs.Bool("json", false, "Output ProfileReport as JSON")

	if code, ok := parseFlags("profile", usage, fs, args, stdout, stderr); !ok {
		return code
	}
	if strings.TrimSpace(*filePath) == "" {
		fmt.Fprintf(stderr, "seismo profile: --file is required\n%s\n", usage)
		return 2
	}

	trace, err := profiler.LoadFile(*filePath)
	if err != nil {
		fmt.Fprintf(stderr, "seismo profile: %v\n", err)
		return 1
	}

	report := profiler.Profile(trace, profiler.DefaultConfig())
	if *asJSON {
		if err := writeJSON(stdout, report); err != nil {
			fmt.Fprintf(stderr, "seismo profile: %v\n", err)
			return 1
		}
		return 0
	}

	s := report.Summary
	fmt.Fprintf(stdout, "Trace: %s (%s)\n", s.TraceID, s.WorkflowShape)
	fmt.Fprintf(stdout, "Wall: %s | Active: %s | Spans: %d | Episodes: %d | Errors: %d\n",
		formatDuration(s.WallDuration), formatDuration(s.ActiveDuration), s.SpanCount, len(s.Episodes), s.ErrorCount)
	fmt.Fprintf(stdout, "Tokens: %d (in=%d out=%d cache=%.1f%%) | Cost: $%.4f\n",
		s.Tokens.Total(), s.Tokens.Input, s.Tokens.Output, s.Tokens.CacheHitRatio()*100, s.CostUSD)

	if len(report.ByKind) > 0 {
		fmt.Fprintln(stdout, "\nBy Kind:")
		tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "KIND\tSPANS\tTOKENS\tCOST\tP95_MS\tERRORS")
		for _, row := range report.ByKind {
			fmt.Fprintf(tw, "%s\t%d\t%d\t$%.4f\t%.1f\t%d\n",
				row.Key, row.SpanCount, row.Tokens.Total(), row.CostUSD, row.P95DurationMs, row.ErrorCount)
		}
		_ = tw.Flush()
	}

	if len(report.ByModel) > 0 {
		fmt.Fprintln(stdout, "\nBy Model:")
		tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "MODEL\tSPANS\tTOKENS\tCACHE\tCOST\tP95_MS")
		for _, row := range report.ByModel {
			fmt.Fprintf(tw, "%s\t%d\t%d\t%.1f%%\t$%.4f\t%.1f\n",
				row.Key, row.SpanCount, row.Tokens.Total(), row.CacheHitRatio*100, row.CostUSD, row.P95DurationMs)
		}
		_ = tw.Flush()
	}

	if len(report.CriticalPath.Steps) > 0 {
		fmt.Fprintf(stdout, "\nCritical Path: %.1fms (%d steps)\n", report.CriticalPath.TotalDurationMs, len(report.CriticalPath.Steps))
		for _, step := range report.CriticalPath.Steps {
			fmt.Fprintf(stdout, "  - %s [%s] %s (%.1fms, self %.1fms, %d tok)\n",
				step.SpanID, step.Kind, step.Name, step.DurationMs, step.SelfMs, step.Tokens)
		}
	}

	return 0
}

func runHotspots(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo hotspots --file <path> [--by tokens|cost|duration|p95|cache_misses|errors] [--limit 10] [--json]"
	fs := flag.NewFlagSet("seismo hotspots", flag.ContinueOnError)
	filePath := fs.String("file", "", "Path to JSONL trace file")
	by := fs.String("by", "tokens", "Ranking metric: tokens|cost|duration|p95|cache_misses|errors")
	limit := fs.Int("limit", 10, "Maximum number of hotspots to return")
	asJSON := fs.Bool("json", false, "Output hotspots as JSON")

	if code, ok := parseFlags("hotspots", usage, fs, args, stdout, stderr); !ok {
		return code
	}
	if strings.TrimSpace(*filePath) == "" {
		fmt.Fprintf(stderr, "seismo hotspots: --file is required\n%s\n", usage)
		return 2
	}

	trace, err := profiler.LoadFile(*filePath)
	if err != nil {
		fmt.Fprintf(stderr, "seismo hotspots: %v\n", err)
		return 1
	}

	hotspots, err := profiler.Hotspots(trace, *by, *limit)
	if err != nil {
		fmt.Fprintf(stderr, "seismo hotspots: %v\n", err)
		return 2
	}
	if hotspots == nil {
		hotspots = []profiler.Hotspot{}
	}

	if *asJSON {
		if err := writeJSON(stdout, hotspots); err != nil {
			fmt.Fprintf(stderr, "seismo hotspots: %v\n", err)
			return 1
		}
		return 0
	}

	if len(hotspots) == 0 {
		fmt.Fprintln(stdout, "No hotspots found.")
		return 0
	}

	tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintf(tw, "KEY\tKIND\t%s\tCOUNT\tTOKENS\tCOST\tDUR_MS\tERRORS\n", strings.ToUpper(*by))
	for _, h := range hotspots {
		fmt.Fprintf(tw, "%s\t%s\t%.2f\t%d\t%d\t$%.4f\t%.1f\t%d\n",
			h.Key, h.Kind, h.Value, h.Count, h.Tokens, h.CostUSD, h.DurationMs, h.ErrorCount)
	}
	_ = tw.Flush()
	return 0
}

func runErrors(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo errors --file <path> [--json]"
	fs := flag.NewFlagSet("seismo errors", flag.ContinueOnError)
	filePath := fs.String("file", "", "Path to JSONL trace file")
	asJSON := fs.Bool("json", false, "Output error groups as JSON")

	if code, ok := parseFlags("errors", usage, fs, args, stdout, stderr); !ok {
		return code
	}
	if strings.TrimSpace(*filePath) == "" {
		fmt.Fprintf(stderr, "seismo errors: --file is required\n%s\n", usage)
		return 2
	}

	trace, err := profiler.LoadFile(*filePath)
	if err != nil {
		fmt.Fprintf(stderr, "seismo errors: %v\n", err)
		return 1
	}

	groups := profiler.Errors(trace)
	if groups == nil {
		groups = []profiler.ErrorGroup{}
	}

	if *asJSON {
		if err := writeJSON(stdout, groups); err != nil {
			fmt.Fprintf(stderr, "seismo errors: %v\n", err)
			return 1
		}
		return 0
	}

	if len(groups) == 0 {
		fmt.Fprintln(stdout, "No errors found.")
		return 0
	}

	tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "SIGNATURE\tCOUNT\tROOT\tFIRST_SPAN\tEPISODE\tNODES")
	for _, g := range groups {
		root := "no"
		if g.IsRootCause {
			root = "yes"
		}
		fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%s\t%s\n",
			g.Signature, g.Count, root, g.FirstSpanID, g.EpisodeID, strings.Join(g.AffectedNodes, ","))
	}
	_ = tw.Flush()
	return 0
}

func runEpisodes(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo episodes --file <path> [--json]"
	fs := flag.NewFlagSet("seismo episodes", flag.ContinueOnError)
	filePath := fs.String("file", "", "Path to JSONL trace file")
	asJSON := fs.Bool("json", false, "Output episodes as JSON")

	if code, ok := parseFlags("episodes", usage, fs, args, stdout, stderr); !ok {
		return code
	}
	if strings.TrimSpace(*filePath) == "" {
		fmt.Fprintf(stderr, "seismo episodes: --file is required\n%s\n", usage)
		return 2
	}

	trace, err := profiler.LoadFile(*filePath)
	if err != nil {
		fmt.Fprintf(stderr, "seismo episodes: %v\n", err)
		return 1
	}

	summary := profiler.Triage(trace, profiler.DefaultConfig())
	episodes := summary.Episodes
	if episodes == nil {
		episodes = []model.Episode{}
	}

	if *asJSON {
		if err := writeJSON(stdout, episodes); err != nil {
			fmt.Fprintf(stderr, "seismo episodes: %v\n", err)
			return 1
		}
		return 0
	}

	if len(episodes) == 0 {
		fmt.Fprintln(stdout, "No episodes found.")
		return 0
	}

	tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tLABEL\tSTART\tACTIVE\tSPANS\tTOKENS\tCOST\tERRORS")
	for _, ep := range episodes {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%d\t$%.4f\t%d\n",
			ep.ID, ep.Label, ep.Start.UTC().Format(time.RFC3339), formatDuration(ep.ActiveDuration),
			ep.SpanCount, ep.Tokens.Total(), ep.CostUSD, ep.ErrorCount)
	}
	_ = tw.Flush()

	if len(summary.IdleGaps) > 0 {
		fmt.Fprintf(stdout, "\nIdle Gaps (%d):\n", len(summary.IdleGaps))
		for _, gap := range summary.IdleGaps {
			fmt.Fprintf(stdout, "  - %s (%s -> %s)\n",
				formatDuration(gap.Duration), gap.Start.UTC().Format(time.RFC3339), gap.End.UTC().Format(time.RFC3339))
		}
	}
	return 0
}

func runGraph(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo graph --file <path> [--limit 20] [--json]"
	fs := flag.NewFlagSet("seismo graph", flag.ContinueOnError)
	filePath := fs.String("file", "", "Path to JSONL trace file")
	limit := fs.Int("limit", 20, "Maximum number of state-transition edges to show")
	asJSON := fs.Bool("json", false, "Output state graph edges as JSON")

	if code, ok := parseFlags("graph", usage, fs, args, stdout, stderr); !ok {
		return code
	}
	if strings.TrimSpace(*filePath) == "" {
		fmt.Fprintf(stderr, "seismo graph: --file is required\n%s\n", usage)
		return 2
	}

	trace, err := profiler.LoadFile(*filePath)
	if err != nil {
		fmt.Fprintf(stderr, "seismo graph: %v\n", err)
		return 1
	}

	edges := profiler.BuildStateGraph(trace.Spans)
	if *limit > 0 && len(edges) > *limit {
		edges = edges[:*limit]
	}
	if edges == nil {
		edges = []model.StateEdge{}
	}

	if *asJSON {
		if err := writeJSON(stdout, edges); err != nil {
			fmt.Fprintf(stderr, "seismo graph: %v\n", err)
			return 1
		}
		return 0
	}

	if len(edges) == 0 {
		fmt.Fprintln(stdout, "No state-transition edges found.")
		return 0
	}

	tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "FROM\tTO\tCOUNT\tTOKENS\tCOST\tP95_MS\tERRORS")
	for _, e := range edges {
		fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t$%.4f\t%.1f\t%d\n",
			e.From, e.To, e.Count, e.TotalTokens, e.TotalCostUSD, e.P95DurationMs, e.ErrorCount)
	}
	_ = tw.Flush()
	return 0
}

func runDiff(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo diff --base <path> --head <path> [--json]"
	fs := flag.NewFlagSet("seismo diff", flag.ContinueOnError)
	basePath := fs.String("base", "", "Path to baseline JSONL trace file")
	headPath := fs.String("head", "", "Path to candidate JSONL trace file")
	asJSON := fs.Bool("json", false, "Output TraceDiff as JSON")

	if code, ok := parseFlags("diff", usage, fs, args, stdout, stderr); !ok {
		return code
	}
	if strings.TrimSpace(*basePath) == "" || strings.TrimSpace(*headPath) == "" {
		fmt.Fprintf(stderr, "seismo diff: --base and --head are required\n%s\n", usage)
		return 2
	}

	baseTrace, err := profiler.LoadFile(*basePath)
	if err != nil {
		fmt.Fprintf(stderr, "seismo diff: base: %v\n", err)
		return 1
	}
	headTrace, err := profiler.LoadFile(*headPath)
	if err != nil {
		fmt.Fprintf(stderr, "seismo diff: head: %v\n", err)
		return 1
	}

	diff := profiler.Diff(baseTrace, headTrace, profiler.DefaultConfig())
	if *asJSON {
		if err := writeJSON(stdout, diff); err != nil {
			fmt.Fprintf(stderr, "seismo diff: %v\n", err)
			return 1
		}
		return 0
	}

	fmt.Fprintf(stdout, "Diff: %s -> %s\n", diff.BaseTraceID, diff.HeadTraceID)
	fmt.Fprintf(stdout, "Delta Wall: %+.1fms | Delta Active: %+.1fms\n", diff.DeltaWallMs, diff.DeltaActiveMs)
	fmt.Fprintf(stdout, "Delta Tokens: %+d | Delta Cost: %s | Delta Errors: %+d\n",
		diff.DeltaTokens, formatSignedUSD(diff.DeltaCostUSD), diff.DeltaErrors)
	fmt.Fprintf(stdout, "P95: %.1fms -> %.1fms | Cache Hit: %.1f%% -> %.1f%%\n",
		diff.BaseP95Ms, diff.HeadP95Ms, diff.BaseCacheHitRatio*100, diff.HeadCacheHitRatio*100)

	if len(diff.RegressedEdges) > 0 {
		fmt.Fprintln(stdout, "\nRegressed Edges:")
		tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "FROM\tTO\tCOUNT\tDELTA_TOKENS\tDELTA_COST\tDELTA_ERRORS")
		for _, edge := range diff.RegressedEdges {
			fmt.Fprintf(tw, "%s\t%s\t%d->%d\t%+d\t%s\t%+d\n",
				edge.From, edge.To, edge.BaseCount, edge.HeadCount,
				edge.DeltaTokens, formatSignedUSD(edge.DeltaCostUSD), edge.DeltaErrorCount)
		}
		_ = tw.Flush()
	}
	return 0
}

func runSpan(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo span --file <path> --id <span_id> [--json]"
	fs := flag.NewFlagSet("seismo span", flag.ContinueOnError)
	filePath := fs.String("file", "", "Path to JSONL trace file")
	spanID := fs.String("id", "", "Span ID to inspect")
	asJSON := fs.Bool("json", false, "Output SpanDetail as JSON")

	if code, ok := parseFlags("span", usage, fs, args, stdout, stderr); !ok {
		return code
	}
	if strings.TrimSpace(*filePath) == "" || strings.TrimSpace(*spanID) == "" {
		fmt.Fprintf(stderr, "seismo span: --file and --id are required\n%s\n", usage)
		return 2
	}

	trace, err := profiler.LoadFile(*filePath)
	if err != nil {
		fmt.Fprintf(stderr, "seismo span: %v\n", err)
		return 1
	}

	summary := profiler.Triage(trace, profiler.DefaultConfig())
	detail, err := profiler.InspectSpan(trace, *spanID, summary.Episodes)
	if err != nil {
		fmt.Fprintf(stderr, "seismo span: %v\n", err)
		return 2
	}

	if *asJSON {
		if err := writeJSON(stdout, detail); err != nil {
			fmt.Fprintf(stderr, "seismo span: %v\n", err)
			return 1
		}
		return 0
	}

	h := detail.Header
	fmt.Fprintf(stdout, "Span: %s (%s) [%s] status=%s\n", h.SpanID, h.Name, h.Kind, h.Status)
	if h.Model != "" {
		fmt.Fprintf(stdout, "Model: %s (%s)\n", h.Model, h.Provider)
	}
	fmt.Fprintf(stdout, "Duration: %.1fms (self %.1fms) | Tokens: %d (self %d) | Cost: $%.4f\n",
		detail.DurationMs, detail.SelfDurationMs, h.Tokens.Total(), detail.SelfTokens, h.CostUSD)
	if detail.EpisodeID != "" || h.ParentSpanID != "" {
		fmt.Fprintf(stdout, "Episode: %s | Parent: %s (%s) | Children: %d | Siblings: %d\n",
			detail.EpisodeID, h.ParentSpanID, detail.ParentName, detail.ChildCount, detail.SiblingCount)
	}
	if h.ErrorSignature != "" {
		fmt.Fprintf(stdout, "Error: %s\n", h.ErrorSignature)
	}
	if len(detail.Children) > 0 {
		fmt.Fprintln(stdout, "\nChildren:")
		tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "SPAN_ID\tNAME\tKIND\tDUR_MS\tTOKENS\tSTATUS")
		for _, ch := range detail.Children {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%.1f\t%d\t%s\n",
				ch.SpanID, ch.Name, ch.Kind, ch.DurationMs, ch.Tokens, ch.Status)
		}
		_ = tw.Flush()
	}
	return 0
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

func formatDuration(d time.Duration) string {
	if d < time.Second {
		return fmt.Sprintf("%dms", d.Milliseconds())
	}
	return d.Round(time.Millisecond).String()
}

func formatSignedUSD(v float64) string {
	if v >= 0 {
		return fmt.Sprintf("+$%.4f", v)
	}
	return fmt.Sprintf("-$%.4f", -v)
}

func printUsage(w io.Writer) {
	fmt.Fprint(w, `seismo - Agent-Native & Human-Minimal Telemetry Profiler

Usage:
  seismo <command> [flags]

Phase 1 Profiler Commands (support --json):
  triage     Zoom 0 Run MRI digest with idle-gap folding & anomaly bookmarks
  profile    Multi-scale episode, breakdown, critical-path & state-graph report
  hotspots   Top offending spans/groups by tokens, cost, duration, p95, cache_misses, or errors
  errors     Deduplicated error groups with causal root-cause attribution
  episodes   Active execution episodes and folded idle gaps
  graph      Compressed Zoom 1 state-transition graph
  diff       Structural and economic regression diff between two traces
  span       Zoom 2 structural inspection for a single span

Utility Commands:
  version    Print version and build metadata (supports --json)
  help       Show this help message

Roadmap Commands (Phase 2-4 stubs, support --json):
  ingest     External pull connectors & local OTLP receiver (Phase 2)
  mcp        Zero-port stdio MCP server for debugging agents (Phase 3)
  ui         Loopback-only embedded Canvas/WebGL UI (Phase 4)
`)
}
