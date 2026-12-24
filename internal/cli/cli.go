// Package cli implements the command-line dispatcher for seismo.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/Medhansh404/seismo/internal/analytics"
	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/mcp"
	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/profiler"
	"github.com/Medhansh404/seismo/internal/server"
	"github.com/Medhansh404/seismo/internal/version"
)

const (
	defaultFetchTimeout = time.Duration(0)
	defaultSliceTimeout = 60 * time.Second
)

var cliAnalyticsStore = func() *analytics.Store {
	return analytics.NewStore("")
}

// Run executes the seismo CLI using os.Stdin and returns the process exit code.
func Run(args []string, stdout, stderr io.Writer) int {
	return RunWithIO(args, os.Stdin, stdout, stderr)
}

// RunWithIO executes the seismo CLI with explicit I/O streams and returns the exit code.
func RunWithIO(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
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
		return runAnalyticalVerb(cmd, rest, stdout, stderr, runTriage)
	case "profile":
		return runAnalyticalVerb(cmd, rest, stdout, stderr, runProfile)
	case "hotspots":
		return runAnalyticalVerb(cmd, rest, stdout, stderr, runHotspots)
	case "errors":
		return runAnalyticalVerb(cmd, rest, stdout, stderr, runErrors)
	case "episodes":
		return runAnalyticalVerb(cmd, rest, stdout, stderr, runEpisodes)
	case "graph":
		return runAnalyticalVerb(cmd, rest, stdout, stderr, runGraph)
	case "diff":
		return runAnalyticalVerb(cmd, rest, stdout, stderr, runDiff)
	case "span":
		return runAnalyticalVerb(cmd, rest, stdout, stderr, runSpan)
	case "ingest":
		return runIngest(rest, stdout, stderr)
	case "cache":
		return runCache(rest, stdout, stderr)
	case "analytics":
		return runAnalytics(rest, stdout, stderr)
	case "report":
		return runReport(rest, stdout, stderr)
	case "slice":
		return runAnalyticalVerb(cmd, rest, stdout, stderr, runSlice)
	case "sql":
		return runAnalyticalVerb(cmd, rest, stdout, stderr, runSQL)
	case "mcp":
		return runMCP(rest, stdin, stdout, stderr)
	case "ui":
		return runUI(rest, stdout, stderr)
	}

	fmt.Fprintf(stderr, "seismo: unknown command %q\nRun 'seismo help' for usage.\n", cmd)
	return 2
}

func runAnalyticalVerb(cmd string, args []string, stdout, stderr io.Writer, fn func([]string, io.Writer, io.Writer) int) int {
	start := time.Now()
	code := fn(args, stdout, stderr)
	if !hasHelpFlag(args) {
		if st := cliAnalyticsStore(); st != nil {
			_ = st.RecordCLI(buildCLIAnalyticsInput(cmd, args, time.Since(start).Milliseconds(), code))
		}
	}
	return code
}

func hasHelpFlag(args []string) bool {
	for _, arg := range args {
		if arg == "--" {
			return false
		}
		if arg == "-h" || arg == "--help" || arg == "-help" {
			return true
		}
	}
	return false
}

func buildCLIAnalyticsInput(cmd string, args []string, durMs int64, code int) analytics.CallInput {
	var (
		filePath     string
		basePath     string
		headPath     string
		backend      string
		traceID      string
		by           string
		toID         string
		before       int
		after        int
		around       int
		asJSON       bool
		compact      bool
		fastSet      bool
		fastVal      bool
		noRedactSet  bool
		noRedactVal  bool
		hasLimit     bool
		hasThreshold bool
	)

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			continue
		}
		raw := strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-")
		name, val, hasEq := strings.Cut(raw, "=")
		switch name {
		case "json":
			asJSON = parseCLIBoolFlag(val, hasEq)
		case "compact":
			compact = parseCLIBoolFlag(val, hasEq)
		case "no-redact":
			noRedactSet = true
			noRedactVal = parseCLIBoolFlag(val, hasEq)
		case "fast":
			fastSet = true
			fastVal = parseCLIBoolFlag(val, hasEq)
		case "h", "help":
		case "file", "base", "head", "backend", "trace", "by", "limit", "idle-threshold", "to-id", "before", "after", "around":
			if !hasEq && i+1 < len(args) {
				i++
				val = args[i]
			}
			switch name {
			case "file":
				filePath = strings.TrimSpace(val)
			case "base":
				basePath = strings.TrimSpace(val)
			case "head":
				headPath = strings.TrimSpace(val)
			case "backend":
				backend = strings.TrimSpace(val)
			case "trace":
				traceID = strings.TrimSpace(val)
			case "by":
				by = strings.TrimSpace(val)
			case "limit":
				hasLimit = true
			case "idle-threshold":
				hasThreshold = true
			case "to-id":
				toID = strings.TrimSpace(val)
			case "before":
				if n, err := strconv.Atoi(strings.TrimSpace(val)); err == nil && n > 0 {
					before = n
				}
			case "after":
				if n, err := strconv.Atoi(strings.TrimSpace(val)); err == nil && n > 0 {
					after = n
				}
			case "around":
				if n, err := strconv.Atoi(strings.TrimSpace(val)); err == nil && n > 0 {
					around = n
				}
			}
		default:
			if !hasEq && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
			}
		}
	}

	var sourceKind, targetKey string
	if cmd == "diff" {
		hasFile := basePath != "" || headPath != ""
		sourceKind = analytics.NormalizeSourceKind(backend, hasFile)
		if hasFile {
			var cleanBase, cleanHead string
			if basePath != "" {
				cleanBase = filepath.Clean(basePath)
			}
			if headPath != "" {
				cleanHead = filepath.Clean(headPath)
			}
			targetKey = "diff:file:" + cleanBase + "->" + cleanHead
		}
	} else {
		hasFile := filePath != ""
		sourceKind = analytics.NormalizeSourceKind(backend, hasFile)
		switch {
		case backend != "" && traceID != "":
			targetKey = "backend:" + strings.ToLower(backend) + ":" + traceID
		case hasFile:
			targetKey = "file:" + filepath.Clean(filePath)
		case backend != "":
			targetKey = "backend:" + strings.ToLower(backend)
		}
	}

	var flags analytics.CallFlags
	if asJSON {
		flags.Format = "json"
	} else if compact {
		flags.Format = "compact"
	}
	if cmd == "hotspots" && by != "" {
		flags.HotspotsBy = by
	}
	if cmd == "slice" {
		switch {
		case toID != "":
			flags.SliceMode = "range"
		case before > 0 || after > 0 || around > 0:
			flags.SliceMode = "window"
		default:
			flags.SliceMode = "single"
		}
		if noRedactSet {
			v := noRedactVal
			flags.NoRedact = &v
		}
	}
	if fastSet {
		v := fastVal
		flags.Fast = &v
	}
	if hasLimit {
		v := true
		flags.HasLimit = &v
	}
	if hasThreshold {
		v := true
		flags.HasThreshold = &v
	}

	errKind := "none"
	if code == 2 {
		errKind = "bad_args"
	} else if code != 0 {
		errKind = "load_error"
	}

	return analytics.CallInput{
		Tool:       cmd,
		TargetKey:  targetKey,
		DurationMs: durMs,
		OK:         code == 0,
		ErrorKind:  errKind,
		SourceKind: sourceKind,
		Flags:      flags,
	}
}

func parseCLIBoolFlag(val string, hasEq bool) bool {
	if !hasEq {
		return true
	}
	b, err := strconv.ParseBool(strings.TrimSpace(val))
	if err != nil {
		return true
	}
	return b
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

type ingestPullResult struct {
	TraceID   string             `json:"trace_id"`
	Backend   string             `json:"backend"`
	SpanCount int                `json:"span_count"`
	OutPath   string             `json:"out_path,omitempty"`
	Spans     []model.SpanHeader `json:"spans"`
}

func runIngest(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo ingest <pull|otlp> [flags]"
	if len(args) == 0 {
		fmt.Fprintf(stderr, "seismo ingest: subcommand required (pull or otlp)\n%s\n", usage)
		return 2
	}
	switch args[0] {
	case "-h", "--help", "help":
		fmt.Fprintln(stdout, usage)
		fmt.Fprintln(stdout, "  pull   Pull trace headers from langfuse|langfuse-ch|langsmith|mlflow|tempo|clickhouse")
		fmt.Fprintln(stdout, "  otlp   Start loopback-guarded local OTLP/HTTP trace receiver")
		return 0
	case "pull":
		return runIngestPull(args[1:], stdout, stderr)
	case "otlp":
		return runIngestOTLP(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "seismo ingest: unknown subcommand %q\n%s\n", args[0], usage)
		return 2
	}
}

func runIngestPull(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo ingest pull --backend langfuse|langfuse-ch|langsmith|mlflow|tempo|clickhouse --trace <id> [--url ...] [--project ...] [--database ...] [--from RFC3339] [--to RFC3339] [--out <file.jsonl>] [--timeout 0] [--triage] [--fast] [--no-cache] [--refresh] [--json]"
	fs := flag.NewFlagSet("seismo ingest pull", flag.ContinueOnError)
	backend := fs.String("backend", "", "External backend: langfuse|langfuse-ch|langsmith|mlflow|tempo|clickhouse")
	traceID := fs.String("trace", "", "Trace ID to fetch")
	baseURL := fs.String("url", "", "Backend base URL")
	project := fs.String("project", "", "Project name/ID (LangSmith, Langfuse CH)")
	experiment := fs.String("experiment", "", "Experiment ID (MLflow)")
	database := fs.String("database", "", "Database name (ClickHouse, Langfuse CH)")
	table := fs.String("table", "", "Table name (ClickHouse)")
	fromRaw := fs.String("from", "", "Window start timestamp (RFC3339)")
	toRaw := fs.String("to", "", "Window end timestamp (RFC3339)")
	outPath := fs.String("out", "", "Write pulled headers as JSONL to path")
	timeout := fs.Duration("timeout", defaultFetchTimeout, "Optional overall timeout for pulling trace headers (0 = per-page timeout only)")
	doTriage := fs.Bool("triage", false, "Run Zoom 0 triage on pulled trace")
	fast := fs.Bool("fast", false, "Use server-side push-down Zoom 0 triage when supported")
	noCache := fs.Bool("no-cache", false, "Bypass local disk header cache")
	refresh := fs.Bool("refresh", false, "Force fresh fetch and update local disk header cache")
	asJSON := fs.Bool("json", false, "Output result as JSON")

	if code, ok := parseFlags("ingest pull", usage, fs, args, stdout, stderr); !ok {
		return code
	}
	if *timeout < 0 {
		fmt.Fprintf(stderr, "seismo ingest pull: --timeout must be non-negative\n%s\n", usage)
		return 2
	}
	if strings.TrimSpace(*backend) == "" || strings.TrimSpace(*traceID) == "" {
		fmt.Fprintf(stderr, "seismo ingest pull: --backend and --trace are required\n%s\n", usage)
		return 2
	}
	fromTime, toTime, err := parseTimeWindow(*fromRaw, *toRaw)
	if err != nil {
		fmt.Fprintf(stderr, "seismo ingest pull: %v\n%s\n", err, usage)
		return 2
	}

	rawConn, err := buildConnector(*backend, *baseURL, *project, *experiment, *database, *table)
	if err != nil {
		fmt.Fprintf(stderr, "seismo ingest pull: %v\n", err)
		return 2
	}
	conn := rawConn
	if !*noCache {
		connBase, connHint := connectorMetaFromEnv(*backend, *baseURL)
		if cached, cerr := ingest.NewCachedConnector(rawConn, ingest.DiskCacheConfig{
			BypassRead: *refresh,
			BaseURL:    connBase,
			AccountKey: connHint,
		}); cerr == nil {
			conn = cached
		}
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx := sigCtx
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(sigCtx, *timeout)
		defer cancel()
	}

	if *doTriage && *fast {
		if rt, ok := rawConn.(ingest.RemoteTriager); ok {
			summary, terr := rt.TriageRemote(ctx, *traceID, ingest.RemoteTriageOptions{
				IdleGapThreshold: profiler.DefaultConfig().IdleGapThreshold,
			})
			if terr != nil {
				fmt.Fprintf(stderr, "seismo ingest pull: %v\n", terr)
				return 1
			}
			if *asJSON {
				if err := writeJSON(stdout, summary); err != nil {
					fmt.Fprintf(stderr, "seismo ingest pull: %v\n", err)
					return 1
				}
				return 0
			}
			out := profiler.FormatTriageCompact(summary)
			if !strings.HasSuffix(out, "\n") {
				out += "\n"
			}
			if summary.Approximate && !strings.Contains(out, "[approximate]") {
				out += "[approximate] server-side push-down summary\n"
			}
			fmt.Fprint(stdout, out)
			return 0
		}
	}

	var headers []model.SpanHeader
	if !fromTime.IsZero() || !toTime.IsZero() {
		if wf, ok := conn.(ingest.WindowFetcher); ok {
			headers, err = wf.FetchHeadersWindow(ctx, *traceID, fromTime, toTime)
		} else {
			headers, err = conn.FetchHeaders(ctx, *traceID)
			if err == nil {
				headers = filterHeadersWindow(headers, fromTime, toTime)
			}
		}
	} else {
		headers, err = conn.FetchHeaders(ctx, *traceID)
	}
	if err != nil {
		var partial *ingest.PartialFetchError
		if errors.As(err, &partial) && len(partial.Headers) > 0 {
			if strings.TrimSpace(*outPath) != "" {
				if werr := writeHeadersJSONL(*outPath, partial.Headers); werr != nil {
					fmt.Fprintf(stderr, "seismo ingest pull: %v\n", werr)
				}
			}
			if partial.TotalSpans > 0 {
				pct := (len(partial.Headers) * 100) / partial.TotalSpans
				if pct < 1 {
					pct = 1
				}
				if pct > 99 {
					pct = 99
				}
				fmt.Fprintf(stderr, "Partial/incomplete fetch: %d / %d spans (%d%%) checkpointed — re-run to resume.\n", len(partial.Headers), partial.TotalSpans, pct)
			} else {
				fmt.Fprintf(stderr, "Partial/incomplete fetch: %d spans checkpointed — re-run to resume.\n", len(partial.Headers))
			}
		}
		fmt.Fprintf(stderr, "seismo ingest pull: %v\n", err)
		return 1
	}

	if strings.TrimSpace(*outPath) != "" {
		if err := writeHeadersJSONL(*outPath, headers); err != nil {
			fmt.Fprintf(stderr, "seismo ingest pull: %v\n", err)
			return 1
		}
	}

	if *doTriage {
		trace, err := profiler.NewTrace(*traceID, conn.Name(), headers)
		if err != nil {
			fmt.Fprintf(stderr, "seismo ingest pull: %v\n", err)
			return 1
		}
		summary := profiler.Triage(trace, profiler.DefaultConfig())
		if *asJSON {
			if err := writeJSON(stdout, summary); err != nil {
				fmt.Fprintf(stderr, "seismo ingest pull: %v\n", err)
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

	if headers == nil {
		headers = []model.SpanHeader{}
	}
	if *asJSON {
		res := ingestPullResult{
			TraceID:   *traceID,
			Backend:   conn.Name(),
			SpanCount: len(headers),
			OutPath:   *outPath,
			Spans:     headers,
		}
		if err := writeJSON(stdout, res); err != nil {
			fmt.Fprintf(stderr, "seismo ingest pull: %v\n", err)
			return 1
		}
		return 0
	}

	fmt.Fprintf(stdout, "Pulled %d spans for trace %s from %s\n", len(headers), *traceID, conn.Name())
	if strings.TrimSpace(*outPath) != "" {
		fmt.Fprintf(stdout, "Wrote %s\n", *outPath)
	}
	return 0
}

func runIngestOTLP(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo ingest otlp [--addr 127.0.0.1:4318] [--auth-token ...] [--behind-proxy] [--max-traces 100]"
	fs := flag.NewFlagSet("seismo ingest otlp", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:4318", "Listen address (loopback by default)")
	authToken := fs.String("auth-token", "", "Bearer auth token required for non-loopback binds")
	behindProxy := fs.Bool("behind-proxy", false, "Acknowledge reverse-proxy auth for non-loopback binds")
	maxTraces := fs.Int("max-traces", 100, "Maximum traces held in memory")
	ttl := fs.Duration("ttl", time.Hour, "Retention TTL for in-memory traces")

	if code, ok := parseFlags("ingest otlp", usage, fs, args, stdout, stderr); !ok {
		return code
	}

	store := ingest.NewMemoryStore(*maxTraces, *ttl)
	recv, err := ingest.NewOTLPReceiver(ingest.OTLPConfig{
		Addr:        *addr,
		AuthToken:   *authToken,
		BehindProxy: *behindProxy,
		Store:       store,
	})
	if err != nil {
		fmt.Fprintf(stderr, "seismo ingest otlp: %v\n", err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	fmt.Fprintf(stdout, "seismo ingest otlp: listening on %s\n", *addr)
	if err := recv.Start(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(stderr, "seismo ingest otlp: %v\n", err)
		return 1
	}
	return 0
}

func runSlice(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo slice (--file <path> | --backend <name> --trace <id> | --file <path> --backend <name>) --id <span_id> [--to-id <span_id>] [--before N] [--after N] [--around N] [--max-spans 10] [--max-total-bytes 16384] [--depth 3] [--max-bytes 4096] [--max-lines 80] [--offset 0] [--timeout 60s] [--no-redact] [--json]"
	fs := flag.NewFlagSet("seismo slice", flag.ContinueOnError)
	filePath := fs.String("file", "", "Path to local trace file")
	backend := fs.String("backend", "", "External backend: langfuse|langfuse-ch|langsmith|mlflow|tempo|clickhouse")
	traceID := fs.String("trace", "", "Trace ID (required with --backend when --file is omitted)")
	baseURL := fs.String("url", "", "Backend base URL")
	project := fs.String("project", "", "Project name/ID (LangSmith, Langfuse CH)")
	experiment := fs.String("experiment", "", "Experiment ID (MLflow)")
	database := fs.String("database", "", "Database name (ClickHouse, Langfuse CH)")
	table := fs.String("table", "", "Table name (ClickHouse)")
	spanID := fs.String("id", "", "Span ID to slice (or window anchor)")
	toSpanID := fs.String("to-id", "", "End span ID for an inclusive chronological range")
	before := fs.Int("before", 0, "Preceding spans to include before anchor")
	after := fs.Int("after", 0, "Following spans to include after anchor")
	around := fs.Int("around", 0, "Symmetric window size (sets both --before and --after)")
	maxSpans := fs.Int("max-spans", profiler.DefaultWindowMaxSpans, "Maximum spans to include in window or descent")
	maxTotalBytes := fs.Int("max-total-bytes", ingest.SliceDefaultMaxTotalBytes, "Aggregate byte budget across window or descendants")
	depth := fs.Int("depth", profiler.DefaultDescentDepth, "Max child-span descent depth for empty wrapper spans (0 disables)")
	maxBytes := fs.Int("max-bytes", 4096, "Maximum bytes per input/output slice")
	maxLines := fs.Int("max-lines", 80, "Maximum lines per input/output slice")
	offset := fs.Int("offset", 0, "Byte offset into raw input/output")
	timeout := fs.Duration("timeout", defaultSliceTimeout, "Timeout for fetching remote span payload")
	noRedact := fs.Bool("no-redact", false, "Disable default outbound secret/PII redaction")
	asJSON := fs.Bool("json", false, "Output PayloadSlice or PayloadWindow as JSON")

	if code, ok := parseFlags("slice", usage, fs, args, stdout, stderr); !ok {
		return code
	}
	if *timeout <= 0 {
		fmt.Fprintf(stderr, "seismo slice: --timeout must be positive\n%s\n", usage)
		return 2
	}

	id := strings.TrimSpace(*spanID)
	toID := strings.TrimSpace(*toSpanID)
	hasFile := strings.TrimSpace(*filePath) != ""
	hasBackend := strings.TrimSpace(*backend) != ""
	if id == "" || (!hasFile && !hasBackend) {
		fmt.Fprintf(stderr, "seismo slice: --id and at least one of --file or --backend are required\n%s\n", usage)
		return 2
	}
	if hasBackend && !hasFile && strings.TrimSpace(*traceID) == "" {
		fmt.Fprintf(stderr, "seismo slice: --trace is required with --backend when --file is omitted\n%s\n", usage)
		return 2
	}

	winBefore := max(0, *before)
	winAfter := max(0, *after)
	if *around > 0 {
		winBefore = max(winBefore, *around)
		winAfter = max(winAfter, *around)
	}
	descentDepth := max(0, *depth)
	spanCap := *maxSpans
	if spanCap <= 0 {
		spanCap = profiler.DefaultWindowMaxSpans
	} else if spanCap > profiler.HardWindowMaxSpans {
		spanCap = profiler.HardWindowMaxSpans
	}
	totalByteCap := *maxTotalBytes
	if totalByteCap <= 0 {
		totalByteCap = ingest.SliceDefaultMaxTotalBytes
	} else if totalByteCap > ingest.SliceHardMaxTotalBytes {
		totalByteCap = ingest.SliceHardMaxTotalBytes
	}

	opts := ingest.SliceOptions{
		MaxBytes:      *maxBytes,
		MaxLines:      *maxLines,
		OffsetBytes:   *offset,
		MaxTotalBytes: totalByteCap,
		NoRedact:      *noRedact,
	}

	var conn ingest.Connector
	var ctx context.Context
	var cancel context.CancelFunc
	var stop context.CancelFunc
	if hasBackend {
		rawConn, cerr := buildConnector(*backend, *baseURL, *project, *experiment, *database, *table)
		if cerr != nil {
			fmt.Fprintf(stderr, "seismo slice: %v\n", cerr)
			return 2
		}
		conn = rawConn
		connBase, connHint := connectorMetaFromEnv(*backend, *baseURL)
		if cached, cerr := ingest.NewCachedConnector(rawConn, ingest.DiskCacheConfig{
			BaseURL:    connBase,
			AccountKey: connHint,
		}); cerr == nil {
			conn = cached
		}
		var sigCtx context.Context
		sigCtx, stop = signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		ctx, cancel = context.WithTimeout(sigCtx, *timeout)
		defer cancel()
	} else {
		ctx = context.Background()
	}

	totalStart := time.Now()
	isWindow := toID != "" || winBefore > 0 || winAfter > 0
	if isWindow {
		return runSliceWindow(ctx, *filePath, conn, strings.TrimSpace(*traceID), id, toID, winBefore, winAfter, spanCap, descentDepth, opts, *asJSON, totalStart, stdout, stderr)
	}
	return runSliceSingle(ctx, *filePath, conn, strings.TrimSpace(*traceID), id, spanCap, descentDepth, opts, *asJSON, totalStart, stdout, stderr)
}

func runSliceSingle(ctx context.Context, filePath string, conn ingest.Connector, traceID, spanID string, maxSpans, depth int, opts ingest.SliceOptions, asJSON bool, totalStart time.Time, stdout, stderr io.Writer) int {
	hasFile := strings.TrimSpace(filePath) != ""
	hasBackend := conn != nil

	var tr *profiler.Trace
	var header *model.SpanHeader
	var raw ingest.RawPayload
	var err error
	var spansFetched int

	fetchStart := time.Now()
	if hasBackend {
		if hasFile {
			tr, err = profiler.LoadFile(filePath)
			if err != nil {
				fmt.Fprintf(stderr, "seismo slice: %v\n", err)
				return 1
			}
			if h, ok := cliFindSpanHeader(tr, spanID); ok {
				header = &h
				traceID = firstNonEmpty(traceID, h.Payload.TraceID, h.TraceID, tr.TraceID)
			} else {
				traceID = firstNonEmpty(traceID, tr.TraceID)
			}
		}
		ref := model.PayloadRef{Backend: conn.Name(), TraceID: traceID, SpanID: spanID}
		if header != nil {
			ref = cliPayloadRefForSpan(conn, traceID, *header)
		}
		payloads, fetchErrs, _, _ := ingest.FetchPayloadWindow(ctx, conn, nil, []model.PayloadRef{ref}, 1)
		if ferr := fetchErrs[spanID]; ferr != nil {
			fmt.Fprintf(stderr, "seismo slice: %v\n", ferr)
			return 1
		}
		var ok bool
		raw, ok = payloads[spanID]
		if !ok {
			fmt.Fprintf(stderr, "seismo slice: span %q payload not found\n", spanID)
			return 1
		}
		spansFetched = len(payloads)
	} else {
		raw, err = ingest.LoadPayloadFromFile(filePath, spanID)
		if err != nil {
			fmt.Fprintf(stderr, "seismo slice: %v\n", err)
			return 1
		}
		spansFetched = 1
	}
	fetchMs := time.Since(fetchStart).Milliseconds()

	sliced := ingest.SlicePayload(raw, opts)
	if header != nil {
		cliApplyHeaderMeta(&sliced, *header)
	}

	if !sliced.HasContent() && depth > 0 {
		if tr == nil {
			if hasFile {
				tr, _ = profiler.LoadFile(filePath)
			} else if hasBackend && traceID != "" {
				if headers, herr := conn.FetchHeaders(ctx, traceID); herr == nil {
					tr, _ = profiler.NewTrace(traceID, conn.Name(), headers)
				}
			}
		}
		if tr != nil {
			if header == nil {
				if h, ok := cliFindSpanHeader(tr, spanID); ok {
					cliApplyHeaderMeta(&sliced, h)
				}
			}
			cands := profiler.SelectDescendants(tr, spanID, depth, maxSpans, nil)
			if len(cands) > 0 {
				descStart := time.Now()
				descPayloads := cliFetchCandidatePayloads(ctx, filePath, conn, traceID, cands)
				fetchMs += time.Since(descStart).Milliseconds()
				spansFetched += len(descPayloads)

				remBytes := opts.MaxTotalBytes
				for _, cand := range cands {
					if remBytes <= 0 {
						break
					}
					rawDesc, ok := descPayloads[cand.Span.SpanID]
					if !ok {
						continue
					}
					descOpts := opts
					if descOpts.MaxBytes > remBytes {
						descOpts.MaxBytes = remBytes
					}
					desc := ingest.SlicePayload(rawDesc, descOpts)
					if !desc.HasContent() {
						continue
					}
					cliApplyHeaderMeta(&desc, cand.Span)
					desc.Depth = cand.Depth
					remBytes -= cliSliceContentBytes(desc)
					if desc.Timing != nil {
						if sliced.Timing == nil {
							sliced.Timing = &ingest.SliceTiming{}
						}
						sliced.Timing.ExtractUs += desc.Timing.ExtractUs
						sliced.Timing.RedactUs += desc.Timing.RedactUs
						sliced.Timing.TokensEst += desc.Timing.TokensEst
					}
					sliced.Descendants = append(sliced.Descendants, desc)
				}
			}
		}
	}

	if sliced.Timing == nil {
		sliced.Timing = &ingest.SliceTiming{}
	}
	sliced.Timing.FetchMs = fetchMs
	sliced.Timing.TotalMs = time.Since(totalStart).Milliseconds()
	sliced.Timing.SpansFetched = spansFetched
	if sliced.Timing.TokensEst == 0 {
		sliced.Timing.TokensEst = profiler.EstimateTokens(ingest.FormatSliceCompact(sliced))
	}

	if asJSON {
		if err := writeJSON(stdout, sliced); err != nil {
			fmt.Fprintf(stderr, "seismo slice: %v\n", err)
			return 1
		}
		return 0
	}

	fmt.Fprintln(stdout, ingest.FormatSliceCompact(sliced))
	return 0
}

func runSliceWindow(ctx context.Context, filePath string, conn ingest.Connector, traceID, spanID, toSpanID string, before, after, maxSpans, depth int, opts ingest.SliceOptions, asJSON bool, totalStart time.Time, stdout, stderr io.Writer) int {
	hasFile := strings.TrimSpace(filePath) != ""
	hasBackend := conn != nil

	var tr *profiler.Trace
	var err error
	if hasFile {
		tr, err = profiler.LoadFile(filePath)
	} else {
		var headers []model.SpanHeader
		headers, err = conn.FetchHeaders(ctx, traceID)
		if err == nil {
			tr, err = profiler.NewTrace(traceID, conn.Name(), headers)
		}
	}
	if err != nil {
		fmt.Fprintf(stderr, "seismo slice: %v\n", err)
		return 1
	}

	winSelStart := time.Now()
	spanWin, err := profiler.SelectSpanWindow(tr, profiler.WindowOptions{
		SpanID:   spanID,
		ToSpanID: toSpanID,
		Before:   before,
		After:    after,
		MaxSpans: maxSpans,
	})
	winSelectUs := time.Since(winSelStart).Microseconds()
	if err != nil {
		fmt.Fprintf(stderr, "seismo slice: %v\n", err)
		return 1
	}

	var payloads map[string]ingest.RawPayload
	var fetchErrs map[string]error
	var spansFetched int

	fetchStart := time.Now()
	if hasBackend {
		effectiveTrace := firstNonEmpty(traceID, tr.TraceID)
		refs := make([]model.PayloadRef, 0, len(spanWin.Spans))
		for _, h := range spanWin.Spans {
			refs = append(refs, cliPayloadRefForSpan(conn, effectiveTrace, h))
		}
		payloads, fetchErrs, _, _ = ingest.FetchPayloadWindow(ctx, conn, nil, refs, 0)
		spansFetched = len(payloads)
		traceID = effectiveTrace
	} else {
		ids := make([]string, 0, len(spanWin.Spans))
		for _, h := range spanWin.Spans {
			ids = append(ids, h.SpanID)
		}
		payloads, err = ingest.LoadPayloadsFromFile(filePath, ids)
		if err != nil {
			fmt.Fprintf(stderr, "seismo slice: %v\n", err)
			return 1
		}
		spansFetched = len(payloads)
	}
	fetchMs := time.Since(fetchStart).Milliseconds()

	win := ingest.SliceWindow(spanWin.Spans, payloads, fetchErrs, opts)

	if depth > 0 {
		exclude := make(map[string]struct{}, len(spanWin.Spans))
		usedBytes := 0
		for _, sp := range win.Spans {
			exclude[sp.SpanID] = struct{}{}
			usedBytes += cliSliceContentBytes(sp)
		}
		remSpans := maxSpans - len(win.Spans)
		remBytes := opts.MaxTotalBytes - usedBytes
		if remSpans > 0 && remBytes > 0 {
			type wrapperCands struct {
				idx   int
				cands []profiler.DescendantCandidate
			}
			var batches []wrapperCands
			var allCands []profiler.DescendantCandidate
			for i := range win.Spans {
				if win.Spans[i].HasContent() || win.Spans[i].FetchError != "" || remSpans <= 0 {
					continue
				}
				cands := profiler.SelectDescendants(tr, win.Spans[i].SpanID, depth, remSpans, exclude)
				if len(cands) == 0 {
					continue
				}
				for _, c := range cands {
					exclude[c.Span.SpanID] = struct{}{}
				}
				remSpans -= len(cands)
				batches = append(batches, wrapperCands{idx: i, cands: cands})
				allCands = append(allCands, cands...)
			}
			if len(allCands) > 0 {
				descStart := time.Now()
				descPayloads := cliFetchCandidatePayloads(ctx, filePath, conn, traceID, allCands)
				fetchMs += time.Since(descStart).Milliseconds()
				spansFetched += len(descPayloads)

				for _, b := range batches {
					for _, cand := range b.cands {
						if remBytes <= 0 {
							break
						}
						rawDesc, ok := descPayloads[cand.Span.SpanID]
						if !ok {
							continue
						}
						descOpts := opts
						if descOpts.MaxBytes > remBytes {
							descOpts.MaxBytes = remBytes
						}
						desc := ingest.SlicePayload(rawDesc, descOpts)
						if !desc.HasContent() {
							continue
						}
						cliApplyHeaderMeta(&desc, cand.Span)
						desc.Depth = cand.Depth
						remBytes -= cliSliceContentBytes(desc)
						win.RedactedCount += desc.RedactedCount
						if desc.Timing != nil {
							win.Timing.ExtractUs += desc.Timing.ExtractUs
							win.Timing.RedactUs += desc.Timing.RedactUs
							win.Timing.TokensEst += desc.Timing.TokensEst
						}
						win.Spans[b.idx].Descendants = append(win.Spans[b.idx].Descendants, desc)
					}
				}
			}
		}
	}

	win.AnchorSpanID = spanWin.AnchorSpanID
	win.ToSpanID = spanWin.ToSpanID
	win.TotalMatched = spanWin.TotalMatched
	win.Truncated = win.Truncated || spanWin.Truncated
	win.NextSpanID = spanWin.NextSpanID
	win.PrevSpanID = spanWin.PrevSpanID
	win.Timing.WindowSelectUs = winSelectUs
	win.Timing.FetchMs = fetchMs
	win.Timing.TotalMs = time.Since(totalStart).Milliseconds()
	win.Timing.SpansFetched = spansFetched
	if win.Timing.TokensEst == 0 {
		win.Timing.TokensEst = profiler.EstimateTokens(ingest.FormatWindowCompact(win))
	}

	if asJSON {
		if err := writeJSON(stdout, win); err != nil {
			fmt.Fprintf(stderr, "seismo slice: %v\n", err)
			return 1
		}
		return 0
	}

	fmt.Fprintln(stdout, ingest.FormatWindowCompact(win))
	return 0
}

func cliFetchCandidatePayloads(ctx context.Context, filePath string, conn ingest.Connector, traceID string, cands []profiler.DescendantCandidate) map[string]ingest.RawPayload {
	if len(cands) == 0 {
		return nil
	}
	if conn != nil {
		refs := make([]model.PayloadRef, 0, len(cands))
		for _, c := range cands {
			refs = append(refs, cliPayloadRefForSpan(conn, traceID, c.Span))
		}
		payloads, _, _, _ := ingest.FetchPayloadWindow(ctx, conn, nil, refs, 0)
		return payloads
	}
	if strings.TrimSpace(filePath) != "" {
		ids := make([]string, 0, len(cands))
		for _, c := range cands {
			ids = append(ids, c.Span.SpanID)
		}
		payloads, err := ingest.LoadPayloadsFromFile(filePath, ids)
		if err != nil {
			return nil
		}
		return payloads
	}
	return nil
}

func cliFindSpanHeader(tr *profiler.Trace, spanID string) (model.SpanHeader, bool) {
	if tr == nil || spanID == "" {
		return model.SpanHeader{}, false
	}
	for _, sp := range tr.Spans {
		if sp.SpanID == spanID {
			return sp, true
		}
	}
	return model.SpanHeader{}, false
}

func cliPayloadRefForSpan(conn ingest.Connector, fallbackTraceID string, h model.SpanHeader) model.PayloadRef {
	ref := h.Payload
	if ref.Backend == "" && conn != nil {
		ref.Backend = conn.Name()
	}
	if ref.TraceID == "" {
		ref.TraceID = firstNonEmpty(h.TraceID, fallbackTraceID)
	}
	if ref.SpanID == "" {
		ref.SpanID = h.SpanID
	}
	return ref
}

func cliApplyHeaderMeta(ps *ingest.PayloadSlice, h model.SpanHeader) {
	if ps.SpanName == "" {
		ps.SpanName = h.Name
	}
	if ps.SpanKind == "" {
		ps.SpanKind = string(h.Kind)
	}
	if ps.Status == "" {
		ps.Status = string(h.Status)
	}
	if ps.ErrorSignature == "" {
		ps.ErrorSignature = h.ErrorSignature
	}
	if ps.DurationMs == 0 {
		ps.DurationMs = float64(h.Duration().Microseconds()) / 1000.0
	}
	if ps.Tokens == 0 {
		ps.Tokens = h.Tokens.Total()
	}
}

func cliSliceContentBytes(s ingest.PayloadSlice) int {
	return len(s.ThinkingSlice) + len(s.InputSlice) + len(s.OutputSlice) + len(s.ErrorSlice) + len(s.MetadataSlice)
}

func runSQL(args []string, stdout, stderr io.Writer) int {
	const usage = `Usage: seismo sql --file <path> --query "SELECT ..." [--limit 100] [--json]`
	fs := flag.NewFlagSet("seismo sql", flag.ContinueOnError)
	filePath := fs.String("file", "", "Path to JSONL trace file")
	query := fs.String("query", "", "Read-only SELECT query over span headers")
	limit := fs.Int("limit", 100, "Maximum number of rows to return")
	asJSON := fs.Bool("json", false, "Output QueryResult as JSON")

	if code, ok := parseFlags("sql", usage, fs, args, stdout, stderr); !ok {
		return code
	}
	if strings.TrimSpace(*filePath) == "" || strings.TrimSpace(*query) == "" {
		fmt.Fprintf(stderr, "seismo sql: --file and --query are required\n%s\n", usage)
		return 2
	}

	trace, err := profiler.LoadFile(*filePath)
	if err != nil {
		fmt.Fprintf(stderr, "seismo sql: %v\n", err)
		return 1
	}

	res, err := profiler.QuerySpans(trace, *query, *limit)
	if err != nil {
		fmt.Fprintf(stderr, "seismo sql: %v\n", err)
		return 2
	}

	if *asJSON {
		if err := writeJSON(stdout, res); err != nil {
			fmt.Fprintf(stderr, "seismo sql: %v\n", err)
			return 1
		}
		return 0
	}

	if len(res.Rows) == 0 {
		fmt.Fprintln(stdout, "No matching rows.")
		return 0
	}

	tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, strings.Join(res.Columns, "\t"))
	for _, row := range res.Rows {
		cells := make([]string, len(row))
		for i, v := range row {
			cells[i] = formatSQLCell(v)
		}
		fmt.Fprintln(tw, strings.Join(cells, "\t"))
	}
	_ = tw.Flush()
	if res.Truncated {
		fmt.Fprintf(stdout, "(truncated to %d rows)\n", res.RowCount)
	}
	return 0
}

func formatSQLCell(v any) string {
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

func runMCP(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo mcp [--file <path>] [--backend <name> --trace <id> --url <url>] [--idle-threshold 5m]"
	fs := flag.NewFlagSet("seismo mcp", flag.ContinueOnError)
	filePath := fs.String("file", "", "Default local JSONL trace file")
	backend := fs.String("backend", "", "Default external backend: langfuse|langfuse-ch|langsmith|mlflow|tempo|clickhouse")
	traceID := fs.String("trace", "", "Default trace ID (required with --backend)")
	baseURL := fs.String("url", "", "Backend base URL")
	project := fs.String("project", "", "Project name/ID (LangSmith, Langfuse CH)")
	experiment := fs.String("experiment", "", "Experiment ID (MLflow)")
	database := fs.String("database", "", "Database name (ClickHouse, Langfuse CH)")
	table := fs.String("table", "", "Table name (ClickHouse)")
	idleThreshold := fs.Duration("idle-threshold", profiler.DefaultConfig().IdleGapThreshold, "Idle gap threshold for episode folding")

	if code, ok := parseFlags("mcp", usage, fs, args, stdout, stderr); !ok {
		return code
	}

	var conn ingest.Connector
	if strings.TrimSpace(*backend) != "" {
		if strings.TrimSpace(*traceID) == "" {
			fmt.Fprintf(stderr, "seismo mcp: --trace is required with --backend\n%s\n", usage)
			return 2
		}
		var err error
		conn, err = buildConnector(*backend, *baseURL, *project, *experiment, *database, *table)
		if err != nil {
			fmt.Fprintf(stderr, "seismo mcp: %v\n", err)
			return 2
		}
	}

	cfg := mcp.ServerConfig{
		DefaultFile:    strings.TrimSpace(*filePath),
		DefaultBackend: strings.TrimSpace(*backend),
		DefaultTraceID: strings.TrimSpace(*traceID),
		DefaultURL:     strings.TrimSpace(*baseURL),
		Connector:      conn,
		IdleThreshold:  *idleThreshold,
		Stderr:         stderr,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := mcp.NewServer(cfg)
	defer srv.Close()
	if err := srv.Serve(ctx, stdin, stdout); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(stderr, "seismo mcp: %v\n", err)
		return 1
	}
	return 0
}

func runUI(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo ui [--file <path> | --backend <name> [--trace <id>]] [--url <url>] [--addr 127.0.0.1:8787] [--open] [--auth-token ...] [--behind-proxy] [--allowed-host ...] [--idle-threshold 5m] [--timeout 0] [--no-cache] [--refresh]"
	fs := flag.NewFlagSet("seismo ui", flag.ContinueOnError)
	filePath := fs.String("file", "", "Path to local JSONL trace file")
	backend := fs.String("backend", "", "External backend: langfuse|langfuse-ch|langsmith|mlflow|tempo|clickhouse")
	traceID := fs.String("trace", "", "Optional trace ID to load immediately with --backend")
	baseURL := fs.String("url", "", "Backend base URL")
	project := fs.String("project", "", "Project name/ID (LangSmith, Langfuse CH)")
	experiment := fs.String("experiment", "", "Experiment ID (MLflow)")
	database := fs.String("database", "", "Database name (ClickHouse, Langfuse CH)")
	table := fs.String("table", "", "Table name (ClickHouse)")
	addr := fs.String("addr", "127.0.0.1:8787", "Listen address (loopback by default)")
	openUI := fs.Bool("open", false, "Open the profiler UI in the default browser")
	authToken := fs.String("auth-token", "", "Bearer/session auth token")
	behindProxy := fs.Bool("behind-proxy", false, "Acknowledge reverse-proxy auth for non-loopback binds")
	allowedHost := fs.String("allowed-host", "", "Additional allowed Host header behind reverse proxy")
	idleThreshold := fs.Duration("idle-threshold", profiler.DefaultConfig().IdleGapThreshold, "Idle gap threshold for episode folding")
	timeout := fs.Duration("timeout", defaultFetchTimeout, "Optional overall timeout for initial trace header fetch (0 = per-page timeout only)")
	noCache := fs.Bool("no-cache", false, "Disable local disk header cache")
	refresh := fs.Bool("refresh", false, "Force fresh fetch and update local disk header cache")

	if code, ok := parseFlags("ui", usage, fs, args, stdout, stderr); !ok {
		return code
	}
	if *timeout < 0 {
		fmt.Fprintf(stderr, "seismo ui: --timeout must be non-negative\n%s\n", usage)
		return 2
	}

	hasFile := strings.TrimSpace(*filePath) != ""
	hasBackend := strings.TrimSpace(*backend) != ""
	if hasFile && hasBackend {
		fmt.Fprintf(stderr, "seismo ui: --file and --backend cannot be used together\n%s\n", usage)
		return 2
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	loopbackOnly := !*behindProxy && ingest.IsLoopbackAddr(*addr)
	var trace *profiler.Trace
	var conn ingest.Connector
	var connBaseURL, connHint string
	var err error
	if hasFile {
		trace, err = profiler.LoadFile(*filePath)
		if err != nil {
			fmt.Fprintf(stderr, "seismo ui: %v\n", err)
			return 1
		}
	} else if hasBackend {
		conn, err = buildConnector(*backend, *baseURL, *project, *experiment, *database, *table)
		if err != nil {
			fmt.Fprintf(stderr, "seismo ui: %v\n", err)
			return 2
		}
		connBaseURL, connHint = connectorMetaFromEnv(*backend, *baseURL)
		if loopbackOnly && !*noCache {
			if cached, cerr := ingest.NewCachedConnector(conn, ingest.DiskCacheConfig{
				BypassRead: *refresh,
				BaseURL:    connBaseURL,
				AccountKey: connHint,
			}); cerr == nil {
				conn = cached
			}
		}
		if tid := strings.TrimSpace(*traceID); tid != "" {
			fetchCtx := sigCtx
			if *timeout > 0 {
				var cancel context.CancelFunc
				fetchCtx, cancel = context.WithTimeout(sigCtx, *timeout)
				defer cancel()
			}
			headers, herr := conn.FetchHeaders(fetchCtx, tid)
			if herr != nil {
				fmt.Fprintf(stderr, "seismo ui: %v\n", herr)
				return 1
			}
			trace, err = profiler.NewTrace(tid, conn.Name(), headers)
			if err != nil {
				fmt.Fprintf(stderr, "seismo ui: %v\n", err)
				return 1
			}
		}
	} else if loopbackOnly {
		conn, connBaseURL, connHint = autoHydrateConnector()
		if conn != nil && !*noCache {
			if cached, cerr := ingest.NewCachedConnector(conn, ingest.DiskCacheConfig{
				BypassRead: *refresh,
				BaseURL:    connBaseURL,
				AccountKey: connHint,
			}); cerr == nil {
				conn = cached
			}
		}
	}

	srv, err := server.New(server.Config{
		Addr:             *addr,
		Trace:            trace,
		TraceFile:        strings.TrimSpace(*filePath),
		Connector:        conn,
		ConnectorBaseURL: connBaseURL,
		ConnectorHint:    connHint,
		TraceID:          strings.TrimSpace(*traceID),
		AuthToken:        *authToken,
		BehindProxy:      *behindProxy,
		AllowedHost:      *allowedHost,
		IdleThreshold:    *idleThreshold,
		OnReady: func(launchURL string) {
			fmt.Fprintf(stdout, "seismo ui listening at %s\n", launchURL)
			if *openUI {
				if err := openBrowser(launchURL); err != nil {
					fmt.Fprintf(stderr, "seismo ui: could not open browser: %v\n", err)
				}
			}
		},
	})
	if err != nil {
		fmt.Fprintf(stderr, "seismo ui: %v\n", err)
		return 2
	}

	if err := srv.Start(sigCtx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(stderr, "seismo ui: %v\n", err)
		return 1
	}
	return 0
}

func connectorMetaFromEnv(backend, baseURL string) (string, string) {
	switch strings.ToLower(strings.TrimSpace(backend)) {
	case "langfuse":
		return firstNonEmpty(baseURL, os.Getenv("LANGFUSE_BASE_URL"), "https://cloud.langfuse.com"), server.MaskKeyHint(os.Getenv("LANGFUSE_PUBLIC_KEY"))
	case "langsmith":
		return firstNonEmpty(baseURL, os.Getenv("LANGSMITH_ENDPOINT"), "https://api.smith.langchain.com"), server.MaskKeyHint(os.Getenv("LANGSMITH_API_KEY"))
	case "mlflow":
		return firstNonEmpty(baseURL, os.Getenv("MLFLOW_TRACKING_URI")), server.MaskKeyHint(os.Getenv("MLFLOW_TRACKING_TOKEN"))
	case "tempo":
		return firstNonEmpty(baseURL, os.Getenv("TEMPO_URL")), server.MaskKeyHint(os.Getenv("TEMPO_TOKEN"))
	case "clickhouse":
		hint := strings.TrimSpace(os.Getenv("CLICKHOUSE_USER"))
		if hint == "" {
			hint = server.MaskKeyHint(os.Getenv("CLICKHOUSE_PASSWORD"))
		}
		return firstNonEmpty(baseURL, os.Getenv("CLICKHOUSE_URL")), hint
	case "langfuse-ch":
		hint := strings.TrimSpace(os.Getenv("LANGFUSE_CH_USER"))
		if hint == "" {
			hint = server.MaskKeyHint(os.Getenv("LANGFUSE_CH_PASSWORD"))
		}
		return firstNonEmpty(baseURL, os.Getenv("LANGFUSE_CH_URL")), hint
	default:
		return strings.TrimSpace(baseURL), ""
	}
}

func autoHydrateConnector() (ingest.Connector, string, string) {
	switch {
	case strings.TrimSpace(os.Getenv("LANGFUSE_PUBLIC_KEY")) != "" && strings.TrimSpace(os.Getenv("LANGFUSE_SECRET_KEY")) != "":
		if conn, err := buildConnector("langfuse", "", "", "", "", ""); err == nil {
			base, hint := connectorMetaFromEnv("langfuse", "")
			return conn, base, hint
		}
	case strings.TrimSpace(os.Getenv("LANGSMITH_API_KEY")) != "":
		if conn, err := buildConnector("langsmith", "", "", "", "", ""); err == nil {
			base, hint := connectorMetaFromEnv("langsmith", "")
			return conn, base, hint
		}
	case strings.TrimSpace(os.Getenv("MLFLOW_TRACKING_URI")) != "":
		if conn, err := buildConnector("mlflow", "", "", "", "", ""); err == nil {
			base, hint := connectorMetaFromEnv("mlflow", "")
			return conn, base, hint
		}
	case strings.TrimSpace(os.Getenv("TEMPO_URL")) != "":
		if conn, err := buildConnector("tempo", "", "", "", "", ""); err == nil {
			base, hint := connectorMetaFromEnv("tempo", "")
			return conn, base, hint
		}
	case strings.TrimSpace(os.Getenv("CLICKHOUSE_URL")) != "":
		if conn, err := buildConnector("clickhouse", "", "", "", "", ""); err == nil {
			base, hint := connectorMetaFromEnv("clickhouse", "")
			return conn, base, hint
		}
	case strings.TrimSpace(os.Getenv("LANGFUSE_CH_URL")) != "" && strings.TrimSpace(os.Getenv("LANGFUSE_CH_PROJECT_ID")) != "":
		if conn, err := buildConnector("langfuse-ch", "", "", "", "", ""); err == nil {
			base, hint := connectorMetaFromEnv("langfuse-ch", "")
			return conn, base, hint
		}
	}
	saved, err := server.LoadSavedConnections("")
	if err != nil {
		return nil, "", ""
	}
	conn, base, hint, err := server.BuildConnectorFromSaved(saved, "")
	if err != nil {
		return nil, "", ""
	}
	return conn, base, hint
}

func buildConnector(backend, baseURL, project, experiment, database, table string) (ingest.Connector, error) {
	switch strings.ToLower(strings.TrimSpace(backend)) {
	case "langfuse":
		url := firstNonEmpty(baseURL, os.Getenv("LANGFUSE_BASE_URL"))
		return ingest.NewLangfuseConnector(ingest.LangfuseConfig{
			BaseURL:       url,
			PublicKey:     os.Getenv("LANGFUSE_PUBLIC_KEY"),
			SecretKey:     os.Getenv("LANGFUSE_SECRET_KEY"),
			CheckpointDir: ingest.DefaultCheckpointDir(),
		})
	case "langsmith":
		url := firstNonEmpty(baseURL, os.Getenv("LANGSMITH_ENDPOINT"))
		proj := firstNonEmpty(project, os.Getenv("LANGSMITH_PROJECT"))
		return ingest.NewLangSmithConnector(ingest.LangSmithConfig{
			BaseURL: url,
			APIKey:  os.Getenv("LANGSMITH_API_KEY"),
			Project: proj,
		})
	case "mlflow":
		url := firstNonEmpty(baseURL, os.Getenv("MLFLOW_TRACKING_URI"))
		exp := firstNonEmpty(experiment, os.Getenv("MLFLOW_EXPERIMENT_ID"))
		return ingest.NewMLflowConnector(ingest.MLflowConfig{
			BaseURL:      url,
			Token:        os.Getenv("MLFLOW_TRACKING_TOKEN"),
			ExperimentID: exp,
		})
	case "tempo":
		url := firstNonEmpty(baseURL, os.Getenv("TEMPO_URL"))
		return ingest.NewTempoConnector(ingest.TempoConfig{
			BaseURL: url,
			Token:   os.Getenv("TEMPO_TOKEN"),
		})
	case "clickhouse":
		url := firstNonEmpty(baseURL, os.Getenv("CLICKHOUSE_URL"))
		return ingest.NewClickHouseConnector(ingest.ClickHouseConfig{
			BaseURL:  url,
			Database: database,
			Table:    table,
			User:     os.Getenv("CLICKHOUSE_USER"),
			Password: os.Getenv("CLICKHOUSE_PASSWORD"),
		})
	case "langfuse-ch":
		url := firstNonEmpty(baseURL, os.Getenv("LANGFUSE_CH_URL"))
		proj := firstNonEmpty(project, os.Getenv("LANGFUSE_CH_PROJECT_ID"))
		db := firstNonEmpty(database, os.Getenv("LANGFUSE_CH_DATABASE"))
		return ingest.NewLangfuseCHConnector(ingest.LangfuseCHConfig{
			BaseURL:   url,
			Database:  db,
			ProjectID: proj,
			User:      os.Getenv("LANGFUSE_CH_USER"),
			Password:  os.Getenv("LANGFUSE_CH_PASSWORD"),
		})
	default:
		return nil, fmt.Errorf("unsupported backend %q (expected langfuse|langfuse-ch|langsmith|mlflow|tempo|clickhouse)", backend)
	}
}

func writeHeadersJSONL(path string, headers []model.SpanHeader) error {
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create output file %q: %w", path, err)
	}
	defer f.Close()

	enc := json.NewEncoder(f)
	for _, h := range headers {
		if err := enc.Encode(h); err != nil {
			return fmt.Errorf("write header %q: %w", h.SpanID, err)
		}
	}
	return nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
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

Profiler & Analytical Commands (10 ADR-0004 verbs, support --json):
  triage     Zoom 0 Run MRI digest with idle-gap folding & anomaly bookmarks
  profile    Multi-scale episode, breakdown, critical-path & state-graph report
  hotspots   Top offending spans/groups by tokens, cost, duration, p95, cache_misses, or errors
  errors     Deduplicated error groups with causal root-cause attribution
  episodes   Active execution episodes and folded idle gaps
  graph      Compressed Zoom 1 state-transition graph
  diff       Structural and economic regression diff between two traces
  span       Zoom 2 structural inspection for a single span
  slice      Zoom 3 bounded, redacted payload slice/window for span(s)
  sql        Read-only analytical SELECT queries over span header metadata

Ingestion, Agent Protocol & UI Commands:
  ingest     Read-only external pull connectors (pull) & loopback OTLP receiver (otlp)
  mcp        Zero-port stdio MCP server exposing all 10 progressive-zoom tools
  ui         Loopback-only embedded Canvas trace profiler UI

Utility Commands:
  cache      Inspect or clear the local 0600 trace header disk cache (ls|clear)
  analytics  Manage, inspect, export, or clear local-only CLI/MCP tool analytics
  report     Inspect, export, or clear sanitized crash & diagnostic reports
  version    Print version and build metadata (supports --json)
  help       Show this help message
`)
}

func runCache(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: seismo cache <ls|clear> [--json]"
	if len(args) == 0 {
		fmt.Fprintf(stderr, "seismo cache: subcommand required (ls or clear)\n%s\n", usage)
		return 2
	}
	switch args[0] {
	case "-h", "--help", "help":
		fmt.Fprintln(stdout, usage)
		fmt.Fprintln(stdout, "  ls     List cached trace header entries")
		fmt.Fprintln(stdout, "  clear  Remove all cached trace header entries")
		return 0
	case "ls":
		fs := flag.NewFlagSet("seismo cache ls", flag.ContinueOnError)
		asJSON := fs.Bool("json", false, "Output cache entries as JSON")
		if code, ok := parseFlags("cache ls", "Usage: seismo cache ls [--json]", fs, args[1:], stdout, stderr); !ok {
			return code
		}
		entries, err := ingest.ListCacheEntries("")
		if err != nil {
			fmt.Fprintf(stderr, "seismo cache ls: %v\n", err)
			return 1
		}
		if entries == nil {
			entries = []ingest.CacheEntryInfo{}
		}
		if *asJSON {
			if err := writeJSON(stdout, entries); err != nil {
				fmt.Fprintf(stderr, "seismo cache ls: %v\n", err)
				return 1
			}
			return 0
		}
		if len(entries) == 0 {
			fmt.Fprintln(stdout, "Cache is empty.")
			return 0
		}
		tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "KEY\tBACKEND\tTRACE_ID\tSPANS\tSIZE_B\tFETCHED_AT")
		for _, e := range entries {
			key := e.Key
			if len(key) > 12 {
				key = key[:12]
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%s\n",
				key, e.Backend, e.TraceID, e.SpanCount, e.SizeBytes, e.FetchedAt.UTC().Format(time.RFC3339))
		}
		_ = tw.Flush()
		return 0
	case "clear":
		fs := flag.NewFlagSet("seismo cache clear", flag.ContinueOnError)
		asJSON := fs.Bool("json", false, "Output result as JSON")
		if code, ok := parseFlags("cache clear", "Usage: seismo cache clear [--json]", fs, args[1:], stdout, stderr); !ok {
			return code
		}
		removed, err := ingest.ClearCache("")
		if err != nil {
			fmt.Fprintf(stderr, "seismo cache clear: %v\n", err)
			return 1
		}
		if *asJSON {
			if err := writeJSON(stdout, map[string]int{"removed": removed}); err != nil {
				fmt.Fprintf(stderr, "seismo cache clear: %v\n", err)
				return 1
			}
			return 0
		}
		fmt.Fprintf(stdout, "Cleared %d cached trace(s)\n", removed)
		return 0
	default:
		fmt.Fprintf(stderr, "seismo cache: unknown subcommand %q\n%s\n", args[0], usage)
		return 2
	}
}

func parseTimeWindow(fromRaw, toRaw string) (time.Time, time.Time, error) {
	var fromTime, toTime time.Time
	if s := strings.TrimSpace(fromRaw); s != "" {
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("invalid --from timestamp %q (expected RFC3339)", s)
		}
		fromTime = t
	}
	if s := strings.TrimSpace(toRaw); s != "" {
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("invalid --to timestamp %q (expected RFC3339)", s)
		}
		toTime = t
	}
	if !fromTime.IsZero() && !toTime.IsZero() && toTime.Before(fromTime) {
		return time.Time{}, time.Time{}, errors.New("--to must not be earlier than --from")
	}
	return fromTime, toTime, nil
}

func filterHeadersWindow(headers []model.SpanHeader, from, to time.Time) []model.SpanHeader {
	out := make([]model.SpanHeader, 0, len(headers))
	for _, h := range headers {
		if !from.IsZero() && h.StartTime.Before(from) {
			continue
		}
		if !to.IsZero() && h.StartTime.After(to) {
			continue
		}
		out = append(out, h)
	}
	return out
}
