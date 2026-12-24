package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/profiler"
)

const (
	defaultSliceMaxBytes = 4096
	defaultSliceMaxLines = 80
)

// ToolDefinitions returns all 10 ADR-0004 MCP tools within the <1,000-token schema budget.
func ToolDefinitions() []Tool {
	return []Tool{
		{
			Name:        "triage",
			Description: "Compact trace summary (<=300 tok): active/wall time, idle gaps, top anomalies.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"file":{"type":"string"},"backend":{"type":"string"},"trace":{"type":"string"},"url":{"type":"string"},"idle_threshold":{"type":"string"},"format":{"type":"string"},"fast":{"type":"boolean"}}}`),
		},
		{
			Name:        "profile",
			Description: "Detailed breakdowns by model, kind, node, critical path, and state graph.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"file":{"type":"string"},"backend":{"type":"string"},"trace":{"type":"string"},"url":{"type":"string"},"idle_threshold":{"type":"string"}}}`),
		},
		{
			Name:        "hotspots",
			Description: "Top spans or nodes by tokens, cost, duration, p95, cache_misses, or errors.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"file":{"type":"string"},"backend":{"type":"string"},"trace":{"type":"string"},"url":{"type":"string"},"by":{"type":"string"},"limit":{"type":"integer"}}}`),
		},
		{
			Name:        "errors",
			Description: "Deduplicated error groups with counts and earliest root cause.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"file":{"type":"string"},"backend":{"type":"string"},"trace":{"type":"string"},"url":{"type":"string"}}}`),
		},
		{
			Name:        "episodes",
			Description: "Active execution bursts segmented across idle gaps.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"file":{"type":"string"},"backend":{"type":"string"},"trace":{"type":"string"},"url":{"type":"string"},"idle_threshold":{"type":"string"}}}`),
		},
		{
			Name:        "graph",
			Description: "Compressed state-transition graph showing loops, token share, and errors.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"file":{"type":"string"},"backend":{"type":"string"},"trace":{"type":"string"},"url":{"type":"string"}}}`),
		},
		{
			Name:        "diff",
			Description: "Compare base vs head traces for token, cost, latency, and error regressions.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"base":{"type":"string"},"head":{"type":"string"},"backend":{"type":"string"},"base_trace":{"type":"string"},"head_trace":{"type":"string"},"url":{"type":"string"},"idle_threshold":{"type":"string"}}}`),
		},
		{
			Name:        "span",
			Description: "Metadata, self-time, and parent/child links for one span (no payload).",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"span_id":{"type":"string"},"file":{"type":"string"},"backend":{"type":"string"},"trace":{"type":"string"},"url":{"type":"string"},"idle_threshold":{"type":"string"}},"required":["span_id"]}`),
		},
		{
			Name:        "slice",
			Description: "Readable, redacted payload slice/window for span(s).",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"span_id":{"type":"string"},"to_span":{"type":"string"},"before":{"type":"integer"},"after":{"type":"integer"},"max_spans":{"type":"integer"},"depth":{"type":"integer"},"format":{"type":"string"},"file":{"type":"string"},"backend":{"type":"string"},"trace":{"type":"string"},"url":{"type":"string"},"max_bytes":{"type":"integer"},"max_lines":{"type":"integer"},"offset":{"type":"integer"},"no_redact":{"type":"boolean"}}}`),
		},
		{
			Name:        "sql",
			Description: "Run read-only SELECT SQL over the spans metadata table.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"},"file":{"type":"string"},"backend":{"type":"string"},"trace":{"type":"string"},"url":{"type":"string"},"limit":{"type":"integer"}},"required":["query"]}`),
		},
	}
}

type sourceArgs struct {
	File    string `json:"file"`
	Backend string `json:"backend"`
	Trace   string `json:"trace"`
	URL     string `json:"url"`
}

type triageArgs struct {
	sourceArgs
	IdleThreshold string `json:"idle_threshold"`
	Format        string `json:"format"`
	Fast          bool   `json:"fast"`
}

type profileArgs struct {
	sourceArgs
	IdleThreshold string `json:"idle_threshold"`
}

type hotspotsArgs struct {
	sourceArgs
	By    string `json:"by"`
	Limit int    `json:"limit"`
}

type diffArgs struct {
	Base          string `json:"base"`
	Head          string `json:"head"`
	File          string `json:"file"`
	Backend       string `json:"backend"`
	BaseTrace     string `json:"base_trace"`
	HeadTrace     string `json:"head_trace"`
	URL           string `json:"url"`
	IdleThreshold string `json:"idle_threshold"`
}

type spanArgs struct {
	sourceArgs
	SpanID        string `json:"span_id"`
	IdleThreshold string `json:"idle_threshold"`
}

type sliceArgs struct {
	sourceArgs
	SpanID        string `json:"span_id"`
	ToSpan        string `json:"to_span"`
	Before        int    `json:"before"`
	After         int    `json:"after"`
	MaxSpans      int    `json:"max_spans"`
	MaxTotalBytes int    `json:"max_total_bytes"`
	MaxBytes      int    `json:"max_bytes"`
	MaxLines      int    `json:"max_lines"`
	Offset        int    `json:"offset"`
	Depth         *int   `json:"depth"`
	Format        string `json:"format"`
	NoRedact      bool   `json:"no_redact"`
}

type sqlArgs struct {
	sourceArgs
	Query string `json:"query"`
	Limit int    `json:"limit"`
}

// Dispatcher executes MCP tool calls with in-memory Header-First trace caching.
type Dispatcher struct {
	cfg          ServerConfig
	mu           sync.RWMutex
	cache        map[string]*profiler.Trace
	payloadCache *ingest.PayloadCache
	fileIndex    *ingest.PayloadFileIndex
}

// NewDispatcher creates a Dispatcher backed by cfg and an empty trace cache.
func NewDispatcher(cfg ServerConfig) *Dispatcher {
	return &Dispatcher{
		cfg:          cfg,
		cache:        make(map[string]*profiler.Trace),
		payloadCache: ingest.NewPayloadCache(0, 0),
		fileIndex:    ingest.NewPayloadFileIndex(),
	}
}

// Close drains background payload prefetch goroutines and clears RAM payload cache.
func (d *Dispatcher) Close() {
	if d == nil {
		return
	}
	if d.payloadCache != nil {
		d.payloadCache.Close()
	}
}

// Call dispatches one MCP tools/call invocation by name and returns a CallToolResult.
func (d *Dispatcher) Call(ctx context.Context, name string, rawArgs json.RawMessage) CallToolResult {
	switch name {
	case "triage":
		return d.callTriage(ctx, rawArgs)
	case "profile":
		return d.callProfile(ctx, rawArgs)
	case "hotspots":
		return d.callHotspots(ctx, rawArgs)
	case "errors":
		return d.callErrors(ctx, rawArgs)
	case "episodes":
		return d.callEpisodes(ctx, rawArgs)
	case "graph":
		return d.callGraph(ctx, rawArgs)
	case "diff":
		return d.callDiff(ctx, rawArgs)
	case "span":
		return d.callSpan(ctx, rawArgs)
	case "slice":
		return d.callSlice(ctx, rawArgs)
	case "sql":
		return d.callSQL(ctx, rawArgs)
	default:
		return errorResult(fmt.Sprintf("unknown tool %q", name))
	}
}

func (d *Dispatcher) callTriage(ctx context.Context, raw json.RawMessage) CallToolResult {
	var args triageArgs
	if err := decodeArgs(raw, &args); err != nil {
		return errorResult(err.Error())
	}
	pcfg, err := d.profilerConfig(args.IdleThreshold)
	if err != nil {
		return errorResult(err.Error())
	}
	if d.usesConnector(args.sourceArgs) {
		conn, traceID, _, err := d.resolveConnector(args.sourceArgs)
		if err != nil {
			return errorResult(err.Error())
		}
		if rt, ok := conn.(ingest.RemoteTriager); ok {
			autoNote := ""
			useFast := args.Fast
			if !useFast {
				if estConn, ok := conn.(ingest.TraceEstimator); ok {
					if est, eerr := estConn.EstimateFetch(ctx, traceID); eerr == nil && est.APIMode == "v1" && (est.TotalPages > 50 || est.Estimated > time.Minute) {
						useFast = true
						autoNote = fmt.Sprintf("note: auto-fast mode (full v1 pull ~%s for %d spans); call slice(span_id=...) on bookmarked spans.", est.Estimated.Round(time.Second), est.TotalSpans)
					}
				}
			}
			if useFast {
				summary, err := rt.TriageRemote(ctx, traceID, ingest.RemoteTriageOptions{
					IdleGapThreshold: pcfg.IdleGapThreshold,
				})
				if err != nil {
					return errorResult(err.Error())
				}
				if strings.EqualFold(strings.TrimSpace(args.Format), "json") {
					return jsonResult(summary)
				}
				out := profiler.FormatTriageCompact(summary)
				if summary.Approximate && !strings.Contains(out, "[approximate]") {
					out = strings.TrimRight(out, "\n") + "\n[approximate]"
				}
				if autoNote != "" {
					out = strings.TrimRight(out, "\n") + "\n" + autoNote
				}
				return textResult(out)
			}
		}
	}
	tr, err := d.loadTrace(ctx, args.sourceArgs)
	if err != nil {
		return errorResult(err.Error())
	}
	summary := profiler.Triage(tr, pcfg)
	if strings.EqualFold(strings.TrimSpace(args.Format), "json") {
		return jsonResult(summary)
	}
	return textResult(profiler.FormatTriageCompact(summary))
}

func (d *Dispatcher) usesConnector(src sourceArgs) bool {
	if strings.TrimSpace(src.File) != "" {
		return false
	}
	if strings.TrimSpace(src.Backend) != "" || strings.TrimSpace(src.Trace) != "" {
		return true
	}
	if strings.TrimSpace(d.cfg.DefaultFile) != "" {
		return false
	}
	return d.cfg.Connector != nil || strings.TrimSpace(d.cfg.DefaultBackend) != ""
}

func (d *Dispatcher) callProfile(ctx context.Context, raw json.RawMessage) CallToolResult {
	var args profileArgs
	if err := decodeArgs(raw, &args); err != nil {
		return errorResult(err.Error())
	}
	pcfg, err := d.profilerConfig(args.IdleThreshold)
	if err != nil {
		return errorResult(err.Error())
	}
	tr, err := d.loadTrace(ctx, args.sourceArgs)
	if err != nil {
		return errorResult(err.Error())
	}
	return jsonResult(profiler.Profile(tr, pcfg))
}

func (d *Dispatcher) callHotspots(ctx context.Context, raw json.RawMessage) CallToolResult {
	var args hotspotsArgs
	if err := decodeArgs(raw, &args); err != nil {
		return errorResult(err.Error())
	}
	tr, err := d.loadTrace(ctx, args.sourceArgs)
	if err != nil {
		return errorResult(err.Error())
	}
	hs, err := profiler.Hotspots(tr, args.By, args.Limit)
	if err != nil {
		return errorResult(err.Error())
	}
	if hs == nil {
		hs = []profiler.Hotspot{}
	}
	return jsonResult(hs)
}

func (d *Dispatcher) callErrors(ctx context.Context, raw json.RawMessage) CallToolResult {
	var args sourceArgs
	if err := decodeArgs(raw, &args); err != nil {
		return errorResult(err.Error())
	}
	tr, err := d.loadTrace(ctx, args)
	if err != nil {
		return errorResult(err.Error())
	}
	errs := profiler.Errors(tr)
	if errs == nil {
		errs = []profiler.ErrorGroup{}
	}
	return jsonResult(errs)
}

func (d *Dispatcher) callEpisodes(ctx context.Context, raw json.RawMessage) CallToolResult {
	var args profileArgs
	if err := decodeArgs(raw, &args); err != nil {
		return errorResult(err.Error())
	}
	pcfg, err := d.profilerConfig(args.IdleThreshold)
	if err != nil {
		return errorResult(err.Error())
	}
	tr, err := d.loadTrace(ctx, args.sourceArgs)
	if err != nil {
		return errorResult(err.Error())
	}
	gaps, _, _ := profiler.DetectIdleGaps(tr.Spans, pcfg.IdleGapThreshold)
	eps := profiler.SegmentEpisodes(tr.Spans, gaps, pcfg)
	if eps == nil {
		eps = []model.Episode{}
	}
	return jsonResult(eps)
}

func (d *Dispatcher) callGraph(ctx context.Context, raw json.RawMessage) CallToolResult {
	var args sourceArgs
	if err := decodeArgs(raw, &args); err != nil {
		return errorResult(err.Error())
	}
	tr, err := d.loadTrace(ctx, args)
	if err != nil {
		return errorResult(err.Error())
	}
	edges := profiler.BuildStateGraph(tr.Spans)
	if edges == nil {
		edges = []model.StateEdge{}
	}
	return jsonResult(edges)
}

func (d *Dispatcher) callDiff(ctx context.Context, raw json.RawMessage) CallToolResult {
	var args diffArgs
	if err := decodeArgs(raw, &args); err != nil {
		return errorResult(err.Error())
	}
	pcfg, err := d.profilerConfig(args.IdleThreshold)
	if err != nil {
		return errorResult(err.Error())
	}
	baseSrc := sourceArgs{
		File:    firstNonEmpty(args.Base, args.File),
		Backend: args.Backend,
		Trace:   args.BaseTrace,
		URL:     args.URL,
	}
	if baseSrc.File == "" && baseSrc.Trace == "" {
		baseSrc.File = d.cfg.DefaultFile
		baseSrc.Trace = d.cfg.DefaultTraceID
	}
	headSrc := sourceArgs{
		File:    args.Head,
		Backend: args.Backend,
		Trace:   args.HeadTrace,
		URL:     args.URL,
	}
	if strings.TrimSpace(headSrc.File) == "" && strings.TrimSpace(headSrc.Trace) == "" {
		return errorResult("head or head_trace is required for diff")
	}
	baseTrace, err := d.loadTrace(ctx, baseSrc)
	if err != nil {
		return errorResult("load base trace: " + err.Error())
	}
	headTrace, err := d.loadTrace(ctx, headSrc)
	if err != nil {
		return errorResult("load head trace: " + err.Error())
	}
	return jsonResult(profiler.Diff(baseTrace, headTrace, pcfg))
}

func (d *Dispatcher) callSpan(ctx context.Context, raw json.RawMessage) CallToolResult {
	var args spanArgs
	if err := decodeArgs(raw, &args); err != nil {
		return errorResult(err.Error())
	}
	if strings.TrimSpace(args.SpanID) == "" {
		return errorResult("span_id is required")
	}
	pcfg, err := d.profilerConfig(args.IdleThreshold)
	if err != nil {
		return errorResult(err.Error())
	}
	tr, err := d.loadTrace(ctx, args.sourceArgs)
	if err != nil {
		return errorResult(err.Error())
	}
	gaps, _, _ := profiler.DetectIdleGaps(tr.Spans, pcfg.IdleGapThreshold)
	eps := profiler.SegmentEpisodes(tr.Spans, gaps, pcfg)
	detail, err := profiler.InspectSpan(tr, args.SpanID, eps)
	if err != nil {
		return errorResult(err.Error())
	}
	return jsonResult(detail)
}

func (d *Dispatcher) callSlice(ctx context.Context, raw json.RawMessage) CallToolResult {
	var args sliceArgs
	if err := decodeArgs(raw, &args); err != nil {
		return errorResult(err.Error())
	}
	spanID := strings.TrimSpace(args.SpanID)
	if spanID == "" {
		return errorResult("span_id is required")
	}

	depth := profiler.DefaultDescentDepth
	if args.Depth != nil {
		depth = max(0, *args.Depth)
	}
	maxBytes := args.MaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultSliceMaxBytes
	}
	maxLines := args.MaxLines
	if maxLines <= 0 {
		maxLines = defaultSliceMaxLines
	}
	maxSpans := args.MaxSpans
	if maxSpans <= 0 {
		maxSpans = profiler.DefaultWindowMaxSpans
	} else if maxSpans > profiler.HardWindowMaxSpans {
		maxSpans = profiler.HardWindowMaxSpans
	}
	maxTotalBytes := args.MaxTotalBytes
	if maxTotalBytes <= 0 {
		maxTotalBytes = ingest.SliceDefaultMaxTotalBytes
	} else if maxTotalBytes > ingest.SliceHardMaxTotalBytes {
		maxTotalBytes = ingest.SliceHardMaxTotalBytes
	}

	opts := ingest.SliceOptions{
		MaxBytes:      maxBytes,
		MaxLines:      maxLines,
		OffsetBytes:   args.Offset,
		MaxTotalBytes: maxTotalBytes,
		NoRedact:      args.NoRedact,
	}
	wantJSON := strings.EqualFold(strings.TrimSpace(args.Format), "json")
	toSpan := strings.TrimSpace(args.ToSpan)

	if toSpan != "" || args.Before > 0 || args.After > 0 {
		return d.callSliceWindow(ctx, args, spanID, toSpan, depth, maxSpans, opts, wantJSON)
	}
	return d.callSliceSingle(ctx, args, spanID, depth, maxSpans, opts, wantJSON)
}

func (d *Dispatcher) resolveSliceSources(src sourceArgs) (filePath string, useRemote bool) {
	filePath = strings.TrimSpace(src.File)
	hasBackend := strings.TrimSpace(src.Backend) != ""
	hasTrace := strings.TrimSpace(src.Trace) != ""
	if filePath == "" && !hasBackend && !hasTrace {
		if def := strings.TrimSpace(d.cfg.DefaultFile); def != "" {
			filePath = def
		}
	}
	useRemote = hasBackend || (filePath == "" && (hasTrace || d.cfg.Connector != nil || strings.TrimSpace(d.cfg.DefaultBackend) != ""))
	return filePath, useRemote
}

func (d *Dispatcher) callSliceSingle(ctx context.Context, args sliceArgs, spanID string, depth, maxSpans int, opts ingest.SliceOptions, wantJSON bool) CallToolResult {
	totalStart := time.Now()
	filePath, useRemote := d.resolveSliceSources(args.sourceArgs)

	var tr *profiler.Trace
	var header *model.SpanHeader
	var conn ingest.Connector
	var traceID string
	var rawPayload ingest.RawPayload
	var cacheHits, cacheMisses, spansFetched int

	fetchStart := time.Now()
	if useRemote {
		connSrc := args.sourceArgs
		if filePath != "" {
			var err error
			tr, err = d.loadFileCached(filePath)
			if err != nil {
				return errorResult(err.Error())
			}
			if h, ok := findSpanHeader(tr, spanID); ok {
				header = &h
				connSrc.Trace = firstNonEmpty(connSrc.Trace, h.Payload.TraceID, h.TraceID, tr.TraceID)
			} else {
				connSrc.Trace = firstNonEmpty(connSrc.Trace, tr.TraceID)
			}
		}
		var err error
		conn, traceID, _, err = d.resolveConnector(connSrc)
		if err != nil {
			return errorResult(err.Error())
		}
		ref := model.PayloadRef{Backend: conn.Name(), TraceID: traceID, SpanID: spanID}
		if header != nil {
			ref = payloadRefForSpan(conn, traceID, *header)
		}
		payloads, fetchErrs, hits, misses := ingest.FetchPayloadWindow(ctx, conn, d.payloadCache, []model.PayloadRef{ref}, 1)
		cacheHits += hits
		cacheMisses += misses
		if ferr := fetchErrs[spanID]; ferr != nil {
			return errorResult(ferr.Error())
		}
		var ok bool
		rawPayload, ok = payloads[spanID]
		if !ok {
			return errorResult(fmt.Sprintf("span %q payload not found", spanID))
		}
		spansFetched = len(payloads)
	} else {
		if filePath == "" {
			return errorResult("no trace source configured: provide file or backend+trace")
		}
		found, err := d.fileIndex.LoadPayloads(filePath, []string{spanID})
		if err != nil {
			return errorResult(err.Error())
		}
		var ok bool
		rawPayload, ok = found[spanID]
		if !ok {
			return errorResult(fmt.Sprintf("span %q not found in %q", spanID, filePath))
		}
		spansFetched = 1
	}
	fetchMs := time.Since(fetchStart).Milliseconds()

	sliced := ingest.SlicePayload(rawPayload, opts)
	if header != nil {
		applyHeaderMeta(&sliced, *header)
	}

	if !sliced.HasContent() && depth > 0 {
		if tr == nil {
			var err error
			tr, err = d.loadTrace(ctx, args.sourceArgs)
			if err != nil {
				tr = nil
			}
		}
		if tr != nil {
			if header == nil {
				if h, ok := findSpanHeader(tr, spanID); ok {
					applyHeaderMeta(&sliced, h)
				}
			}
			cands := profiler.SelectDescendants(tr, spanID, depth, maxSpans, nil)
			if len(cands) > 0 {
				descFetchStart := time.Now()
				descPayloads, hits, misses := d.fetchCandidatePayloads(ctx, filePath, useRemote, conn, traceID, cands)
				fetchMs += time.Since(descFetchStart).Milliseconds()
				cacheHits += hits
				cacheMisses += misses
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
					applyHeaderMeta(&desc, cand.Span)
					desc.Depth = cand.Depth
					remBytes -= sliceContentBytes(desc)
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
	sliced.Timing.CacheHits = cacheHits
	sliced.Timing.CacheMisses = cacheMisses
	sliced.Timing.SpansFetched = spansFetched
	if sliced.Timing.TokensEst == 0 {
		sliced.Timing.TokensEst = profiler.EstimateTokens(ingest.FormatSliceCompact(sliced))
	}

	if wantJSON {
		return jsonResult(sliced)
	}
	return textResult(ingest.FormatSliceCompact(sliced))
}

func (d *Dispatcher) callSliceWindow(ctx context.Context, args sliceArgs, spanID, toSpan string, depth, maxSpans int, opts ingest.SliceOptions, wantJSON bool) CallToolResult {
	totalStart := time.Now()
	filePath, useRemote := d.resolveSliceSources(args.sourceArgs)

	var tr *profiler.Trace
	var err error
	if filePath != "" {
		tr, err = d.loadFileCached(filePath)
	} else {
		tr, err = d.loadTrace(ctx, args.sourceArgs)
	}
	if err != nil {
		return errorResult(err.Error())
	}

	winSelStart := time.Now()
	spanWin, err := profiler.SelectSpanWindow(tr, profiler.WindowOptions{
		SpanID:   spanID,
		ToSpanID: toSpan,
		Before:   args.Before,
		After:    args.After,
		MaxSpans: maxSpans,
	})
	winSelectUs := time.Since(winSelStart).Microseconds()
	if err != nil {
		return errorResult(err.Error())
	}

	var conn ingest.Connector
	var traceID string
	var payloads map[string]ingest.RawPayload
	var fetchErrs map[string]error
	var cacheHits, cacheMisses, spansFetched int

	fetchStart := time.Now()
	if useRemote {
		connSrc := args.sourceArgs
		connSrc.Trace = firstNonEmpty(connSrc.Trace, tr.TraceID)
		conn, traceID, _, err = d.resolveConnector(connSrc)
		if err != nil {
			return errorResult(err.Error())
		}
		refs := make([]model.PayloadRef, 0, len(spanWin.Spans))
		for _, h := range spanWin.Spans {
			refs = append(refs, payloadRefForSpan(conn, traceID, h))
		}
		payloads, fetchErrs, cacheHits, cacheMisses = ingest.FetchPayloadWindow(ctx, conn, d.payloadCache, refs, 0)
		spansFetched = len(payloads)
	} else {
		ids := make([]string, 0, len(spanWin.Spans))
		for _, h := range spanWin.Spans {
			ids = append(ids, h.SpanID)
		}
		payloads, err = d.fileIndex.LoadPayloads(filePath, ids)
		if err != nil {
			return errorResult(err.Error())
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
			usedBytes += sliceContentBytes(sp)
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
				descFetchStart := time.Now()
				descPayloads, hits, misses := d.fetchCandidatePayloads(ctx, filePath, useRemote, conn, traceID, allCands)
				fetchMs += time.Since(descFetchStart).Milliseconds()
				cacheHits += hits
				cacheMisses += misses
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
						applyHeaderMeta(&desc, cand.Span)
						desc.Depth = cand.Depth
						remBytes -= sliceContentBytes(desc)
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

	if useRemote && conn != nil {
		if lookahead := profiler.SelectLookaheadSpans(tr, spanWin, 5); len(lookahead) > 0 {
			refs := make([]model.PayloadRef, 0, len(lookahead))
			for _, h := range lookahead {
				refs = append(refs, payloadRefForSpan(conn, traceID, h))
			}
			ingest.PrefetchAsync(conn, d.payloadCache, refs)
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
	win.Timing.CacheHits = cacheHits
	win.Timing.CacheMisses = cacheMisses
	win.Timing.SpansFetched = spansFetched
	if win.Timing.TokensEst == 0 {
		win.Timing.TokensEst = profiler.EstimateTokens(ingest.FormatWindowCompact(win))
	}

	if wantJSON {
		return jsonResult(win)
	}
	return textResult(ingest.FormatWindowCompact(win))
}

func (d *Dispatcher) fetchCandidatePayloads(ctx context.Context, filePath string, useRemote bool, conn ingest.Connector, traceID string, cands []profiler.DescendantCandidate) (map[string]ingest.RawPayload, int, int) {
	if len(cands) == 0 {
		return nil, 0, 0
	}
	if useRemote && conn != nil {
		refs := make([]model.PayloadRef, 0, len(cands))
		for _, c := range cands {
			refs = append(refs, payloadRefForSpan(conn, traceID, c.Span))
		}
		payloads, _, hits, misses := ingest.FetchPayloadWindow(ctx, conn, d.payloadCache, refs, 0)
		return payloads, hits, misses
	}
	if filePath != "" {
		ids := make([]string, 0, len(cands))
		for _, c := range cands {
			ids = append(ids, c.Span.SpanID)
		}
		payloads, err := d.fileIndex.LoadPayloads(filePath, ids)
		if err != nil {
			return nil, 0, 0
		}
		return payloads, 0, 0
	}
	return nil, 0, 0
}

func findSpanHeader(tr *profiler.Trace, spanID string) (model.SpanHeader, bool) {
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

func payloadRefForSpan(conn ingest.Connector, fallbackTraceID string, h model.SpanHeader) model.PayloadRef {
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

func applyHeaderMeta(ps *ingest.PayloadSlice, h model.SpanHeader) {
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

func sliceContentBytes(s ingest.PayloadSlice) int {
	return len(s.ThinkingSlice) + len(s.InputSlice) + len(s.OutputSlice) + len(s.ErrorSlice) + len(s.MetadataSlice)
}

func (d *Dispatcher) callSQL(ctx context.Context, raw json.RawMessage) CallToolResult {
	var args sqlArgs
	if err := decodeArgs(raw, &args); err != nil {
		return errorResult(err.Error())
	}
	if strings.TrimSpace(args.Query) == "" {
		return errorResult("query is required")
	}
	tr, err := d.loadTrace(ctx, args.sourceArgs)
	if err != nil {
		return errorResult(err.Error())
	}
	res, err := profiler.QuerySpans(tr, args.Query, args.Limit)
	if err != nil {
		return errorResult(err.Error())
	}
	return jsonResult(res)
}

func (d *Dispatcher) profilerConfig(rawThreshold string) (profiler.Config, error) {
	cfg := profiler.DefaultConfig()
	if d.cfg.IdleThreshold > 0 {
		cfg.IdleGapThreshold = d.cfg.IdleThreshold
	}
	if s := strings.TrimSpace(rawThreshold); s != "" {
		dur, err := time.ParseDuration(s)
		if err != nil || dur <= 0 {
			return profiler.Config{}, fmt.Errorf("invalid idle_threshold %q", rawThreshold)
		}
		cfg.IdleGapThreshold = dur
	}
	return cfg, nil
}

func (d *Dispatcher) loadTrace(ctx context.Context, src sourceArgs) (*profiler.Trace, error) {
	if file := strings.TrimSpace(src.File); file != "" {
		return d.loadFileCached(file)
	}
	if strings.TrimSpace(src.Backend) != "" || strings.TrimSpace(src.Trace) != "" {
		return d.loadConnectorCached(ctx, src)
	}
	if file := strings.TrimSpace(d.cfg.DefaultFile); file != "" {
		return d.loadFileCached(file)
	}
	if d.cfg.Connector != nil || strings.TrimSpace(d.cfg.DefaultBackend) != "" {
		return d.loadConnectorCached(ctx, src)
	}
	return nil, errors.New("no trace source configured: provide file or backend+trace")
}

func (d *Dispatcher) loadFileCached(path string) (*profiler.Trace, error) {
	key := "file:" + path
	if tr := d.cacheGet(key); tr != nil {
		return tr, nil
	}
	tr, err := profiler.LoadFile(path)
	if err != nil {
		return nil, err
	}
	d.cacheSet(key, tr)
	return tr, nil
}

func (d *Dispatcher) loadConnectorCached(ctx context.Context, src sourceArgs) (*profiler.Trace, error) {
	conn, traceID, cacheKey, err := d.resolveConnector(src)
	if err != nil {
		return nil, err
	}
	if tr := d.cacheGet(cacheKey); tr != nil {
		return tr, nil
	}
	headers, err := conn.FetchHeaders(ctx, traceID)
	if err != nil {
		return nil, err
	}
	tr, err := profiler.NewTrace(traceID, conn.Name(), headers)
	if err != nil {
		return nil, err
	}
	d.cacheSet(cacheKey, tr)
	return tr, nil
}

func (d *Dispatcher) resolveConnector(src sourceArgs) (ingest.Connector, string, string, error) {
	backend := strings.TrimSpace(src.Backend)
	traceID := firstNonEmpty(src.Trace, d.cfg.DefaultTraceID)
	baseURL := firstNonEmpty(src.URL, d.cfg.DefaultURL)

	if d.cfg.Connector != nil && (backend == "" || strings.EqualFold(backend, d.cfg.Connector.Name())) {
		if traceID == "" {
			return nil, "", "", errors.New("trace ID is required for connector")
		}
		key := fmt.Sprintf("injected:%s:%s", d.cfg.Connector.Name(), traceID)
		return d.cfg.Connector, traceID, key, nil
	}

	backend = firstNonEmpty(backend, d.cfg.DefaultBackend)
	if backend == "" {
		return nil, "", "", errors.New("backend is required when no file or connector is configured")
	}
	if traceID == "" {
		return nil, "", "", fmt.Errorf("trace ID is required for backend %q", backend)
	}
	conn, err := buildConnector(backend, baseURL)
	if err != nil {
		return nil, "", "", err
	}
	key := fmt.Sprintf("conn:%s:%s:%s", conn.Name(), baseURL, traceID)
	return conn, traceID, key, nil
}

func (d *Dispatcher) cacheGet(key string) *profiler.Trace {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.cache[key]
}

func (d *Dispatcher) cacheSet(key string, tr *profiler.Trace) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cache[key] = tr
}

func buildConnector(backend, baseURL string) (ingest.Connector, error) {
	var raw ingest.Connector
	var resolvedURL string
	var err error
	switch strings.ToLower(strings.TrimSpace(backend)) {
	case "langfuse":
		resolvedURL = firstNonEmpty(baseURL, os.Getenv("LANGFUSE_BASE_URL"))
		raw, err = ingest.NewLangfuseConnector(ingest.LangfuseConfig{
			BaseURL:       resolvedURL,
			PublicKey:     os.Getenv("LANGFUSE_PUBLIC_KEY"),
			SecretKey:     os.Getenv("LANGFUSE_SECRET_KEY"),
			CheckpointDir: ingest.DefaultCheckpointDir(),
		})
	case "langsmith":
		resolvedURL = firstNonEmpty(baseURL, os.Getenv("LANGSMITH_ENDPOINT"))
		raw, err = ingest.NewLangSmithConnector(ingest.LangSmithConfig{
			BaseURL: resolvedURL,
			APIKey:  os.Getenv("LANGSMITH_API_KEY"),
			Project: os.Getenv("LANGSMITH_PROJECT"),
		})
	case "mlflow":
		resolvedURL = firstNonEmpty(baseURL, os.Getenv("MLFLOW_TRACKING_URI"))
		raw, err = ingest.NewMLflowConnector(ingest.MLflowConfig{
			BaseURL:      resolvedURL,
			Token:        os.Getenv("MLFLOW_TRACKING_TOKEN"),
			ExperimentID: os.Getenv("MLFLOW_EXPERIMENT_ID"),
		})
	case "tempo":
		resolvedURL = firstNonEmpty(baseURL, os.Getenv("TEMPO_URL"))
		raw, err = ingest.NewTempoConnector(ingest.TempoConfig{
			BaseURL: resolvedURL,
			Token:   os.Getenv("TEMPO_TOKEN"),
		})
	case "clickhouse":
		resolvedURL = firstNonEmpty(baseURL, os.Getenv("CLICKHOUSE_URL"))
		raw, err = ingest.NewClickHouseConnector(ingest.ClickHouseConfig{
			BaseURL:  resolvedURL,
			User:     os.Getenv("CLICKHOUSE_USER"),
			Password: os.Getenv("CLICKHOUSE_PASSWORD"),
		})
	case "langfuse-ch":
		resolvedURL = firstNonEmpty(baseURL, os.Getenv("LANGFUSE_CH_URL"))
		raw, err = ingest.NewLangfuseCHConnector(ingest.LangfuseCHConfig{
			BaseURL:   resolvedURL,
			Database:  os.Getenv("LANGFUSE_CH_DATABASE"),
			ProjectID: os.Getenv("LANGFUSE_CH_PROJECT_ID"),
			User:      os.Getenv("LANGFUSE_CH_USER"),
			Password:  os.Getenv("LANGFUSE_CH_PASSWORD"),
		})
	default:
		return nil, fmt.Errorf("unsupported backend %q", backend)
	}
	if err != nil {
		return nil, err
	}
	if cached, cerr := ingest.NewCachedConnector(raw, ingest.DiskCacheConfig{
		BaseURL: resolvedURL,
	}); cerr == nil {
		return cached, nil
	}
	return raw, nil
}

func decodeArgs(raw json.RawMessage, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if err := json.Unmarshal(trimmed, dst); err != nil {
		return fmt.Errorf("invalid arguments: %w", err)
	}
	return nil
}

func textResult(text string) CallToolResult {
	return CallToolResult{
		Content: []TextContent{{Type: "text", Text: text}},
	}
}

func jsonResult(v any) CallToolResult {
	b, err := json.Marshal(v)
	if err != nil {
		return errorResult(fmt.Sprintf("encode result: %v", err))
	}
	return textResult(string(b))
}

func errorResult(msg string) CallToolResult {
	return CallToolResult{
		Content: []TextContent{{Type: "text", Text: msg}},
		IsError: true,
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
