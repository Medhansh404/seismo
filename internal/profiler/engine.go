package profiler

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

const (
	triageMaxTokens       = 300
	triageMaxAnomalies    = 5
	triageMaxHotEpisodes  = 2
	inspectMaxChildRefs   = 50
	diffMaxRegressedEdges = 10
	defaultHotspotLimit   = 10
)

// Percentile returns the deterministic p-th percentile (p in [0, 100]) of values
// using linear interpolation without mutating the input slice. Returns 0 on empty input.
func Percentile(values []float64, p float64) float64 {
	n := len(values)
	if n == 0 {
		return 0
	}
	if p < 0 {
		p = 0
	} else if p > 100 {
		p = 100
	}

	cp := make([]float64, n)
	copy(cp, values)
	sort.Float64s(cp)

	if n == 1 {
		return cp[0]
	}

	rank := (p / 100.0) * float64(n-1)
	lower := int(math.Floor(rank))
	upper := int(math.Ceil(rank))
	if lower == upper {
		return cp[lower]
	}
	weight := rank - float64(lower)
	return cp[lower]*(1-weight) + cp[upper]*weight
}

// EstimateTokens returns a conservative upper-bound token estimate for s
// used to enforce ADR-0004 token budgets.
func EstimateTokens(s string) int {
	if len(s) == 0 {
		return 0
	}
	est := int(math.Ceil(float64(len(s)) / 3.5))
	if est < 1 {
		return 1
	}
	return est
}

// Triage computes the Zoom 0 Run MRI TraceSummary for trace using cfg.
func Triage(trace *Trace, cfg Config) model.TraceSummary {
	if trace == nil {
		return model.TraceSummary{}
	}
	cfg = cfg.normalized()

	gaps, wall, active := DetectIdleGaps(trace.Spans, cfg.IdleGapThreshold)
	shape := ClassifyWorkflowShape(trace.Spans)
	episodes := SegmentEpisodes(trace.Spans, gaps, cfg)
	anomalies := DetectAnomalies(trace.Spans, episodes, cfg)

	var totalTokens model.TokenUsage
	var totalCost float64
	var errCount int

	for _, s := range trace.Spans {
		totalTokens = engineAddTokenUsage(totalTokens, s.Tokens)
		totalCost += s.CostUSD
		if s.Status == model.SpanStatusError {
			errCount++
		}
	}

	return model.TraceSummary{
		TraceID:        trace.TraceID,
		Source:         trace.Source,
		WorkflowShape:  shape,
		WallDuration:   wall,
		ActiveDuration: active,
		IdleGaps:       gaps,
		SpanCount:      len(trace.Spans),
		Tokens:         totalTokens,
		CostUSD:        totalCost,
		ErrorCount:     errCount,
		Episodes:       episodes,
		Anomalies:      anomalies,
	}
}

// FormatTriageCompact renders a deterministic, human- and agent-readable Zoom 0
// Run MRI digest guaranteed to stay within <= 300 estimated tokens with zero raw payload.
func FormatTriageCompact(summary model.TraceSummary) string {
	traceID := summary.TraceID
	if traceID == "" {
		traceID = "unknown"
	}
	traceID = engineTruncateText(traceID, 36)

	shape := string(summary.WorkflowShape)
	if shape == "" {
		shape = "unknown"
	}

	var idleTotal time.Duration
	for _, g := range summary.IdleGaps {
		idleTotal += g.Duration
	}

	effIn := engineEffectiveInputTokens(summary.Tokens)
	cachePct := summary.Tokens.CacheHitRatio() * 100.0

	header := []string{
		fmt.Sprintf("Trace: %s | shape=%s | spans=%d | errors=%d",
			traceID, shape, summary.SpanCount, summary.ErrorCount),
		fmt.Sprintf("Time: wall=%s active=%s | idle_gaps=%d (%s)",
			engineFormatDurationCompact(summary.WallDuration),
			engineFormatDurationCompact(summary.ActiveDuration),
			len(summary.IdleGaps),
			engineFormatDurationCompact(idleTotal)),
		fmt.Sprintf("Tokens: total=%s (in=%s out=%s) | cache=%.0f%% | cost=$%.4f",
			engineFormatCountCompact(summary.Tokens.Total()),
			engineFormatCountCompact(effIn),
			engineFormatCountCompact(summary.Tokens.Output),
			cachePct,
			summary.CostUSD),
	}

	footer := "Next: seismo episodes | graph | hotspots | errors | span --id <id>"

	// Episodes line with optional top 1-2 hottest episodes if space allows.
	epLine := fmt.Sprintf("Episodes: %d", len(summary.Episodes))
	if len(summary.Episodes) > 0 {
		hot := make([]model.Episode, len(summary.Episodes))
		copy(hot, summary.Episodes)
		sort.Slice(hot, func(i, j int) bool {
			ti, tj := hot[i].Tokens.Total(), hot[j].Tokens.Total()
			if ti != tj {
				return ti > tj
			}
			if hot[i].ErrorCount != hot[j].ErrorCount {
				return hot[i].ErrorCount > hot[j].ErrorCount
			}
			return hot[i].Index < hot[j].Index
		})

		nHot := triageMaxHotEpisodes
		if len(hot) < nHot {
			nHot = len(hot)
		}
		parts := make([]string, 0, nHot)
		for i := 0; i < nHot; i++ {
			ep := hot[i]
			if ep.ErrorCount > 0 {
				parts = append(parts, fmt.Sprintf("%s (%s tok, %d err)", ep.ID, engineFormatCountCompact(ep.Tokens.Total()), ep.ErrorCount))
			} else {
				parts = append(parts, fmt.Sprintf("%s (%s tok)", ep.ID, engineFormatCountCompact(ep.Tokens.Total())))
			}
		}
		candidateEpLine := epLine + " | hot: " + strings.Join(parts, ", ")
		// Only include hot episodes if base + candidate + footer leaves ample room.
		testBase := strings.Join(append(append([]string{}, header...), candidateEpLine, footer), "\n")
		if EstimateTokens(testBase) <= triageMaxTokens-80 {
			epLine = candidateEpLine
		}
	}

	lines := make([]string, 0, len(header)+triageMaxAnomalies+4)
	lines = append(lines, header...)
	lines = append(lines, epLine)

	// Anomalies section, capped cleanly to stay strictly <= 300 tokens.
	if len(summary.Anomalies) == 0 {
		lines = append(lines, "Anomalies: none")
	} else {
		lines = append(lines, fmt.Sprintf("Anomalies (%d):", len(summary.Anomalies)))
		shown := 0
		maxShow := triageMaxAnomalies
		if len(summary.Anomalies) < maxShow {
			maxShow = len(summary.Anomalies)
		}

		for i := 0; i < maxShow; i++ {
			a := summary.Anomalies[i]
			refParts := make([]string, 0, 2)
			if a.SpanID != "" {
				refParts = append(refParts, engineTruncateText(a.SpanID, 20))
			}
			if a.EpisodeID != "" {
				refParts = append(refParts, engineTruncateText(a.EpisodeID, 10))
			}
			ref := ""
			if len(refParts) > 0 {
				ref = " [" + strings.Join(refParts, "/") + "]"
			}
			sev := a.Severity
			if sev == "" {
				sev = "info"
			}
			msg := engineSanitizeSingleLine(a.Summary)
			msg = engineTruncateText(msg, 64)
			entry := fmt.Sprintf("- %s %s%s: %s", sev, a.Kind, ref, msg)

			remainingAfter := len(summary.Anomalies) - (shown + 1)
			trial := make([]string, 0, len(lines)+3)
			trial = append(trial, lines...)
			trial = append(trial, entry)
			if remainingAfter > 0 {
				trial = append(trial, fmt.Sprintf("  (+%d more)", remainingAfter))
			}
			trial = append(trial, footer)
			if EstimateTokens(strings.Join(trial, "\n")) > triageMaxTokens {
				break
			}
			lines = append(lines, entry)
			shown++
		}

		if rem := len(summary.Anomalies) - shown; rem > 0 {
			moreLine := fmt.Sprintf("  (+%d more)", rem)
			trial := append(append([]string{}, lines...), moreLine, footer)
			if EstimateTokens(strings.Join(trial, "\n")) <= triageMaxTokens {
				lines = append(lines, moreLine)
			}
		}
	}

	lines = append(lines, footer)
	out := strings.Join(lines, "\n")

	// Final hard-cap guard to guarantee EstimateTokens(out) <= 300.
	if EstimateTokens(out) > triageMaxTokens {
		maxBytes := int(float64(triageMaxTokens) * 3.5)
		if maxBytes > 3 && len(out) > maxBytes {
			out = out[:maxBytes-3] + "..."
		}
	}
	return out
}

// Profile computes the Zoom 0-1 aggregated ProfileReport including breakdowns,
// MRI strips, critical path, and compressed state-transition graph.
func Profile(trace *Trace, cfg Config) ProfileReport {
	if trace == nil {
		return ProfileReport{}
	}
	cfg = cfg.normalized()

	summary := Triage(trace, cfg)
	byModel := engineBuildBreakdown(trace.Spans, func(s model.SpanHeader) string {
		return s.Model
	}, true)
	byKind := engineBuildBreakdown(trace.Spans, func(s model.SpanHeader) string {
		if s.Kind == "" {
			return string(model.SpanKindUnknown)
		}
		return string(s.Kind)
	}, false)
	byNode := engineBuildBreakdown(trace.Spans, func(s model.SpanHeader) string {
		return engineSpanNodeLabel(s)
	}, false)

	strips := BuildMRIStrips(trace.Spans, summary.IdleGaps, cfg.MRIBuckets)
	cp := ComputeCriticalPath(trace)
	graph := BuildStateGraph(trace.Spans)

	return ProfileReport{
		Summary:      summary,
		ByModel:      byModel,
		ByKind:       byKind,
		ByNode:       byNode,
		Strips:       strips,
		CriticalPath: cp,
		StateGraph:   graph,
	}
}

// Hotspots ranks the top offending spans or logical groups for the requested metric.
// Supported metrics: "tokens" (default), "cost", "duration", "p95", "cache_misses", "errors".
func Hotspots(trace *Trace, by string, limit int) ([]Hotspot, error) {
	metric := strings.ToLower(strings.TrimSpace(by))
	if metric == "" {
		metric = "tokens"
	}
	switch metric {
	case "tokens", "cost", "duration", "p95", "cache_misses", "errors":
	default:
		return nil, fmt.Errorf("unknown hotspot metric %q (supported: tokens, cost, duration, p95, cache_misses, errors)", by)
	}

	if limit <= 0 {
		limit = defaultHotspotLimit
	}
	if trace == nil || len(trace.Spans) == 0 {
		return nil, nil
	}

	var hotspots []Hotspot

	switch metric {
	case "p95", "errors":
		type groupAcc struct {
			key      string
			kind     model.SpanKind
			durs     []float64
			tokens   int64
			costUSD  float64
			errCount int
			count    int
		}
		groups := make(map[string]*groupAcc)
		for _, s := range trace.Spans {
			key := engineSpanNodeLabel(s)
			g, ok := groups[key]
			if !ok {
				g = &groupAcc{key: key, kind: s.Kind}
				groups[key] = g
			}
			g.durs = append(g.durs, engineDurationMs(s.Duration()))
			g.tokens += s.Tokens.Total()
			g.costUSD += s.CostUSD
			g.count++
			if s.Status == model.SpanStatusError {
				g.errCount++
			}
		}

		hotspots = make([]Hotspot, 0, len(groups))
		for _, g := range groups {
			p95 := Percentile(g.durs, 95)
			if metric == "errors" && g.errCount == 0 {
				continue
			}
			val := p95
			if metric == "errors" {
				val = float64(g.errCount)
			}
			hotspots = append(hotspots, Hotspot{
				Key:        g.key,
				Kind:       g.kind,
				Metric:     metric,
				Value:      val,
				Tokens:     g.tokens,
				CostUSD:    g.costUSD,
				DurationMs: p95,
				ErrorCount: g.errCount,
				Count:      g.count,
			})
		}

	default:
		hotspots = make([]Hotspot, 0, len(trace.Spans))
		for _, s := range trace.Spans {
			durMs := engineDurationMs(s.Duration())
			toks := s.Tokens.Total()
			errInt := 0
			if s.Status == model.SpanStatusError {
				errInt = 1
			}

			var val float64
			switch metric {
			case "tokens":
				val = float64(toks)
			case "cost":
				val = s.CostUSD
			case "duration":
				val = durMs
			case "cache_misses":
				uncached := engineSpanUncachedInput(s.Tokens)
				if uncached <= 0 {
					continue
				}
				val = float64(uncached)
			}

			hotspots = append(hotspots, Hotspot{
				Key:        engineSpanNodeLabel(s),
				SpanID:     s.SpanID,
				Kind:       s.Kind,
				Metric:     metric,
				Value:      val,
				Tokens:     toks,
				CostUSD:    s.CostUSD,
				DurationMs: durMs,
				ErrorCount: errInt,
				Count:      1,
			})
		}
	}

	sort.Slice(hotspots, func(i, j int) bool {
		if hotspots[i].Value != hotspots[j].Value {
			return hotspots[i].Value > hotspots[j].Value
		}
		if hotspots[i].Tokens != hotspots[j].Tokens {
			return hotspots[i].Tokens > hotspots[j].Tokens
		}
		if hotspots[i].DurationMs != hotspots[j].DurationMs {
			return hotspots[i].DurationMs > hotspots[j].DurationMs
		}
		if hotspots[i].Key != hotspots[j].Key {
			return hotspots[i].Key < hotspots[j].Key
		}
		return hotspots[i].SpanID < hotspots[j].SpanID
	})

	if len(hotspots) > limit {
		hotspots = hotspots[:limit]
	}
	return hotspots, nil
}

// Errors deduplicates failing spans by ErrorSignature (falling back to span Name),
// tracks affected nodes and episode context, and marks the causal root-cause group.
func Errors(trace *Trace) []ErrorGroup {
	if trace == nil || len(trace.Spans) == 0 {
		return nil
	}

	cfg := DefaultConfig()
	gaps, _, _ := DetectIdleGaps(trace.Spans, cfg.IdleGapThreshold)
	episodes := SegmentEpisodes(trace.Spans, gaps, cfg)

	rootSpanID := engineFindEarliestRootErrorSpanID(trace)

	type errAcc struct {
		signature      string
		count          int
		firstSpanID    string
		firstTimestamp time.Time
		firstEnd       time.Time
		episodeID      string
		nodes          map[string]struct{}
		isRootCause    bool
	}

	groups := make(map[string]*errAcc)
	for _, s := range trace.Spans {
		if s.Status != model.SpanStatusError {
			continue
		}
		sig := s.ErrorSignature
		if sig == "" {
			sig = s.Name
		}
		if sig == "" {
			sig = "unknown_error"
		}

		g, ok := groups[sig]
		if !ok {
			g = &errAcc{
				signature:      sig,
				firstSpanID:    s.SpanID,
				firstTimestamp: s.StartTime,
				firstEnd:       s.EndTime,
				episodeID:      engineFindEpisodeID(episodes, s.StartTime),
				nodes:          make(map[string]struct{}),
			}
			groups[sig] = g
		}
		g.count++
		if engineSpanPrecedes(s.StartTime, s.EndTime, s.SpanID, g.firstTimestamp, g.firstEnd, g.firstSpanID) {
			g.firstSpanID = s.SpanID
			g.firstTimestamp = s.StartTime
			g.firstEnd = s.EndTime
			g.episodeID = engineFindEpisodeID(episodes, s.StartTime)
		}
		g.nodes[engineSpanNodeLabel(s)] = struct{}{}
		if s.SpanID == rootSpanID && rootSpanID != "" {
			g.isRootCause = true
		}
	}

	if len(groups) == 0 {
		return nil
	}

	out := make([]ErrorGroup, 0, len(groups))
	for _, g := range groups {
		nodes := make([]string, 0, len(g.nodes))
		for n := range g.nodes {
			nodes = append(nodes, n)
		}
		sort.Strings(nodes)
		out = append(out, ErrorGroup{
			Signature:      g.signature,
			Count:          g.count,
			FirstSpanID:    g.firstSpanID,
			FirstTimestamp: g.firstTimestamp,
			EpisodeID:      g.episodeID,
			AffectedNodes:  nodes,
			IsRootCause:    g.isRootCause,
		})
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].IsRootCause != out[j].IsRootCause {
			return out[i].IsRootCause
		}
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		if !out[i].FirstTimestamp.Equal(out[j].FirstTimestamp) {
			return out[i].FirstTimestamp.Before(out[j].FirstTimestamp)
		}
		return out[i].Signature < out[j].Signature
	})

	return out
}

// Diff computes structural, latency, token, cost, cache, and state-edge regressions
// between a baseline trace and a candidate head trace.
func Diff(base, head *Trace, cfg Config) TraceDiff {
	cfg = cfg.normalized()

	baseSum := Triage(base, cfg)
	headSum := Triage(head, cfg)

	diff := TraceDiff{
		BaseTraceID:       baseSum.TraceID,
		HeadTraceID:       headSum.TraceID,
		DeltaWallMs:       engineDurationMs(headSum.WallDuration) - engineDurationMs(baseSum.WallDuration),
		DeltaActiveMs:     engineDurationMs(headSum.ActiveDuration) - engineDurationMs(baseSum.ActiveDuration),
		DeltaTokens:       headSum.Tokens.Total() - baseSum.Tokens.Total(),
		DeltaCostUSD:      headSum.CostUSD - baseSum.CostUSD,
		DeltaErrors:       headSum.ErrorCount - baseSum.ErrorCount,
		BaseP95Ms:         engineTraceP95Ms(base),
		HeadP95Ms:         engineTraceP95Ms(head),
		BaseCacheHitRatio: baseSum.Tokens.CacheHitRatio(),
		HeadCacheHitRatio: headSum.Tokens.CacheHitRatio(),
	}

	var baseSpans, headSpans []model.SpanHeader
	if base != nil {
		baseSpans = base.Spans
	}
	if head != nil {
		headSpans = head.Spans
	}

	type edgeKey struct {
		from string
		to   string
	}
	baseEdges := make(map[edgeKey]model.StateEdge)
	for _, e := range BuildStateGraph(baseSpans) {
		baseEdges[edgeKey{from: e.From, to: e.To}] = e
	}
	headEdges := make(map[edgeKey]model.StateEdge)
	for _, e := range BuildStateGraph(headSpans) {
		headEdges[edgeKey{from: e.From, to: e.To}] = e
	}

	seen := make(map[edgeKey]struct{}, len(baseEdges)+len(headEdges))
	deltas := make([]EdgeDelta, 0, len(headEdges))

	for k, he := range headEdges {
		seen[k] = struct{}{}
		be := baseEdges[k]
		d := EdgeDelta{
			From:            k.from,
			To:              k.to,
			BaseCount:       be.Count,
			HeadCount:       he.Count,
			DeltaTokens:     he.TotalTokens - be.TotalTokens,
			DeltaCostUSD:    he.TotalCostUSD - be.TotalCostUSD,
			DeltaErrorCount: he.ErrorCount - be.ErrorCount,
		}
		if d.DeltaTokens > 0 || d.DeltaErrorCount > 0 || d.DeltaCostUSD > 0 || d.HeadCount > d.BaseCount {
			deltas = append(deltas, d)
		}
	}
	for k, be := range baseEdges {
		if _, ok := seen[k]; ok {
			continue
		}
		d := EdgeDelta{
			From:            k.from,
			To:              k.to,
			BaseCount:       be.Count,
			HeadCount:       0,
			DeltaTokens:     -be.TotalTokens,
			DeltaCostUSD:    -be.TotalCostUSD,
			DeltaErrorCount: -be.ErrorCount,
		}
		if d.DeltaTokens > 0 || d.DeltaErrorCount > 0 || d.DeltaCostUSD > 0 {
			deltas = append(deltas, d)
		}
	}

	sort.Slice(deltas, func(i, j int) bool {
		if deltas[i].DeltaTokens != deltas[j].DeltaTokens {
			return deltas[i].DeltaTokens > deltas[j].DeltaTokens
		}
		if deltas[i].DeltaErrorCount != deltas[j].DeltaErrorCount {
			return deltas[i].DeltaErrorCount > deltas[j].DeltaErrorCount
		}
		if deltas[i].DeltaCostUSD != deltas[j].DeltaCostUSD {
			return deltas[i].DeltaCostUSD > deltas[j].DeltaCostUSD
		}
		if deltas[i].From != deltas[j].From {
			return deltas[i].From < deltas[j].From
		}
		return deltas[i].To < deltas[j].To
	})

	if len(deltas) > diffMaxRegressedEdges {
		deltas = deltas[:diffMaxRegressedEdges]
	}
	diff.RegressedEdges = deltas
	return diff
}

// InspectSpan returns the Zoom 2 structural detail for spanID without any raw payload.
func InspectSpan(trace *Trace, spanID string, episodes []model.Episode) (*SpanDetail, error) {
	if trace == nil {
		return nil, errors.New("trace is nil")
	}
	if spanID == "" {
		return nil, errors.New("span_id is required")
	}
	span, ok := trace.SpanByID(spanID)
	if !ok {
		return nil, fmt.Errorf("span %q not found in trace %q", spanID, trace.TraceID)
	}

	durMs := engineDurationMs(span.Duration())
	children := trace.Children(spanID)

	childUnionMs := engineDurationMs(engineClampedUnionDuration(children, span.StartTime, span.EndTime))
	selfDurMs := durMs - childUnionMs
	if selfDurMs < 0 {
		selfDurMs = 0
	}

	var childTokens int64
	for _, c := range children {
		childTokens += c.Tokens.Total()
	}
	selfTokens := span.Tokens.Total() - childTokens
	if selfTokens < 0 {
		selfTokens = 0
	}

	var parentName string
	var siblingCount int
	if span.ParentSpanID != "" {
		if parent, found := trace.SpanByID(span.ParentSpanID); found {
			parentName = parent.Name
		}
		sibs := trace.Children(span.ParentSpanID)
		if len(sibs) > 1 {
			siblingCount = len(sibs) - 1
		}
	} else {
		roots := 0
		for _, s := range trace.Spans {
			if s.ParentSpanID == "" {
				roots++
			}
		}
		if roots > 1 {
			siblingCount = roots - 1
		}
	}

	refs := make([]SpanRef, 0, engineMinInt(len(children), inspectMaxChildRefs))
	for i := 0; i < len(children) && i < inspectMaxChildRefs; i++ {
		c := children[i]
		refs = append(refs, SpanRef{
			SpanID:     c.SpanID,
			Name:       c.Name,
			Kind:       c.Kind,
			DurationMs: engineDurationMs(c.Duration()),
			Tokens:     c.Tokens.Total(),
			Status:     c.Status,
		})
	}

	return &SpanDetail{
		Header:         span,
		DurationMs:     durMs,
		SelfDurationMs: selfDurMs,
		SelfTokens:     selfTokens,
		EpisodeID:      engineFindEpisodeID(episodes, span.StartTime),
		ParentName:     parentName,
		ChildCount:     len(children),
		Children:       refs,
		SiblingCount:   siblingCount,
	}, nil
}

func engineBuildBreakdown(spans []model.SpanHeader, keyFn func(model.SpanHeader) string, skipEmpty bool) []BreakdownRow {
	type acc struct {
		key      string
		count    int
		tokens   model.TokenUsage
		costUSD  float64
		durs     []float64
		errCount int
	}

	groups := make(map[string]*acc)
	for _, s := range spans {
		key := keyFn(s)
		if key == "" {
			if skipEmpty {
				continue
			}
			key = "unknown"
		}
		g, ok := groups[key]
		if !ok {
			g = &acc{key: key}
			groups[key] = g
		}
		g.count++
		g.tokens = engineAddTokenUsage(g.tokens, s.Tokens)
		g.costUSD += s.CostUSD
		g.durs = append(g.durs, engineDurationMs(s.Duration()))
		if s.Status == model.SpanStatusError {
			g.errCount++
		}
	}

	if len(groups) == 0 {
		return nil
	}

	rows := make([]BreakdownRow, 0, len(groups))
	for _, g := range groups {
		var errRate float64
		if g.count > 0 {
			errRate = float64(g.errCount) / float64(g.count)
		}
		rows = append(rows, BreakdownRow{
			Key:           g.key,
			SpanCount:     g.count,
			Tokens:        g.tokens,
			CostUSD:       g.costUSD,
			CacheHitRatio: g.tokens.CacheHitRatio(),
			P50DurationMs: Percentile(g.durs, 50),
			P95DurationMs: Percentile(g.durs, 95),
			ErrorCount:    g.errCount,
			ErrorRate:     errRate,
		})
	}

	sort.Slice(rows, func(i, j int) bool {
		ti, tj := rows[i].Tokens.Total(), rows[j].Tokens.Total()
		if ti != tj {
			return ti > tj
		}
		if rows[i].CostUSD != rows[j].CostUSD {
			return rows[i].CostUSD > rows[j].CostUSD
		}
		if rows[i].SpanCount != rows[j].SpanCount {
			return rows[i].SpanCount > rows[j].SpanCount
		}
		return rows[i].Key < rows[j].Key
	})

	return rows
}

func engineFindEarliestRootErrorSpanID(trace *Trace) string {
	if trace == nil || len(trace.Spans) == 0 {
		return ""
	}

	// Memoize whether a span has any failing descendant in the parent-child tree.
	memo := make(map[string]bool, len(trace.Spans))
	inStack := make(map[string]bool)
	var hasErrorDesc func(id string) bool
	hasErrorDesc = func(id string) bool {
		if v, ok := memo[id]; ok {
			return v
		}
		if inStack[id] {
			return false
		}
		inStack[id] = true
		defer delete(inStack, id)

		for _, child := range trace.Children(id) {
			if child.Status == model.SpanStatusError || hasErrorDesc(child.SpanID) {
				memo[id] = true
				return true
			}
		}
		memo[id] = false
		return false
	}

	var best model.SpanHeader
	found := false
	for _, s := range trace.Spans {
		if s.Status != model.SpanStatusError {
			continue
		}
		if hasErrorDesc(s.SpanID) {
			continue
		}
		if !found || engineSpanPrecedes(s.StartTime, s.EndTime, s.SpanID, best.StartTime, best.EndTime, best.SpanID) {
			best = s
			found = true
		}
	}
	if !found {
		return ""
	}
	return best.SpanID
}

func engineFindEpisodeID(episodes []model.Episode, ts time.Time) string {
	if len(episodes) == 0 || ts.IsZero() {
		return ""
	}
	for _, ep := range episodes {
		if !ts.Before(ep.Start) && !ts.After(ep.End) {
			return ep.ID
		}
	}
	return ""
}

func engineTraceP95Ms(trace *Trace) float64 {
	if trace == nil || len(trace.Spans) == 0 {
		return 0
	}
	durs := make([]float64, len(trace.Spans))
	for i, s := range trace.Spans {
		durs[i] = engineDurationMs(s.Duration())
	}
	return Percentile(durs, 95)
}

func engineClampedUnionDuration(spans []model.SpanHeader, clampStart, clampEnd time.Time) time.Duration {
	if len(spans) == 0 || !clampEnd.After(clampStart) {
		return 0
	}
	type interval struct {
		start time.Time
		end   time.Time
	}
	ivs := make([]interval, 0, len(spans))
	for _, s := range spans {
		st, en := s.StartTime, s.EndTime
		if st.Before(clampStart) {
			st = clampStart
		}
		if en.After(clampEnd) {
			en = clampEnd
		}
		if en.After(st) {
			ivs = append(ivs, interval{start: st, end: en})
		}
	}
	if len(ivs) == 0 {
		return 0
	}
	sort.Slice(ivs, func(i, j int) bool {
		if !ivs[i].start.Equal(ivs[j].start) {
			return ivs[i].start.Before(ivs[j].start)
		}
		return ivs[i].end.Before(ivs[j].end)
	})

	var total time.Duration
	curStart, curEnd := ivs[0].start, ivs[0].end
	for i := 1; i < len(ivs); i++ {
		if !ivs[i].start.After(curEnd) {
			if ivs[i].end.After(curEnd) {
				curEnd = ivs[i].end
			}
		} else {
			total += curEnd.Sub(curStart)
			curStart, curEnd = ivs[i].start, ivs[i].end
		}
	}
	total += curEnd.Sub(curStart)
	return total
}

func engineAddTokenUsage(a, b model.TokenUsage) model.TokenUsage {
	return model.TokenUsage{
		Input:         a.Input + b.Input,
		Output:        a.Output + b.Output,
		Reasoning:     a.Reasoning + b.Reasoning,
		CachedInput:   a.CachedInput + b.CachedInput,
		UncachedInput: a.UncachedInput + b.UncachedInput,
	}
}

func engineEffectiveInputTokens(t model.TokenUsage) int64 {
	if t.Input > 0 {
		return t.Input
	}
	return t.CachedInput + t.UncachedInput
}

func engineSpanUncachedInput(t model.TokenUsage) int64 {
	if t.UncachedInput > 0 {
		return t.UncachedInput
	}
	if t.Input > t.CachedInput {
		return t.Input - t.CachedInput
	}
	return 0
}

func engineSpanNodeLabel(s model.SpanHeader) string {
	if s.WorkflowNode != "" {
		return s.WorkflowNode
	}
	if s.Name != "" {
		return s.Name
	}
	return "unnamed"
}

func engineSpanPrecedes(aStart, aEnd time.Time, aID string, bStart, bEnd time.Time, bID string) bool {
	if !aStart.Equal(bStart) {
		return aStart.Before(bStart)
	}
	if !aEnd.Equal(bEnd) {
		return aEnd.Before(bEnd)
	}
	return aID < bID
}

func engineDurationMs(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

func engineFormatDurationCompact(d time.Duration) string {
	if d <= 0 {
		return "0s"
	}
	if d < time.Second {
		return fmt.Sprintf("%dms", d.Milliseconds())
	}
	if d < time.Minute {
		return fmt.Sprintf("%.1fs", d.Seconds())
	}
	if d < time.Hour {
		m := int(d / time.Minute)
		s := int((d % time.Minute) / time.Second)
		if s == 0 {
			return fmt.Sprintf("%dm", m)
		}
		return fmt.Sprintf("%dm%ds", m, s)
	}
	h := int(d / time.Hour)
	m := int((d % time.Hour) / time.Minute)
	if m == 0 {
		return fmt.Sprintf("%dh", h)
	}
	return fmt.Sprintf("%dh%dm", h, m)
}

func engineFormatCountCompact(n int64) string {
	switch {
	case n >= 1_000_000:
		return fmt.Sprintf("%.1fM", float64(n)/1_000_000.0)
	case n >= 1_000:
		return fmt.Sprintf("%.1fk", float64(n)/1_000.0)
	default:
		return fmt.Sprintf("%d", n)
	}
}

func engineSanitizeSingleLine(s string) string {
	s = strings.ReplaceAll(s, "\r\n", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	return strings.TrimSpace(s)
}

func engineTruncateText(s string, maxLen int) string {
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	if maxLen <= 3 {
		return s[:maxLen]
	}
	return s[:maxLen-3] + "..."
}

func engineMinInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
