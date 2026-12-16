package profiler

import (
	"fmt"
	"sort"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

type timelineInterval struct {
	start time.Time
	end   time.Time
}

// DetectIdleGaps performs an O(n log n) sweep-line interval union over active
// (non-wait) spans to compute wall duration, non-double-counted active duration,
// and idle gaps >= threshold. If all spans are wait spans, it falls back to all spans.
func DetectIdleGaps(spans []model.SpanHeader, threshold time.Duration) (gaps []model.IdleGap, wall time.Duration, active time.Duration) {
	if len(spans) == 0 {
		return nil, 0, 0
	}
	if threshold <= 0 {
		threshold = DefaultConfig().IdleGapThreshold
	}

	var minStart, maxEnd time.Time
	hasBounds := false
	var waitSpans []model.SpanHeader

	for _, sp := range spans {
		if sp.Kind == model.SpanKindWait {
			waitSpans = append(waitSpans, sp)
		}
		if sp.StartTime.IsZero() || sp.EndTime.IsZero() {
			continue
		}
		if !hasBounds {
			minStart = sp.StartTime
			maxEnd = sp.EndTime
			hasBounds = true
		} else {
			if sp.StartTime.Before(minStart) {
				minStart = sp.StartTime
			}
			if sp.EndTime.After(maxEnd) {
				maxEnd = sp.EndTime
			}
		}
	}

	if hasBounds && maxEnd.After(minStart) {
		wall = maxEnd.Sub(minStart)
	}

	merged, activeDur := timelineUnionActiveIntervals(spans)
	active = activeDur

	for i := 1; i < len(merged); i++ {
		gapStart := merged[i-1].end
		gapEnd := merged[i].start
		dur := gapEnd.Sub(gapStart)
		if dur < threshold {
			continue
		}

		reason := "idle_gap"
		for _, ws := range waitSpans {
			if ws.StartTime.Before(gapEnd) && ws.EndTime.After(gapStart) {
				reason = "wait_span"
				break
			}
		}
		gaps = append(gaps, model.IdleGap{
			Start:    gapStart,
			End:      gapEnd,
			Duration: dur,
			Reason:   reason,
		})
	}

	return gaps, wall, active
}

// SegmentEpisodes splits spans across idle-gap boundaries into ordered, 1-indexed
// active execution episodes with union active duration, token/cost totals, and labels.
func SegmentEpisodes(spans []model.SpanHeader, gaps []model.IdleGap, cfg Config) []model.Episode {
	if len(spans) == 0 {
		return nil
	}
	_ = cfg.normalized()

	sortedSpans := make([]model.SpanHeader, len(spans))
	copy(sortedSpans, spans)
	sortSpansChronologically(sortedSpans)

	sortedGaps := make([]model.IdleGap, len(gaps))
	copy(sortedGaps, gaps)
	sort.Slice(sortedGaps, func(i, j int) bool {
		if !sortedGaps[i].Start.Equal(sortedGaps[j].Start) {
			return sortedGaps[i].Start.Before(sortedGaps[j].Start)
		}
		return sortedGaps[i].End.Before(sortedGaps[j].End)
	})

	// Check if there are any non-wait spans; if so, skip wait spans that overlap
	// an idle gap so they don't stretch episode boundaries across quiescent periods.
	hasNonWait := false
	for _, sp := range sortedSpans {
		if sp.Kind != model.SpanKindWait {
			hasNonWait = true
			break
		}
	}

	buckets := make([][]model.SpanHeader, len(sortedGaps)+1)
	for _, sp := range sortedSpans {
		if hasNonWait && sp.Kind == model.SpanKindWait && timelineOverlapsAnyGap(sp, sortedGaps) {
			continue
		}
		bIdx := 0
		for _, g := range sortedGaps {
			if !sp.StartTime.Before(g.End) {
				bIdx++
			} else {
				break
			}
		}
		buckets[bIdx] = append(buckets[bIdx], sp)
	}

	episodes := make([]model.Episode, 0, len(buckets))
	epIdx := 0
	for _, group := range buckets {
		if len(group) == 0 {
			continue
		}
		epIdx++

		epStart := group[0].StartTime
		epEnd := group[0].EndTime
		var tokens model.TokenUsage
		var costUSD float64
		var errCount int

		for _, sp := range group {
			if sp.StartTime.Before(epStart) {
				epStart = sp.StartTime
			}
			if sp.EndTime.After(epEnd) {
				epEnd = sp.EndTime
			}
			timelineAddTokens(&tokens, sp.Tokens)
			costUSD += sp.CostUSD
			if sp.Status == model.SpanStatusError {
				errCount++
			}
		}

		_, activeDur := timelineUnionActiveIntervals(group)
		id := fmt.Sprintf("ep-%d", epIdx)
		label := timelineDeriveEpisodeLabel(group, id)

		episodes = append(episodes, model.Episode{
			ID:             id,
			Index:          epIdx,
			Label:          label,
			Start:          epStart,
			End:            epEnd,
			ActiveDuration: activeDur,
			SpanCount:      len(group),
			Tokens:         tokens,
			CostUSD:        costUSD,
			ErrorCount:     errCount,
		})
	}

	return episodes
}

// BuildMRIStrips maps active spans onto folded-active-time buckets (skipping folded
// idle gaps) and computes per-bucket Zoom 0 MRI statistical strip metrics.
func BuildMRIStrips(spans []model.SpanHeader, gaps []model.IdleGap, buckets int) []StripBucket {
	if len(spans) == 0 {
		return nil
	}
	if buckets <= 0 {
		buckets = DefaultConfig().MRIBuckets
	}

	activeSpans := timelineSelectActiveSpans(spans)
	if len(activeSpans) == 0 {
		return nil
	}
	sortSpansChronologically(activeSpans)

	minStart := activeSpans[0].StartTime
	maxEnd := activeSpans[0].EndTime
	for _, sp := range activeSpans[1:] {
		if sp.StartTime.Before(minStart) {
			minStart = sp.StartTime
		}
		if sp.EndTime.After(maxEnd) {
			maxEnd = sp.EndTime
		}
	}

	// Normalize and clip idle gaps to [minStart, maxEnd].
	gapIntervals := make([]timelineInterval, 0, len(gaps))
	for _, g := range gaps {
		s, e := g.Start, g.End
		if s.Before(minStart) {
			s = minStart
		}
		if e.After(maxEnd) {
			e = maxEnd
		}
		if e.After(s) {
			gapIntervals = append(gapIntervals, timelineInterval{start: s, end: e})
		}
	}
	mergedGaps, totalGapDur := timelineMergeIntervals(gapIntervals)

	totalSpanWall := maxEnd.Sub(minStart)
	totalFolded := totalSpanWall - totalGapDur
	if totalFolded < 0 {
		totalFolded = 0
	}

	toFolded := func(t time.Time) time.Duration {
		if !t.After(minStart) {
			return 0
		}
		off := t.Sub(minStart)
		for _, g := range mergedGaps {
			if !t.After(g.start) {
				break
			}
			if !t.Before(g.end) {
				off -= g.end.Sub(g.start)
			} else {
				off -= t.Sub(g.start)
				break
			}
		}
		if off < 0 {
			return 0
		}
		if off > totalFolded {
			return totalFolded
		}
		return off
	}

	fromFolded := func(d time.Duration) time.Time {
		t := minStart.Add(d)
		for _, g := range mergedGaps {
			if !t.Before(g.start) {
				t = t.Add(g.end.Sub(g.start))
			} else {
				break
			}
		}
		if t.After(maxEnd) {
			return maxEnd
		}
		return t
	}

	bucketSpans := make([][]model.SpanHeader, buckets)
	for _, sp := range activeSpans {
		idx := 0
		if totalFolded > 0 {
			mid := sp.StartTime.Add(sp.Duration() / 2)
			folded := toFolded(mid)
			idx = int(float64(folded) / float64(totalFolded) * float64(buckets))
			if idx < 0 {
				idx = 0
			}
			if idx >= buckets {
				idx = buckets - 1
			}
		}
		bucketSpans[idx] = append(bucketSpans[idx], sp)
	}

	strips := make([]StripBucket, buckets)
	for i := 0; i < buckets; i++ {
		var bStart, bEnd time.Time
		if totalFolded == 0 {
			bStart = minStart
			bEnd = maxEnd
		} else {
			startOff := time.Duration(float64(totalFolded) * float64(i) / float64(buckets))
			endOff := time.Duration(float64(totalFolded) * float64(i+1) / float64(buckets))
			bStart = fromFolded(startOff)
			bEnd = fromFolded(endOff)
		}

		sb := StripBucket{
			Index: i,
			Start: bStart,
			End:   bEnd,
		}

		group := bucketSpans[i]
		sb.SpanCount = len(group)
		if len(group) == 0 {
			strips[i] = sb
			continue
		}

		latencies := make([]float64, 0, len(group))
		var aggTokens model.TokenUsage
		var repeats int
		var prevLabel string

		for k, sp := range group {
			sb.TokenBurn += sp.Tokens.Total()
			sb.CostUSD += sp.CostUSD

			inTokens := timelineEffectiveInputTokens(sp.Tokens)
			if inTokens > sb.MaxContextInput {
				sb.MaxContextInput = inTokens
			}
			if sp.Status == model.SpanStatusError {
				sb.ErrorCount++
			}
			timelineAddTokens(&aggTokens, sp.Tokens)
			latencies = append(latencies, float64(sp.Duration())/float64(time.Millisecond))

			lbl := timelineSpanNodeOrName(sp)
			if k > 0 && lbl != "" && lbl == prevLabel {
				repeats++
			}
			prevLabel = lbl
		}

		sb.P95LatencyMs = Percentile(latencies, 95)
		sb.LoopDensity = float64(repeats) / float64(len(group))
		sb.CacheHitRatio = aggTokens.CacheHitRatio()
		strips[i] = sb
	}

	return strips
}

// ClassifyWorkflowShape characterizes a trace's topology as static_dag,
// dynamic_agent, or hybrid based on explicit workflow stages and repeated LLM/tool cycles.
func ClassifyWorkflowShape(spans []model.SpanHeader) model.WorkflowShape {
	if len(spans) == 0 {
		return model.WorkflowShapeStaticDAG
	}

	workflowSpanCount := 0
	distinctNodes := make(map[string]struct{})
	iterCounts := make(map[string]int)
	hasAgenticSpans := false

	for _, sp := range spans {
		if sp.Kind == model.SpanKindWorkflow {
			workflowSpanCount++
		}
		if sp.WorkflowNode != "" {
			distinctNodes[sp.WorkflowNode] = struct{}{}
		}
		switch sp.Kind {
		case model.SpanKindLLM, model.SpanKindTool, model.SpanKindRetrieval:
			hasAgenticSpans = true
			name := sp.Name
			if name == "" {
				name = sp.WorkflowNode
			}
			if name != "" {
				key := sp.WorkflowNode + "\x00" + name
				iterCounts[key]++
			}
		case model.SpanKindAgent:
			hasAgenticSpans = true
		}
	}

	hasLoops := false
	for _, c := range iterCounts {
		if c >= 2 {
			hasLoops = true
			break
		}
	}

	hasExplicitWorkflow := workflowSpanCount > 0 || len(distinctNodes) > 0
	hasMultiStageWorkflow := workflowSpanCount > 0 || len(distinctNodes) >= 2

	switch {
	case hasMultiStageWorkflow && hasLoops:
		return model.WorkflowShapeHybrid
	case hasExplicitWorkflow && !hasLoops:
		return model.WorkflowShapeStaticDAG
	case hasLoops:
		return model.WorkflowShapeDynamicAgent
	case hasAgenticSpans:
		return model.WorkflowShapeDynamicAgent
	default:
		return model.WorkflowShapeStaticDAG
	}
}

func timelineSelectActiveSpans(spans []model.SpanHeader) []model.SpanHeader {
	active := make([]model.SpanHeader, 0, len(spans))
	for _, sp := range spans {
		if sp.Kind != model.SpanKindWait {
			active = append(active, sp)
		}
	}
	if len(active) == 0 {
		active = make([]model.SpanHeader, len(spans))
		copy(active, spans)
	}
	return active
}

func timelineUnionActiveIntervals(spans []model.SpanHeader) ([]timelineInterval, time.Duration) {
	activeSpans := timelineSelectActiveSpans(spans)
	intervals := make([]timelineInterval, 0, len(activeSpans))
	for _, sp := range activeSpans {
		if sp.StartTime.IsZero() || sp.EndTime.IsZero() || sp.EndTime.Before(sp.StartTime) {
			continue
		}
		intervals = append(intervals, timelineInterval{start: sp.StartTime, end: sp.EndTime})
	}
	return timelineMergeIntervals(intervals)
}

func timelineMergeIntervals(intervals []timelineInterval) ([]timelineInterval, time.Duration) {
	if len(intervals) == 0 {
		return nil, 0
	}

	sorted := make([]timelineInterval, len(intervals))
	copy(sorted, intervals)
	sort.Slice(sorted, func(i, j int) bool {
		if !sorted[i].start.Equal(sorted[j].start) {
			return sorted[i].start.Before(sorted[j].start)
		}
		return sorted[i].end.Before(sorted[j].end)
	})

	merged := make([]timelineInterval, 0, len(sorted))
	cur := sorted[0]
	for _, iv := range sorted[1:] {
		if !iv.start.After(cur.end) {
			if iv.end.After(cur.end) {
				cur.end = iv.end
			}
		} else {
			merged = append(merged, cur)
			cur = iv
		}
	}
	merged = append(merged, cur)

	var total time.Duration
	for _, iv := range merged {
		if iv.end.After(iv.start) {
			total += iv.end.Sub(iv.start)
		}
	}
	return merged, total
}

func timelineOverlapsAnyGap(sp model.SpanHeader, gaps []model.IdleGap) bool {
	for _, g := range gaps {
		if sp.StartTime.Before(g.End) && sp.EndTime.After(g.Start) {
			return true
		}
	}
	return false
}

func timelineAddTokens(dst *model.TokenUsage, src model.TokenUsage) {
	dst.Input += src.Input
	dst.Output += src.Output
	dst.Reasoning += src.Reasoning
	dst.CachedInput += src.CachedInput
	dst.UncachedInput += src.UncachedInput
}

func timelineEffectiveInputTokens(t model.TokenUsage) int64 {
	if t.Input > 0 {
		return t.Input
	}
	return t.CachedInput + t.UncachedInput
}

func timelineSpanNodeOrName(sp model.SpanHeader) string {
	if sp.WorkflowNode != "" {
		return sp.WorkflowNode
	}
	return sp.Name
}

func timelineDeriveEpisodeLabel(spans []model.SpanHeader, fallback string) string {
	// First check true root spans (ParentSpanID == "").
	for _, sp := range spans {
		if sp.ParentSpanID == "" {
			if lbl := timelineSpanNodeOrName(sp); lbl != "" {
				return lbl
			}
		}
	}

	// Next check episode-local root spans (parent not present in this episode).
	inEpisode := make(map[string]struct{}, len(spans))
	for _, sp := range spans {
		inEpisode[sp.SpanID] = struct{}{}
	}
	for _, sp := range spans {
		if _, parentHere := inEpisode[sp.ParentSpanID]; !parentHere {
			if lbl := timelineSpanNodeOrName(sp); lbl != "" {
				return lbl
			}
		}
	}

	// Fall back to most frequent non-empty WorkflowNode or Name (deterministic tie-break).
	counts := make(map[string]int)
	for _, sp := range spans {
		if lbl := timelineSpanNodeOrName(sp); lbl != "" {
			counts[lbl]++
		}
	}
	bestLabel := ""
	bestCount := 0
	for lbl, c := range counts {
		if c > bestCount || (c == bestCount && (bestLabel == "" || lbl < bestLabel)) {
			bestLabel = lbl
			bestCount = c
		}
	}
	if bestLabel != "" {
		return bestLabel
	}
	return fallback
}
