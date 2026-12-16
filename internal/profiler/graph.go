package profiler

import (
	"math"
	"sort"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

// BuildStateGraph compresses raw spans into a Zoom 1 directed state-transition graph.
// Transitions capture both parent -> first direct child (when labels differ) and
// sequential sibling transitions under the same parent.
func BuildStateGraph(spans []model.SpanHeader) []model.StateEdge {
	if len(spans) == 0 {
		return nil
	}

	ordered := sortedSpansCopy(spans)
	byID := make(map[string]int, len(ordered))
	for i, s := range ordered {
		byID[s.SpanID] = i
	}

	childrenByParent := make(map[string][]int)
	var parentOrder []string
	seenParent := make(map[string]bool)

	for i, s := range ordered {
		pKey := ""
		if s.ParentSpanID != "" {
			if _, ok := byID[s.ParentSpanID]; ok {
				pKey = s.ParentSpanID
			}
		}
		if !seenParent[pKey] {
			seenParent[pKey] = true
			parentOrder = append(parentOrder, pKey)
		}
		childrenByParent[pKey] = append(childrenByParent[pKey], i)
	}

	type edgeKey struct {
		from string
		to   string
	}
	type edgeAgg struct {
		count      int
		tokens     int64
		costUSD    float64
		errorCount int
		durations  []float64
	}

	edges := make(map[edgeKey]*edgeAgg)
	record := func(from, to string, target model.SpanHeader) {
		if from == "" || to == "" {
			return
		}
		k := edgeKey{from: from, to: to}
		agg, ok := edges[k]
		if !ok {
			agg = &edgeAgg{}
			edges[k] = agg
		}
		agg.count++
		agg.tokens += target.Tokens.Total()
		agg.costUSD += target.CostUSD
		if target.Status == model.SpanStatusError {
			agg.errorCount++
		}
		agg.durations = append(agg.durations, durationMs(target))
	}

	for _, pKey := range parentOrder {
		kids := childrenByParent[pKey]
		if len(kids) == 0 {
			continue
		}
		// (a) parent -> first direct child when labels differ.
		if pKey != "" {
			parent := ordered[byID[pKey]]
			firstChild := ordered[kids[0]]
			pLabel := spanLabel(parent)
			cLabel := spanLabel(firstChild)
			if pLabel != cLabel {
				record(pLabel, cLabel, firstChild)
			}
		}
		// (b) sequential sibling spans under the same parent.
		for i := 1; i < len(kids); i++ {
			prev := ordered[kids[i-1]]
			curr := ordered[kids[i]]
			record(spanLabel(prev), spanLabel(curr), curr)
		}
	}

	if len(edges) == 0 {
		return nil
	}

	out := make([]model.StateEdge, 0, len(edges))
	for k, agg := range edges {
		out = append(out, model.StateEdge{
			From:          k.from,
			To:            k.to,
			Count:         agg.count,
			TotalTokens:   agg.tokens,
			TotalCostUSD:  agg.costUSD,
			ErrorCount:    agg.errorCount,
			P95DurationMs: Percentile(agg.durations, 95),
		})
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].TotalTokens != out[j].TotalTokens {
			return out[i].TotalTokens > out[j].TotalTokens
		}
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		if out[i].From != out[j].From {
			return out[i].From < out[j].From
		}
		return out[i].To < out[j].To
	})

	return out
}

// ComputeCriticalPath computes the wall-time critical path through the span hierarchy.
// For each root, it recursively selects the child chain maximizing cumulative duration/end time.
func ComputeCriticalPath(trace *Trace) CriticalPath {
	if trace == nil || len(trace.Spans) == 0 {
		return CriticalPath{}
	}

	// Identify root spans (no parent or parent missing from trace).
	var roots []model.SpanHeader
	for _, s := range trace.Spans {
		if s.ParentSpanID == "" {
			roots = append(roots, s)
			continue
		}
		if _, ok := trace.SpanByID(s.ParentSpanID); !ok {
			roots = append(roots, s)
		}
	}
	if len(roots) == 0 {
		roots = append(roots, trace.Spans[0])
	}

	type chainResult struct {
		steps      []CriticalPathStep
		durationMs float64
		maxEnd     time.Time
		startTime  time.Time
		rootID     string
	}

	var buildChain func(s model.SpanHeader, visited map[string]bool) chainResult
	buildChain = func(s model.SpanHeader, visited map[string]bool) chainResult {
		visited[s.SpanID] = true
		defer delete(visited, s.SpanID)

		kids := trace.Children(s.SpanID)
		durMs := durationMs(s)
		unionKidsMs := mergedChildrenDurationMs(s, kids)
		selfMs := math.Max(0, durMs-unionKidsMs)

		step := CriticalPathStep{
			SpanID:     s.SpanID,
			Name:       s.Name,
			Kind:       s.Kind,
			DurationMs: durMs,
			SelfMs:     selfMs,
			Tokens:     s.Tokens.Total(),
			CostUSD:    s.CostUSD,
		}

		var bestChild chainResult
		hasChild := false
		for _, k := range kids {
			if visited[k.SpanID] {
				continue
			}
			cand := buildChain(k, visited)
			if !hasChild ||
				cand.durationMs > bestChild.durationMs ||
				(cand.durationMs == bestChild.durationMs && cand.maxEnd.After(bestChild.maxEnd)) ||
				(cand.durationMs == bestChild.durationMs && cand.maxEnd.Equal(bestChild.maxEnd) && cand.rootID < bestChild.rootID) {
				bestChild = cand
				hasChild = true
			}
		}

		steps := make([]CriticalPathStep, 0, 1+len(bestChild.steps))
		steps = append(steps, step)
		maxEnd := s.EndTime
		effectiveDur := durMs
		if hasChild {
			steps = append(steps, bestChild.steps...)
			if bestChild.maxEnd.After(maxEnd) {
				maxEnd = bestChild.maxEnd
			}
			if bestChild.durationMs > effectiveDur {
				effectiveDur = bestChild.durationMs
			}
		}

		return chainResult{
			steps:      steps,
			durationMs: effectiveDur,
			maxEnd:     maxEnd,
			startTime:  s.StartTime,
			rootID:     s.SpanID,
		}
	}

	var best chainResult
	for i, r := range roots {
		visited := make(map[string]bool)
		cand := buildChain(r, visited)
		if i == 0 ||
			cand.durationMs > best.durationMs ||
			(cand.durationMs == best.durationMs && cand.maxEnd.After(best.maxEnd)) ||
			(cand.durationMs == best.durationMs && cand.maxEnd.Equal(best.maxEnd) && cand.rootID < best.rootID) {
			best = cand
		}
	}

	return CriticalPath{
		TotalDurationMs: best.durationMs,
		Steps:           best.steps,
	}
}

// BuildFlamegraph builds a Zoom 2 dual-currency flamegraph carrying both time and token/cost rollups.
// When episodeID is non-empty, spans are filtered to that episode's [Start, End] window.
func BuildFlamegraph(trace *Trace, episodeID string, episodes []model.Episode) []FlameNode {
	if trace == nil || len(trace.Spans) == 0 {
		return nil
	}

	var inScope []model.SpanHeader
	if episodeID != "" {
		var ep model.Episode
		found := false
		for _, e := range episodes {
			if e.ID == episodeID {
				ep = e
				found = true
				break
			}
		}
		if !found {
			return nil
		}
		for _, s := range trace.Spans {
			if !s.StartTime.Before(ep.Start) && !s.StartTime.After(ep.End) {
				inScope = append(inScope, s)
			}
		}
	} else {
		inScope = trace.Spans
	}

	if len(inScope) == 0 {
		return nil
	}

	byID := make(map[string]model.SpanHeader, len(inScope))
	children := make(map[string][]model.SpanHeader)
	earliest := inScope[0].StartTime
	for _, s := range inScope {
		byID[s.SpanID] = s
		if s.StartTime.Before(earliest) {
			earliest = s.StartTime
		}
	}
	for _, s := range inScope {
		if s.ParentSpanID != "" {
			if _, ok := byID[s.ParentSpanID]; ok {
				children[s.ParentSpanID] = append(children[s.ParentSpanID], s)
			}
		}
	}

	depthMemo := make(map[string]int, len(inScope))
	var computeDepth func(id string, visiting map[string]bool) int
	computeDepth = func(id string, visiting map[string]bool) int {
		if d, ok := depthMemo[id]; ok {
			return d
		}
		s := byID[id]
		if s.ParentSpanID == "" {
			depthMemo[id] = 0
			return 0
		}
		if _, ok := byID[s.ParentSpanID]; !ok || visiting[s.ParentSpanID] {
			depthMemo[id] = 0
			return 0
		}
		visiting[id] = true
		d := 1 + computeDepth(s.ParentSpanID, visiting)
		delete(visiting, id)
		depthMemo[id] = d
		return d
	}

	// Bottom-up token and cost rollup so parent containers without direct token counts
	// still reflect their subtree's token/cost currency in the flamegraph.
	totalTokensMemo := make(map[string]int64, len(inScope))
	var computeTotalTokens func(id string, visiting map[string]bool) int64
	computeTotalTokens = func(id string, visiting map[string]bool) int64 {
		if v, ok := totalTokensMemo[id]; ok {
			return v
		}
		s := byID[id]
		visiting[id] = true
		var childSum int64
		for _, k := range children[id] {
			if visiting[k.SpanID] {
				continue
			}
			childSum += computeTotalTokens(k.SpanID, visiting)
		}
		delete(visiting, id)
		own := s.Tokens.Total()
		total := own
		if childSum > total {
			total = childSum
		}
		totalTokensMemo[id] = total
		return total
	}

	costMemo := make(map[string]float64, len(inScope))
	var computeTotalCost func(id string, visiting map[string]bool) float64
	computeTotalCost = func(id string, visiting map[string]bool) float64 {
		if v, ok := costMemo[id]; ok {
			return v
		}
		s := byID[id]
		visiting[id] = true
		var childSum float64
		for _, k := range children[id] {
			if visiting[k.SpanID] {
				continue
			}
			childSum += computeTotalCost(k.SpanID, visiting)
		}
		delete(visiting, id)
		total := s.CostUSD
		if childSum > total {
			total = childSum
		}
		costMemo[id] = total
		return total
	}

	nodes := make([]FlameNode, 0, len(inScope))
	for _, s := range inScope {
		kids := children[s.SpanID]
		durMs := durationMs(s)
		unionKidsMs := mergedChildrenDurationMs(s, kids)
		selfDurMs := math.Max(0, durMs-unionKidsMs)

		totalTok := computeTotalTokens(s.SpanID, make(map[string]bool))
		var directKidsTok int64
		for _, k := range kids {
			directKidsTok += computeTotalTokens(k.SpanID, make(map[string]bool))
		}
		selfTok := s.Tokens.Total() - directKidsTok
		if selfTok < 0 {
			selfTok = 0
		}

		startOffsetMs := float64(s.StartTime.Sub(earliest)) / float64(time.Millisecond)
		nodes = append(nodes, FlameNode{
			SpanID:         s.SpanID,
			ParentSpanID:   s.ParentSpanID,
			Name:           s.Name,
			Kind:           s.Kind,
			Depth:          computeDepth(s.SpanID, make(map[string]bool)),
			StartOffsetMs:  startOffsetMs,
			DurationMs:     durMs,
			SelfDurationMs: selfDurMs,
			TotalTokens:    totalTok,
			SelfTokens:     selfTok,
			CostUSD:        computeTotalCost(s.SpanID, make(map[string]bool)),
			Status:         s.Status,
		})
	}

	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].StartOffsetMs != nodes[j].StartOffsetMs {
			return nodes[i].StartOffsetMs < nodes[j].StartOffsetMs
		}
		if nodes[i].Depth != nodes[j].Depth {
			return nodes[i].Depth < nodes[j].Depth
		}
		return nodes[i].SpanID < nodes[j].SpanID
	})

	return nodes
}

type spanTimeWindow struct {
	start time.Time
	end   time.Time
}

// mergedChildrenDurationMs computes the union duration (in ms) of direct child spans
// clamped to the parent's [StartTime, EndTime] interval.
func mergedChildrenDurationMs(parent model.SpanHeader, children []model.SpanHeader) float64 {
	if len(children) == 0 || parent.Duration() <= 0 {
		return 0
	}
	intervals := make([]spanTimeWindow, 0, len(children))
	for _, c := range children {
		st := c.StartTime
		en := c.EndTime
		if st.Before(parent.StartTime) {
			st = parent.StartTime
		}
		if en.After(parent.EndTime) {
			en = parent.EndTime
		}
		if en.After(st) {
			intervals = append(intervals, spanTimeWindow{start: st, end: en})
		}
	}
	if len(intervals) == 0 {
		return 0
	}
	sort.Slice(intervals, func(i, j int) bool {
		if !intervals[i].start.Equal(intervals[j].start) {
			return intervals[i].start.Before(intervals[j].start)
		}
		return intervals[i].end.Before(intervals[j].end)
	})

	var total time.Duration
	curStart := intervals[0].start
	curEnd := intervals[0].end
	for _, iv := range intervals[1:] {
		if !iv.start.After(curEnd) {
			if iv.end.After(curEnd) {
				curEnd = iv.end
			}
		} else {
			total += curEnd.Sub(curStart)
			curStart = iv.start
			curEnd = iv.end
		}
	}
	total += curEnd.Sub(curStart)
	return float64(total) / float64(time.Millisecond)
}
