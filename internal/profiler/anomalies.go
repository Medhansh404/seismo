package profiler

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

// DetectAnomalies runs all 6 ADR-0003 deterministic anomaly detectors over a trace's spans
// and returns bookmarks sorted by severity (critical > high > medium > low), timestamp, then kind.
func DetectAnomalies(spans []model.SpanHeader, episodes []model.Episode, cfg Config) []model.AnomalyBookmark {
	if len(spans) == 0 {
		return nil
	}
	cfg = cfg.normalized()

	ordered := sortedSpansCopy(spans)
	var bookmarks []model.AnomalyBookmark

	if bm, ok := detectFirstRootError(ordered, episodes); ok {
		bookmarks = append(bookmarks, bm)
	}
	if bm, ok := detectLoopWindow(ordered, episodes, cfg); ok {
		bookmarks = append(bookmarks, bm)
	}
	if bm, ok := detectTokenCliff(ordered, episodes, cfg); ok {
		bookmarks = append(bookmarks, bm)
	}
	if bm, ok := detectP95Outlier(ordered, episodes, cfg); ok {
		bookmarks = append(bookmarks, bm)
	}
	if bm, ok := detectContextBloat(ordered, episodes, cfg); ok {
		bookmarks = append(bookmarks, bm)
	}
	if bm, ok := detectCacheMissSpike(ordered, episodes, cfg); ok {
		bookmarks = append(bookmarks, bm)
	}

	sort.Slice(bookmarks, func(i, j int) bool {
		ri := severityRank(bookmarks[i].Severity)
		rj := severityRank(bookmarks[j].Severity)
		if ri != rj {
			return ri < rj
		}
		if !bookmarks[i].Timestamp.Equal(bookmarks[j].Timestamp) {
			return bookmarks[i].Timestamp.Before(bookmarks[j].Timestamp)
		}
		if bookmarks[i].Kind != bookmarks[j].Kind {
			return bookmarks[i].Kind < bookmarks[j].Kind
		}
		return bookmarks[i].SpanID < bookmarks[j].SpanID
	})

	return bookmarks
}

// detectFirstRootError finds the earliest failing span with no earlier failing descendant
// in the parent-child tree, isolating the causal root failure before cascading parent wrappers.
func detectFirstRootError(spans []model.SpanHeader, episodes []model.Episode) (model.AnomalyBookmark, bool) {
	byID := make(map[string]int, len(spans))
	children := make(map[string][]int)
	for i, s := range spans {
		byID[s.SpanID] = i
	}
	for i, s := range spans {
		if s.ParentSpanID != "" {
			if _, ok := byID[s.ParentSpanID]; ok {
				children[s.ParentSpanID] = append(children[s.ParentSpanID], i)
			}
		}
	}

	// hasEarlierFailingDescendant returns true if span idx has any descendant with Status == Error
	// that started on or before span[idx].EndTime (capturing wrapped causal failures).
	hasEarlierFailingDescendant := func(rootIdx int) bool {
		parentEnd := spans[rootIdx].EndTime
		visited := make(map[int]bool)
		stack := append([]int(nil), children[spans[rootIdx].SpanID]...)
		for len(stack) > 0 {
			curr := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if visited[curr] {
				continue
			}
			visited[curr] = true
			cs := spans[curr]
			if cs.Status == model.SpanStatusError && !cs.StartTime.After(parentEnd) {
				return true
			}
			stack = append(stack, children[cs.SpanID]...)
		}
		return false
	}

	found := false
	var best model.SpanHeader
	for i, s := range spans {
		if s.Status != model.SpanStatusError {
			continue
		}
		if hasEarlierFailingDescendant(i) {
			continue
		}
		if !found ||
			s.StartTime.Before(best.StartTime) ||
			(s.StartTime.Equal(best.StartTime) && s.EndTime.Before(best.EndTime)) ||
			(s.StartTime.Equal(best.StartTime) && s.EndTime.Equal(best.EndTime) && s.SpanID < best.SpanID) {
			best = s
			found = true
		}
	}
	if !found {
		return model.AnomalyBookmark{}, false
	}

	summary := fmt.Sprintf("First root error in %s", best.Name)
	if best.ErrorSignature != "" {
		summary = fmt.Sprintf("First root error in %s: %s", best.Name, best.ErrorSignature)
	}

	return model.AnomalyBookmark{
		Kind:      model.AnomalyFirstRootError,
		SpanID:    best.SpanID,
		EpisodeID: episodeIDForTimestamp(best.StartTime, episodes),
		Timestamp: best.StartTime,
		Summary:   summary,
		Severity:  "critical",
	}, true
}

// detectLoopWindow slides a window of cfg.LoopWindowSize over non-wait spans to detect
// >= cfg.LoopMinRepetitions calls to the same node/name or a 2-step cycle.
func detectLoopWindow(spans []model.SpanHeader, episodes []model.Episode, cfg Config) (model.AnomalyBookmark, bool) {
	nonWait := make([]model.SpanHeader, 0, len(spans))
	labels := make([]string, 0, len(spans))
	for _, s := range spans {
		if s.Kind == model.SpanKindWait {
			continue
		}
		nonWait = append(nonWait, s)
		labels = append(labels, spanLabel(s))
	}
	n := len(nonWait)
	if n < cfg.LoopMinRepetitions {
		return model.AnomalyBookmark{}, false
	}

	winSize := cfg.LoopWindowSize
	if winSize > n {
		winSize = n
	}

	type loopCandidate struct {
		firstSpan model.SpanHeader
		pattern   string
		reps      int
		tokens    int64
		windowLen int
	}

	var best loopCandidate
	found := false

	consider := func(c loopCandidate) {
		if !found ||
			c.reps > best.reps ||
			(c.reps == best.reps && c.tokens > best.tokens) ||
			(c.reps == best.reps && c.tokens == best.tokens && c.firstSpan.StartTime.Before(best.firstSpan.StartTime)) {
			best = c
			found = true
		}
	}

	for start := 0; start <= n-winSize; start++ {
		end := start + winSize

		// 1-step repetition counts within the window.
		counts := make(map[string]int, winSize)
		firstIdx := make(map[string]int, winSize)
		tokSum := make(map[string]int64, winSize)
		for i := start; i < end; i++ {
			lbl := labels[i]
			if counts[lbl] == 0 {
				firstIdx[lbl] = i
			}
			counts[lbl]++
			tokSum[lbl] += nonWait[i].Tokens.Total()
		}
		for lbl, cnt := range counts {
			if cnt >= cfg.LoopMinRepetitions {
				consider(loopCandidate{
					firstSpan: nonWait[firstIdx[lbl]],
					pattern:   lbl,
					reps:      cnt,
					tokens:    tokSum[lbl],
					windowLen: winSize,
				})
			}
		}

		// 2-step cycle detection (A -> B repeated >= LoopMinRepetitions times with A != B).
		type pairKey struct{ a, b string }
		pairCounts := make(map[pairKey]int)
		pairFirst := make(map[pairKey]int)
		pairTokens := make(map[pairKey]int64)
		pairLastEnd := make(map[pairKey]int)
		for i := start; i+1 < end; i++ {
			a, b := labels[i], labels[i+1]
			if a == b {
				continue
			}
			pk := pairKey{a: a, b: b}
			if prevEnd, ok := pairLastEnd[pk]; ok && i < prevEnd {
				continue
			}
			if pairCounts[pk] == 0 {
				pairFirst[pk] = i
			}
			pairCounts[pk]++
			pairTokens[pk] += nonWait[i].Tokens.Total() + nonWait[i+1].Tokens.Total()
			pairLastEnd[pk] = i + 2
		}
		for pk, cnt := range pairCounts {
			if cnt >= cfg.LoopMinRepetitions {
				consider(loopCandidate{
					firstSpan: nonWait[pairFirst[pk]],
					pattern:   pk.a + " -> " + pk.b,
					reps:      cnt,
					tokens:    pairTokens[pk],
					windowLen: winSize,
				})
			}
		}
	}

	if !found {
		return model.AnomalyBookmark{}, false
	}

	return model.AnomalyBookmark{
		Kind:      model.AnomalyLoopWindow,
		SpanID:    best.firstSpan.SpanID,
		EpisodeID: episodeIDForTimestamp(best.firstSpan.StartTime, episodes),
		Timestamp: best.firstSpan.StartTime,
		Summary:   fmt.Sprintf("Loop detected on %s (%d repetitions in %d-span window, %d tokens)", best.pattern, best.reps, best.windowLen, best.tokens),
		Severity:  "high",
	}, true
}

// detectTokenCliff identifies the sharpest LLM token spike exceeding both
// cfg.TokenCliffMinTokens and cfg.TokenCliffMultiplier * medianLLMTokens.
func detectTokenCliff(spans []model.SpanHeader, episodes []model.Episode, cfg Config) (model.AnomalyBookmark, bool) {
	var llmSpans []model.SpanHeader
	var totals []float64
	for _, s := range spans {
		if s.Kind != model.SpanKindLLM {
			continue
		}
		tok := s.Tokens.Total()
		if tok <= 0 {
			continue
		}
		llmSpans = append(llmSpans, s)
		totals = append(totals, float64(tok))
	}
	if len(llmSpans) < 2 {
		return model.AnomalyBookmark{}, false
	}

	median := Percentile(totals, 50)
	if median <= 0 {
		return model.AnomalyBookmark{}, false
	}
	multThreshold := cfg.TokenCliffMultiplier * median

	found := false
	var best model.SpanHeader
	var bestRatio float64

	for _, s := range llmSpans {
		tok := s.Tokens.Total()
		if tok < cfg.TokenCliffMinTokens || float64(tok) < multThreshold {
			continue
		}
		ratio := float64(tok) / median
		if !found ||
			ratio > bestRatio ||
			(ratio == bestRatio && tok > best.Tokens.Total()) ||
			(ratio == bestRatio && tok == best.Tokens.Total() && s.StartTime.Before(best.StartTime)) {
			best = s
			bestRatio = ratio
			found = true
		}
	}
	if !found {
		return model.AnomalyBookmark{}, false
	}

	return model.AnomalyBookmark{
		Kind:      model.AnomalyTokenCliff,
		SpanID:    best.SpanID,
		EpisodeID: episodeIDForTimestamp(best.StartTime, episodes),
		Timestamp: best.StartTime,
		Summary:   fmt.Sprintf("Token cliff in %s: %d tokens (%.1fx median %.0f)", best.Name, best.Tokens.Total(), bestRatio, median),
		Severity:  "high",
	}, true
}

// detectP95Outlier finds the worst LLM or tool span latency or TTFT outlier.
func detectP95Outlier(spans []model.SpanHeader, episodes []model.Episode, cfg Config) (model.AnomalyBookmark, bool) {
	var candidates []model.SpanHeader
	var durations []float64
	var ttfts []float64

	for _, s := range spans {
		if s.Kind != model.SpanKindLLM && s.Kind != model.SpanKindTool {
			continue
		}
		candidates = append(candidates, s)
		durations = append(durations, durationMs(s))
		if s.TTFTMs > 0 {
			ttfts = append(ttfts, s.TTFTMs)
		}
	}
	if len(candidates) < 2 {
		return model.AnomalyBookmark{}, false
	}

	p95Ms := Percentile(durations, 95)
	durThreshold := math.Max(cfg.P95OutlierMultiplier*p95Ms, cfg.P95MinDurationMs)

	hasTTFT := len(ttfts) >= 2
	var p95TTFT, ttftThreshold float64
	if hasTTFT {
		p95TTFT = Percentile(ttfts, 95)
		ttftThreshold = math.Max(2.0*p95TTFT, 500.0)
	}

	found := false
	var best model.SpanHeader
	var bestScore float64
	var bestIsTTFT bool

	for _, s := range candidates {
		dMs := durationMs(s)
		durOutlier := dMs > durThreshold
		ttftOutlier := hasTTFT && s.TTFTMs > ttftThreshold
		if !durOutlier && !ttftOutlier {
			continue
		}

		durScore := 0.0
		if durOutlier && durThreshold > 0 {
			durScore = dMs / durThreshold
		}
		ttftScore := 0.0
		if ttftOutlier && ttftThreshold > 0 {
			ttftScore = s.TTFTMs / ttftThreshold
		}
		score := math.Max(durScore, ttftScore)
		isTTFT := ttftScore > durScore

		if !found ||
			score > bestScore ||
			(score == bestScore && dMs > durationMs(best)) ||
			(score == bestScore && dMs == durationMs(best) && s.StartTime.Before(best.StartTime)) {
			best = s
			bestScore = score
			bestIsTTFT = isTTFT
			found = true
		}
	}
	if !found {
		return model.AnomalyBookmark{}, false
	}

	var summary string
	if bestIsTTFT {
		summary = fmt.Sprintf("P95 TTFT outlier in %s: %.0fms TTFT (p95 %.0fms)", best.Name, best.TTFTMs, p95TTFT)
	} else {
		summary = fmt.Sprintf("P95 latency outlier in %s: %.0fms (p95 %.0fms)", best.Name, durationMs(best), p95Ms)
	}

	return model.AnomalyBookmark{
		Kind:      model.AnomalyP95Outlier,
		SpanID:    best.SpanID,
		EpisodeID: episodeIDForTimestamp(best.StartTime, episodes),
		Timestamp: best.StartTime,
		Summary:   summary,
		Severity:  "medium",
	}, true
}

// detectContextBloat detects episodes with >= cfg.ContextBloatMinTurns consecutive LLM spans
// whose input tokens grow monotonically (>= 75% non-decreasing steps) with peak >= 2000 and
// peak >= cfg.ContextBloatGrowthRatio * firstInput.
func detectContextBloat(spans []model.SpanHeader, episodes []model.Episode, cfg Config) (model.AnomalyBookmark, bool) {
	// Group LLM spans by episode preserving chronological order.
	var epOrder []string
	epSpans := make(map[string][]model.SpanHeader)
	for _, s := range spans {
		if s.Kind != model.SpanKindLLM {
			continue
		}
		if anomalyInputTokens(s.Tokens) <= 0 {
			continue
		}
		epID := ""
		if len(episodes) > 0 {
			epID = episodeIDForTimestamp(s.StartTime, episodes)
		}
		if _, exists := epSpans[epID]; !exists {
			epOrder = append(epOrder, epID)
		}
		epSpans[epID] = append(epSpans[epID], s)
	}

	found := false
	var bestSpan model.SpanHeader
	var bestEpID string
	var bestFirstInput int64
	var bestPeakInput int64
	var bestRatio float64
	var bestTurns int

	evalWindow := func(epID string, seq []model.SpanHeader, start, end int) {
		turns := end - start + 1
		if turns < cfg.ContextBloatMinTurns {
			return
		}
		firstIn := anomalyInputTokens(seq[start].Tokens)
		if firstIn <= 0 {
			return
		}
		nonDec := 0
		peakIn := firstIn
		peakIdx := start
		prevIn := firstIn
		for k := start + 1; k <= end; k++ {
			curIn := anomalyInputTokens(seq[k].Tokens)
			if curIn >= prevIn {
				nonDec++
			}
			if curIn > peakIn {
				peakIn = curIn
				peakIdx = k
			}
			prevIn = curIn
		}
		steps := turns - 1
		if float64(nonDec)/float64(steps) < 0.75 {
			return
		}
		if peakIn < 2000 {
			return
		}
		ratio := float64(peakIn) / float64(firstIn)
		if ratio < cfg.ContextBloatGrowthRatio {
			return
		}

		peakSpan := seq[peakIdx]
		if !found ||
			peakIn > bestPeakInput ||
			(peakIn == bestPeakInput && ratio > bestRatio) ||
			(peakIn == bestPeakInput && ratio == bestRatio && peakSpan.StartTime.Before(bestSpan.StartTime)) {
			found = true
			bestSpan = peakSpan
			bestEpID = epID
			bestFirstInput = firstIn
			bestPeakInput = peakIn
			bestRatio = ratio
			bestTurns = turns
		}
	}

	for _, epID := range epOrder {
		seq := epSpans[epID]
		m := len(seq)
		if m < cfg.ContextBloatMinTurns {
			continue
		}
		if m <= 512 {
			// Exact scan across all contiguous sub-sequences of length >= ContextBloatMinTurns.
			for i := 0; i <= m-cfg.ContextBloatMinTurns; i++ {
				firstIn := anomalyInputTokens(seq[i].Tokens)
				if firstIn <= 0 {
					continue
				}
				nonDec := 0
				peakIn := firstIn
				peakIdx := i
				prevIn := firstIn
				for j := i + 1; j < m; j++ {
					curIn := anomalyInputTokens(seq[j].Tokens)
					if curIn >= prevIn {
						nonDec++
					}
					if curIn > peakIn {
						peakIn = curIn
						peakIdx = j
					}
					prevIn = curIn
					turns := j - i + 1
					if turns < cfg.ContextBloatMinTurns {
						continue
					}
					if float64(nonDec)/float64(turns-1) < 0.75 || peakIn < 2000 {
						continue
					}
					ratio := float64(peakIn) / float64(firstIn)
					if ratio < cfg.ContextBloatGrowthRatio {
						continue
					}
					peakSpan := seq[peakIdx]
					if !found ||
						peakIn > bestPeakInput ||
						(peakIn == bestPeakInput && ratio > bestRatio) ||
						(peakIn == bestPeakInput && ratio == bestRatio && peakSpan.StartTime.Before(bestSpan.StartTime)) {
						found = true
						bestSpan = peakSpan
						bestEpID = epID
						bestFirstInput = firstIn
						bestPeakInput = peakIn
						bestRatio = ratio
						bestTurns = turns
					}
				}
			}
		} else {
			// For very long episodes, evaluate the full episode and multi-scale sliding windows.
			evalWindow(epID, seq, 0, m-1)
			for _, w := range []int{cfg.ContextBloatMinTurns, cfg.ContextBloatMinTurns * 2, cfg.ContextBloatMinTurns * 4} {
				if w > m {
					continue
				}
				for i := 0; i <= m-w; i++ {
					evalWindow(epID, seq, i, i+w-1)
				}
			}
		}
	}

	if !found {
		return model.AnomalyBookmark{}, false
	}

	return model.AnomalyBookmark{
		Kind:      model.AnomalyContextBloat,
		SpanID:    bestSpan.SpanID,
		EpisodeID: bestEpID,
		Timestamp: bestSpan.StartTime,
		Summary:   fmt.Sprintf("Context bloat in %s: input grew from %d to %d tokens (%.1fx over %d turns)", bestSpan.Name, bestFirstInput, bestPeakInput, bestRatio, bestTurns),
		Severity:  "high",
	}, true
}

// detectCacheMissSpike detects when LLM prompt cache hit ratio drops from >= cfg.CacheDropBaseline
// on an earlier qualifying span to <= cfg.CacheDropFloor on a later qualifying span.
func detectCacheMissSpike(spans []model.SpanHeader, episodes []model.Episode, cfg Config) (model.AnomalyBookmark, bool) {
	seenBaseline := false
	baselineRatio := 0.0

	for _, s := range spans {
		if s.Kind != model.SpanKindLLM {
			continue
		}
		if anomalyInputTokens(s.Tokens) < cfg.CacheMinInputTokens {
			continue
		}
		ratio := s.Tokens.CacheHitRatio()
		if ratio >= cfg.CacheDropBaseline {
			seenBaseline = true
			if ratio > baselineRatio {
				baselineRatio = ratio
			}
			continue
		}
		if seenBaseline && ratio <= cfg.CacheDropFloor {
			return model.AnomalyBookmark{
				Kind:      model.AnomalyCacheMissSpike,
				SpanID:    s.SpanID,
				EpisodeID: episodeIDForTimestamp(s.StartTime, episodes),
				Timestamp: s.StartTime,
				Summary:   fmt.Sprintf("Cache miss spike in %s: hit ratio dropped from %.0f%% to %.0f%%", s.Name, baselineRatio*100, ratio*100),
				Severity:  "medium",
			}, true
		}
	}

	return model.AnomalyBookmark{}, false
}

func episodeIDForTimestamp(ts time.Time, episodes []model.Episode) string {
	for _, ep := range episodes {
		if !ts.Before(ep.Start) && !ts.After(ep.End) {
			return ep.ID
		}
	}
	return ""
}

func spanLabel(s model.SpanHeader) string {
	if s.WorkflowNode != "" {
		return s.WorkflowNode
	}
	return s.Name
}

func anomalyInputTokens(t model.TokenUsage) int64 {
	if t.Input > 0 {
		return t.Input
	}
	return t.CachedInput + t.UncachedInput
}

func durationMs(s model.SpanHeader) float64 {
	return float64(s.Duration()) / float64(time.Millisecond)
}

func severityRank(sev string) int {
	switch sev {
	case "critical":
		return 0
	case "high":
		return 1
	case "medium":
		return 2
	case "low":
		return 3
	default:
		return 4
	}
}

func sortedSpansCopy(spans []model.SpanHeader) []model.SpanHeader {
	out := make([]model.SpanHeader, len(spans))
	copy(out, spans)
	sort.Slice(out, func(i, j int) bool {
		if !out[i].StartTime.Equal(out[j].StartTime) {
			return out[i].StartTime.Before(out[j].StartTime)
		}
		if !out[i].EndTime.Equal(out[j].EndTime) {
			return out[i].EndTime.Before(out[j].EndTime)
		}
		return out[i].SpanID < out[j].SpanID
	})
	return out
}
