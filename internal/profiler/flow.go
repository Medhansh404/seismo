package profiler

import (
	"sort"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

const (
	defaultFlowMaxNodes = 300
	hardFlowMaxNodes    = 1500
)

// FlowNode represents one chronological execution step (or folded repeat run) in the Context Flow Tree.
type FlowNode struct {
	ID            string           `json:"id"`
	SpanID        string           `json:"span_id"`
	ParentID      string           `json:"parent_id,omitempty"`
	Seq           int              `json:"seq"`
	Name          string           `json:"name"`
	Kind          model.SpanKind   `json:"kind"`
	Model         string           `json:"model,omitempty"`
	Depth         int              `json:"depth"`
	RepeatCount   int              `json:"repeat_count"`
	InputTokens   int64            `json:"input_tokens"`
	OutputTokens  int64            `json:"output_tokens"`
	ContextDelta  int64            `json:"context_delta"`
	CacheHitRatio float64          `json:"cache_hit_ratio"`
	DurationMs    float64          `json:"duration_ms"`
	CostUSD       float64          `json:"cost_usd"`
	Status        model.SpanStatus `json:"status"`
	ErrorCount    int              `json:"error_count"`
	EpisodeID     string           `json:"episode_id,omitempty"`
	StartOffsetMs float64          `json:"start_offset_ms"`
}

// FlowEdge connects parent->child ("spawn") or chronological sibling handoffs ("next").
type FlowEdge struct {
	From         string `json:"from"`
	To           string `json:"to"`
	Kind         string `json:"kind"`
	Seq          int    `json:"seq"`
	ContextDelta int64  `json:"context_delta"`
	IsError      bool   `json:"is_error"`
}

// ContextFlow is the chronological execution tree with optional consecutive leaf folding and truncation metadata.
type ContextFlow struct {
	Nodes       []FlowNode `json:"nodes"`
	Edges       []FlowEdge `json:"edges"`
	TotalSpans  int        `json:"total_spans"`
	FoldedSpans int        `json:"folded_spans"`
	Truncated   bool       `json:"truncated"`
}

// BuildContextFlow builds a chronological Context Flow Tree, optionally scoped to an episode and folding leaf repeats.
func BuildContextFlow(trace *Trace, episodeID string, episodes []model.Episode, foldRepeats bool, maxNodes int) ContextFlow {
	empty := ContextFlow{
		Nodes: []FlowNode{},
		Edges: []FlowEdge{},
	}
	if trace == nil || len(trace.Spans) == 0 {
		return empty
	}

	if maxNodes <= 0 {
		maxNodes = defaultFlowMaxNodes
	}
	if maxNodes > hardFlowMaxNodes {
		maxNodes = hardFlowMaxNodes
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
			return empty
		}
		inScope = make([]model.SpanHeader, 0, ep.SpanCount)
		for _, s := range trace.Spans {
			if !s.StartTime.Before(ep.Start) && !s.StartTime.After(ep.End) {
				inScope = append(inScope, s)
			}
		}
	} else {
		inScope = trace.Spans
	}

	if len(inScope) == 0 {
		return empty
	}

	// Only copy and sort if spans are not already chronologically ordered.
	if !spansChronological(inScope) {
		inScope = sortedSpansCopy(inScope)
	}

	n := len(inScope)
	byID := make(map[string]int, n)
	earliest := inScope[0].StartTime
	for i := range inScope {
		byID[inScope[i].SpanID] = i
		if inScope[i].StartTime.Before(earliest) {
			earliest = inScope[i].StartTime
		}
	}

	children := make([][]int, n)
	roots := make([]int, 0, 8)
	for i := range inScope {
		pID := inScope[i].ParentSpanID
		if pID != "" {
			if pIdx, ok := byID[pID]; ok && pIdx != i {
				children[pIdx] = append(children[pIdx], i)
				continue
			}
		}
		roots = append(roots, i)
	}

	b := &flowBuilder{
		spans:       inScope,
		children:    children,
		visited:     make([]bool, n),
		earliest:    earliest,
		episodeID:   episodeID,
		episodes:    episodes,
		foldRepeats: foldRepeats,
		maxNodes:    maxNodes,
		nodes:       make([]FlowNode, 0, minInt(n, maxNodes)),
		edges:       make([]FlowEdge, 0, minInt(n, maxNodes)*2),
	}

	b.walkSiblings(roots, "", 0)

	return ContextFlow{
		Nodes:       b.nodes,
		Edges:       b.edges,
		TotalSpans:  n,
		FoldedSpans: b.foldedSpans,
		Truncated:   b.truncated,
	}
}

type flowBuilder struct {
	spans        []model.SpanHeader
	children     [][]int
	visited      []bool
	earliest     time.Time
	episodeID    string
	episodes     []model.Episode
	foldRepeats  bool
	maxNodes     int
	nodes        []FlowNode
	edges        []FlowEdge
	seq          int
	foldedSpans  int
	truncated    bool
	prevLLMInput int64
	hasPrevLLM   bool
}

func (b *flowBuilder) walkSiblings(siblings []int, parentNodeID string, depth int) {
	prevSiblingID := ""
	for i := 0; i < len(siblings); {
		idx := siblings[i]
		if b.visited[idx] {
			i++
			continue
		}
		if len(b.nodes) >= b.maxNodes {
			b.truncated = true
			return
		}

		first := b.spans[idx]
		b.visited[idx] = true
		runEnd := i + 1

		// Fold consecutive identical leaf siblings when enabled.
		if b.foldRepeats && len(b.children[idx]) == 0 {
			for runEnd < len(siblings) {
				nextIdx := siblings[runEnd]
				if b.visited[nextIdx] || len(b.children[nextIdx]) > 0 {
					break
				}
				cand := b.spans[nextIdx]
				if cand.ParentSpanID != first.ParentSpanID || cand.Name != first.Name || cand.Kind != first.Kind {
					break
				}
				b.visited[nextIdx] = true
				runEnd++
			}
		}

		runLen := runEnd - i
		if runLen > 1 {
			b.foldedSpans += runLen - 1
		}

		node := b.buildNode(siblings[i:runEnd], parentNodeID, depth)
		b.nodes = append(b.nodes, node)

		if parentNodeID != "" {
			b.edges = append(b.edges, FlowEdge{
				From:         parentNodeID,
				To:           node.ID,
				Kind:         "spawn",
				Seq:          node.Seq,
				ContextDelta: node.ContextDelta,
				IsError:      node.Status == model.SpanStatusError,
			})
		}
		if prevSiblingID != "" {
			b.edges = append(b.edges, FlowEdge{
				From:         prevSiblingID,
				To:           node.ID,
				Kind:         "next",
				Seq:          node.Seq,
				ContextDelta: node.ContextDelta,
				IsError:      node.Status == model.SpanStatusError,
			})
		}
		prevSiblingID = node.ID

		if runLen == 1 && len(b.children[idx]) > 0 {
			b.walkSiblings(b.children[idx], node.ID, depth+1)
			if b.truncated {
				return
			}
		}

		i = runEnd
	}
}

func (b *flowBuilder) buildNode(run []int, parentNodeID string, depth int) FlowNode {
	first := b.spans[run[0]]
	repSpanID := first.SpanID
	modelName := first.Model
	status := first.Status

	var inTok, outTok, cachedTok int64
	var durMs, costUSD float64
	var errCount int
	foundErrSpan := false

	for _, idx := range run {
		s := b.spans[idx]
		inTok += effectiveInputTokens(s.Tokens)
		outTok += s.Tokens.Output
		cachedTok += s.Tokens.CachedInput
		durMs += durationMs(s)
		costUSD += s.CostUSD
		if modelName == "" && s.Model != "" {
			modelName = s.Model
		}
		if s.Status == model.SpanStatusError {
			errCount++
			if !foundErrSpan {
				repSpanID = s.SpanID
				foundErrSpan = true
			}
		}
	}
	if errCount > 0 {
		status = model.SpanStatusError
	}

	var cacheRatio float64
	if cachedTok > 0 && inTok > 0 {
		cacheRatio = float64(cachedTok) / float64(inTok)
		if cacheRatio > 1 {
			cacheRatio = 1
		}
	}

	var contextDelta int64
	if first.Kind == model.SpanKindLLM || first.Kind == model.SpanKindAgent {
		if b.hasPrevLLM && inTok > 0 {
			contextDelta = inTok - b.prevLLMInput
		}
		if inTok > 0 {
			b.prevLLMInput = inTok
			b.hasPrevLLM = true
		}
	}

	b.seq++
	epID := b.episodeID
	if epID == "" && len(b.episodes) > 0 {
		epID = lookupEpisodeID(b.episodes, first.StartTime)
	}

	return FlowNode{
		ID:            repSpanID,
		SpanID:        repSpanID,
		ParentID:      parentNodeID,
		Seq:           b.seq,
		Name:          first.Name,
		Kind:          first.Kind,
		Model:         modelName,
		Depth:         depth,
		RepeatCount:   len(run),
		InputTokens:   inTok,
		OutputTokens:  outTok,
		ContextDelta:  contextDelta,
		CacheHitRatio: cacheRatio,
		DurationMs:    durMs,
		CostUSD:       costUSD,
		Status:        status,
		ErrorCount:    errCount,
		EpisodeID:     epID,
		StartOffsetMs: float64(first.StartTime.Sub(b.earliest)) / float64(time.Millisecond),
	}
}

func effectiveInputTokens(t model.TokenUsage) int64 {
	if t.Input > 0 {
		return t.Input
	}
	if t.CachedInput > 0 || t.UncachedInput > 0 {
		return t.CachedInput + t.UncachedInput
	}
	return 0
}

func spansChronological(spans []model.SpanHeader) bool {
	for i := 1; i < len(spans); i++ {
		if spans[i].StartTime.Before(spans[i-1].StartTime) {
			return false
		}
	}
	return true
}

func lookupEpisodeID(episodes []model.Episode, ts time.Time) string {
	idx := sort.Search(len(episodes), func(i int) bool {
		return !episodes[i].End.Before(ts)
	})
	if idx < len(episodes) && !ts.Before(episodes[idx].Start) && !ts.After(episodes[idx].End) {
		return episodes[idx].ID
	}
	return ""
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
