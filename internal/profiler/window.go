package profiler

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/Medhansh404/seismo/internal/model"
)

const (
	DefaultWindowMaxSpans = 10
	HardWindowMaxSpans    = 25
	DefaultDescentDepth   = 3
	HardDescentDepth      = 6
)

// WindowOptions configures chronological span-window selection around an anchor or range.
type WindowOptions struct {
	SpanID   string
	ToSpanID string
	Before   int
	After    int
	MaxSpans int
}

// SpanWindow is a bounded chronological slice of span headers with sliding-window cursors.
type SpanWindow struct {
	Spans        []model.SpanHeader `json:"spans"`
	AnchorSpanID string             `json:"anchor_span_id"`
	ToSpanID     string             `json:"to_span_id,omitempty"`
	StartIndex   int                `json:"start_index"`
	EndIndex     int                `json:"end_index"`
	TotalMatched int                `json:"total_matched"`
	Truncated    bool               `json:"truncated"`
	NextSpanID   string             `json:"next_span_id,omitempty"`
	PrevSpanID   string             `json:"prev_span_id,omitempty"`
}

// DescendantCandidate pairs a descendant span header with its BFS depth from the anchor.
type DescendantCandidate struct {
	Span  model.SpanHeader `json:"span"`
	Depth int              `json:"depth"`
}

// SelectSpanWindow returns a bounded chronological window around opts.SpanID or opts.SpanID..opts.ToSpanID.
func SelectSpanWindow(trace *Trace, opts WindowOptions) (SpanWindow, error) {
	if trace == nil {
		return SpanWindow{}, errors.New("trace is nil")
	}
	if opts.SpanID == "" {
		return SpanWindow{}, errors.New("span_id is required")
	}
	if trace.byID == nil {
		return SpanWindow{}, fmt.Errorf("span %q not found", opts.SpanID)
	}

	anchorIdx, ok := trace.byID[opts.SpanID]
	if !ok || anchorIdx < 0 || anchorIdx >= len(trace.Spans) {
		return SpanWindow{}, fmt.Errorf("span %q not found", opts.SpanID)
	}

	lo, hi := anchorIdx, anchorIdx
	if opts.ToSpanID != "" {
		toIdx, ok := trace.byID[opts.ToSpanID]
		if !ok || toIdx < 0 || toIdx >= len(trace.Spans) {
			return SpanWindow{}, fmt.Errorf("to_span_id %q not found", opts.ToSpanID)
		}
		lo = min(anchorIdx, toIdx)
		hi = max(anchorIdx, toIdx)
	}

	before := max(0, opts.Before)
	after := max(0, opts.After)
	start := max(0, lo-before)
	end := min(len(trace.Spans)-1, hi+after)

	maxSpans := opts.MaxSpans
	if maxSpans <= 0 {
		maxSpans = DefaultWindowMaxSpans
	} else if maxSpans > HardWindowMaxSpans {
		maxSpans = HardWindowMaxSpans
	}

	totalMatched := end - start + 1
	truncated := false
	if totalMatched > maxSpans {
		end = start + maxSpans - 1
		truncated = true
	}

	var nextSpanID, prevSpanID string
	if end+1 < len(trace.Spans) {
		nextSpanID = trace.Spans[end+1].SpanID
	}
	if start > 0 {
		prevSpanID = trace.Spans[start-1].SpanID
	}

	spans := make([]model.SpanHeader, end-start+1)
	copy(spans, trace.Spans[start:end+1])

	return SpanWindow{
		Spans:        spans,
		AnchorSpanID: opts.SpanID,
		ToSpanID:     opts.ToSpanID,
		StartIndex:   start,
		EndIndex:     end,
		TotalMatched: totalMatched,
		Truncated:    truncated,
		NextSpanID:   nextSpanID,
		PrevSpanID:   prevSpanID,
	}, nil
}

// SelectLookaheadSpans selects adjacent spans outside win for async prefetching with forward priority.
func SelectLookaheadSpans(trace *Trace, win SpanWindow, count int) []model.SpanHeader {
	if trace == nil || len(trace.Spans) == 0 || count <= 0 {
		return nil
	}

	seen := make(map[string]struct{}, count+count/2)
	out := make([]model.SpanHeader, 0, count+count/2)

	fwdStart := max(0, win.EndIndex+1)
	for i := fwdStart; i < len(trace.Spans) && len(out) < count; i++ {
		sp := trace.Spans[i]
		if _, dup := seen[sp.SpanID]; dup {
			continue
		}
		seen[sp.SpanID] = struct{}{}
		out = append(out, sp)
	}

	backBudget := count / 2
	if rem := count - len(out); rem > backBudget {
		backBudget = rem
	}
	if backBudget > 0 {
		backStart := min(len(trace.Spans)-1, win.StartIndex-1)
		added := 0
		for i := backStart; i >= 0 && added < backBudget; i-- {
			sp := trace.Spans[i]
			if _, dup := seen[sp.SpanID]; dup {
				continue
			}
			seen[sp.SpanID] = struct{}{}
			out = append(out, sp)
			added++
		}
	}

	if len(out) == 0 {
		return nil
	}
	return out
}

// SelectDescendants performs bounded BFS from spanID and returns up to limit candidates ranked by priority tier.
func SelectDescendants(trace *Trace, spanID string, maxDepth int, limit int, exclude map[string]struct{}) []DescendantCandidate {
	if trace == nil || spanID == "" || maxDepth <= 0 || limit <= 0 || trace.children == nil {
		return nil
	}
	if maxDepth > HardDescentDepth {
		maxDepth = HardDescentDepth
	}

	type queueItem struct {
		id    string
		depth int
	}
	type rankedItem struct {
		idx   int
		depth int
	}

	visited := map[string]struct{}{spanID: {}}
	queue := []queueItem{{id: spanID, depth: 0}}
	var tiers [4][]rankedItem

	for head := 0; head < len(queue); head++ {
		cur := queue[head]
		if cur.depth >= maxDepth {
			continue
		}
		nextDepth := cur.depth + 1
		for _, childIdx := range trace.children[cur.id] {
			if childIdx < 0 || childIdx >= len(trace.Spans) {
				continue
			}
			child := trace.Spans[childIdx]
			if _, ok := visited[child.SpanID]; ok {
				continue
			}
			visited[child.SpanID] = struct{}{}
			if nextDepth < maxDepth {
				queue = append(queue, queueItem{id: child.SpanID, depth: nextDepth})
			}
			if _, skip := exclude[child.SpanID]; skip {
				continue
			}
			tier := descendantTier(child)
			tiers[tier] = append(tiers[tier], rankedItem{idx: childIdx, depth: nextDepth})
		}
	}

	total := len(tiers[0]) + len(tiers[1]) + len(tiers[2]) + len(tiers[3])
	if total == 0 {
		return nil
	}

	out := make([]DescendantCandidate, 0, min(limit, total))
	for i := range tiers {
		if len(out) >= limit {
			break
		}
		bucket := tiers[i]
		if len(bucket) == 0 {
			continue
		}
		// Sort by trace slice index to preserve chronological order within each tier.
		slices.SortFunc(bucket, func(a, b rankedItem) int {
			return cmp.Compare(a.idx, b.idx)
		})
		take := min(len(bucket), limit-len(out))
		for _, item := range bucket[:take] {
			out = append(out, DescendantCandidate{
				Span:  trace.Spans[item.idx],
				Depth: item.depth,
			})
		}
	}
	return out
}

func descendantTier(sp model.SpanHeader) int {
	hasPayload := sp.Payload.InputBytes > 0 || sp.Payload.OutputBytes > 0
	isErr := sp.Status == model.SpanStatusError
	switch {
	case isErr && hasPayload:
		return 0
	case hasPayload:
		return 1
	case isErr:
		return 2
	default:
		return 3
	}
}
