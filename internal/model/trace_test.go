package model

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

func TestTokenUsageTotal(t *testing.T) {
	tests := []struct {
		name  string
		usage TokenUsage
		want  int64
	}{
		{
			name:  "zero usage",
			usage: TokenUsage{},
			want:  0,
		},
		{
			name: "input output reasoning",
			usage: TokenUsage{
				Input:     1200,
				Output:    300,
				Reasoning: 500,
			},
			want: 2000,
		},
		{
			name: "input with cached breakdown does not double count",
			usage: TokenUsage{
				Input:         1000,
				Output:        250,
				CachedInput:   600,
				UncachedInput: 400,
			},
			want: 1250,
		},
		{
			name: "fallback to cached plus uncached when input is zero",
			usage: TokenUsage{
				Output:        100,
				CachedInput:   700,
				UncachedInput: 300,
			},
			want: 1100,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.usage.Total(); got != tc.want {
				t.Fatalf("Total() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestTokenUsageCacheHitRatio(t *testing.T) {
	tests := []struct {
		name  string
		usage TokenUsage
		want  float64
	}{
		{
			name:  "zero division safe",
			usage: TokenUsage{},
			want:  0,
		},
		{
			name: "zero cached input",
			usage: TokenUsage{
				Input:         1000,
				UncachedInput: 1000,
			},
			want: 0,
		},
		{
			name: "partial cache hit using input denominator",
			usage: TokenUsage{
				Input:         1000,
				CachedInput:   750,
				UncachedInput: 250,
			},
			want: 0.75,
		},
		{
			name: "partial cache hit using cached plus uncached fallback",
			usage: TokenUsage{
				CachedInput:   200,
				UncachedInput: 800,
			},
			want: 0.2,
		},
		{
			name: "clamped to 1.0 when cached exceeds input",
			usage: TokenUsage{
				Input:       100,
				CachedInput: 150,
			},
			want: 1.0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.usage.CacheHitRatio()
			if math.IsNaN(got) || math.IsInf(got, 0) {
				t.Fatalf("CacheHitRatio() returned non-finite value: %v", got)
			}
			if math.Abs(got-tc.want) > 1e-9 {
				t.Fatalf("CacheHitRatio() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSpanHeaderDuration(t *testing.T) {
	base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		span SpanHeader
		want time.Duration
	}{
		{
			name: "valid positive duration",
			span: SpanHeader{
				StartTime: base,
				EndTime:   base.Add(1500 * time.Millisecond),
			},
			want: 1500 * time.Millisecond,
		},
		{
			name: "zero duration when equal",
			span: SpanHeader{
				StartTime: base,
				EndTime:   base,
			},
			want: 0,
		},
		{
			name: "inverted timestamps return zero",
			span: SpanHeader{
				StartTime: base.Add(2 * time.Second),
				EndTime:   base,
			},
			want: 0,
		},
		{
			name: "missing start time returns zero",
			span: SpanHeader{
				EndTime: base,
			},
			want: 0,
		},
		{
			name: "missing end time returns zero",
			span: SpanHeader{
				StartTime: base,
			},
			want: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.span.Duration(); got != tc.want {
				t.Fatalf("Duration() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSpanHeaderValidate(t *testing.T) {
	base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	validSpan := func() SpanHeader {
		return SpanHeader{
			SpanID:    "span-1",
			TraceID:   "trace-1",
			Name:      "llm.generate",
			Kind:      SpanKindLLM,
			StartTime: base,
			EndTime:   base.Add(500 * time.Millisecond),
			TTFTMs:    120.5,
			Tokens: TokenUsage{
				Input:         1000,
				Output:        200,
				CachedInput:   600,
				UncachedInput: 400,
			},
			CostUSD: 0.012,
			Status:  SpanStatusOK,
		}
	}

	tests := []struct {
		name    string
		mutate  func(*SpanHeader)
		wantErr bool
	}{
		{
			name:    "valid span",
			mutate:  func(_ *SpanHeader) {},
			wantErr: false,
		},
		{
			name:    "missing span_id",
			mutate:  func(s *SpanHeader) { s.SpanID = "" },
			wantErr: true,
		},
		{
			name:    "missing trace_id",
			mutate:  func(s *SpanHeader) { s.TraceID = "" },
			wantErr: true,
		},
		{
			name:    "missing start_time",
			mutate:  func(s *SpanHeader) { s.StartTime = time.Time{} },
			wantErr: true,
		},
		{
			name:    "missing end_time",
			mutate:  func(s *SpanHeader) { s.EndTime = time.Time{} },
			wantErr: true,
		},
		{
			name:    "inverted timestamps",
			mutate:  func(s *SpanHeader) { s.EndTime = s.StartTime.Add(-time.Second) },
			wantErr: true,
		},
		{
			name:    "negative cost",
			mutate:  func(s *SpanHeader) { s.CostUSD = -0.01 },
			wantErr: true,
		},
		{
			name:    "negative ttft",
			mutate:  func(s *SpanHeader) { s.TTFTMs = -1 },
			wantErr: true,
		},
		{
			name:    "negative input tokens",
			mutate:  func(s *SpanHeader) { s.Tokens.Input = -10 },
			wantErr: true,
		},
		{
			name:    "negative output tokens",
			mutate:  func(s *SpanHeader) { s.Tokens.Output = -1 },
			wantErr: true,
		},
		{
			name:    "negative reasoning tokens",
			mutate:  func(s *SpanHeader) { s.Tokens.Reasoning = -5 },
			wantErr: true,
		},
		{
			name:    "negative cached input tokens",
			mutate:  func(s *SpanHeader) { s.Tokens.CachedInput = -2 },
			wantErr: true,
		},
		{
			name:    "negative uncached input tokens",
			mutate:  func(s *SpanHeader) { s.Tokens.UncachedInput = -3 },
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			span := validSpan()
			tc.mutate(&span)
			err := span.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestTraceSummaryJSONRoundTrip(t *testing.T) {
	t0 := time.Date(2026, 5, 1, 8, 0, 0, 0, time.UTC)
	t1 := t0.Add(2 * time.Minute)
	t2 := t0.Add(6 * time.Hour)
	t3 := t2.Add(3 * time.Minute)

	orig := TraceSummary{
		TraceID:        "trace-long-horizon-001",
		Source:         "langfuse",
		WorkflowShape:  WorkflowShapeDynamicAgent,
		WallDuration:   t3.Sub(t0),
		ActiveDuration: 5 * time.Minute,
		IdleGaps: []IdleGap{
			{
				Start:    t1,
				End:      t2,
				Duration: t2.Sub(t1),
				Reason:   "awaiting_human_approval",
			},
		},
		SpanCount: 412,
		Tokens: TokenUsage{
			Input:         185000,
			Output:        14200,
			Reasoning:     9800,
			CachedInput:   120000,
			UncachedInput: 65000,
		},
		CostUSD:    1.482,
		ErrorCount: 3,
		Episodes: []Episode{
			{
				ID:             "ep-0",
				Index:          0,
				Label:          "initial_research",
				Start:          t0,
				End:            t1,
				ActiveDuration: 2 * time.Minute,
				SpanCount:      180,
				Tokens:         TokenUsage{Input: 75000, Output: 6200},
				CostUSD:        0.58,
				ErrorCount:     0,
			},
			{
				ID:             "ep-1",
				Index:          1,
				Label:          "retry_loop_and_patch",
				Start:          t2,
				End:            t3,
				ActiveDuration: 3 * time.Minute,
				SpanCount:      232,
				Tokens:         TokenUsage{Input: 110000, Output: 8000, Reasoning: 9800},
				CostUSD:        0.902,
				ErrorCount:     3,
			},
		},
		Anomalies: []AnomalyBookmark{
			{
				Kind:      AnomalyLoopWindow,
				SpanID:    "span-288",
				EpisodeID: "ep-1",
				Timestamp: t2.Add(45 * time.Second),
				Summary:   "repeated search_repo -> parse_diff cycle (14 iterations)",
				Severity:  "high",
			},
			{
				Kind:      AnomalyFirstRootError,
				SpanID:    "span-290",
				EpisodeID: "ep-1",
				Timestamp: t2.Add(52 * time.Second),
				Summary:   "tool execution failed: exit status 1",
				Severity:  "critical",
			},
		},
	}

	raw, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("json.Marshal() failed: %v", err)
	}

	var decoded TraceSummary
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal() failed: %v", err)
	}

	if decoded.TraceID != orig.TraceID || decoded.Source != orig.Source {
		t.Fatalf("basic fields mismatch: got %+v, want %+v", decoded, orig)
	}
	if decoded.WorkflowShape != orig.WorkflowShape {
		t.Fatalf("WorkflowShape = %q, want %q", decoded.WorkflowShape, orig.WorkflowShape)
	}
	if decoded.WallDuration != orig.WallDuration || decoded.ActiveDuration != orig.ActiveDuration {
		t.Fatalf("durations mismatch: wall=%v active=%v", decoded.WallDuration, decoded.ActiveDuration)
	}
	if decoded.Tokens != orig.Tokens || decoded.SpanCount != orig.SpanCount || decoded.ErrorCount != orig.ErrorCount {
		t.Fatalf("aggregates mismatch: got %+v", decoded)
	}
	if len(decoded.IdleGaps) != 1 || decoded.IdleGaps[0].Reason != "awaiting_human_approval" {
		t.Fatalf("IdleGaps mismatch: got %+v", decoded.IdleGaps)
	}
	if len(decoded.Episodes) != 2 || decoded.Episodes[1].ID != "ep-1" {
		t.Fatalf("Episodes mismatch: got %+v", decoded.Episodes)
	}
	if len(decoded.Anomalies) != 2 || decoded.Anomalies[0].Kind != AnomalyLoopWindow {
		t.Fatalf("Anomalies mismatch: got %+v", decoded.Anomalies)
	}
}
