package profiler

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func sqlTestTrace() *Trace {
	base := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	spans := []model.SpanHeader{
		{
			SpanID:         "sp-1",
			TraceID:        "tr-1",
			Name:           "plan.step",
			Kind:           model.SpanKindLLM,
			Model:          "claude-3-7-sonnet",
			Provider:       "anthropic",
			WorkflowNode:   "planner",
			Status:         model.SpanStatusOK,
			StartTime:      base,
			EndTime:        base.Add(250 * time.Millisecond),
			TTFTMs:         45.5,
			Tokens:         model.TokenUsage{Input: 1000, Output: 200, Reasoning: 50, CachedInput: 600},
			CostUSD:        0.015,
			ErrorSignature: "",
		},
		{
			SpanID:         "sp-2",
			TraceID:        "tr-1",
			ParentSpanID:   "sp-1",
			Name:           "tool.search",
			Kind:           model.SpanKindTool,
			Model:          "",
			Provider:       "local",
			WorkflowNode:   "retriever",
			Status:         model.SpanStatusError,
			ErrorSignature: "HTTP_429_RATE_LIMIT",
			StartTime:      base.Add(300 * time.Millisecond),
			EndTime:        base.Add(800 * time.Millisecond),
			TTFTMs:         0,
			Tokens:         model.TokenUsage{Input: 0, Output: 0},
			CostUSD:        0.0,
		},
		{
			SpanID:       "sp-3",
			TraceID:      "tr-1",
			ParentSpanID: "sp-1",
			Name:         "synth.answer",
			Kind:         model.SpanKindLLM,
			Model:        "claude-3-7-sonnet",
			Provider:     "anthropic",
			WorkflowNode: "synthesizer",
			Status:       model.SpanStatusOK,
			StartTime:    base.Add(900 * time.Millisecond),
			EndTime:      base.Add(2100 * time.Millisecond),
			TTFTMs:       120.0,
			Tokens:       model.TokenUsage{Input: 2000, Output: 400, Reasoning: 100, CachedInput: 1000},
			CostUSD:      0.045,
		},
		{
			SpanID:         "sp-4",
			TraceID:        "tr-1",
			ParentSpanID:   "sp-1",
			Name:           "verify.check",
			Kind:           model.SpanKindLLM,
			Model:          "gpt-4o-mini",
			Provider:       "openai",
			WorkflowNode:   "verifier",
			Status:         model.SpanStatusError,
			ErrorSignature: "TIMEOUT_DELETE_RETRY",
			StartTime:      base.Add(2200 * time.Millisecond),
			EndTime:        base.Add(2500 * time.Millisecond),
			TTFTMs:         30.0,
			Tokens:         model.TokenUsage{Input: 500, Output: 100, CachedInput: 0},
			CostUSD:        0.005,
		},
	}
	return &Trace{TraceID: "tr-1", Source: "test", Spans: spans}
}

func TestQuerySpans_SelectStarAndProjection(t *testing.T) {
	tr := sqlTestTrace()

	res, err := QuerySpans(tr, "SELECT * FROM spans;", 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(res.Columns) != 21 {
		t.Fatalf("expected 21 columns, got %d: %v", len(res.Columns), res.Columns)
	}
	if res.RowCount != 4 || len(res.Rows) != 4 || res.Truncated {
		t.Fatalf("unexpected row count/truncated: count=%d len=%d trunc=%v", res.RowCount, len(res.Rows), res.Truncated)
	}
	if res.Rows[0][0] != "sp-1" || res.Rows[0][10] != float64(250) || res.Rows[0][16] != int64(1250) {
		t.Fatalf("unexpected first row values: %v", res.Rows[0])
	}

	proj, err := QuerySpans(tr, "select span_id AS id, total_tokens, cache_hit_ratio AS chr from spans WHERE span_id = 'sp-1'", 10)
	if err != nil {
		t.Fatalf("projection error: %v", err)
	}
	if len(proj.Columns) != 3 || proj.Columns[0] != "id" || proj.Columns[1] != "total_tokens" || proj.Columns[2] != "chr" {
		t.Fatalf("unexpected columns: %v", proj.Columns)
	}
	if proj.RowCount != 1 {
		t.Fatalf("expected 1 row, got %d", proj.RowCount)
	}
	if proj.Rows[0][0] != "sp-1" || proj.Rows[0][1] != int64(1250) || math.Abs(proj.Rows[0][2].(float64)-0.6) > 1e-9 {
		t.Fatalf("unexpected projected row: %v", proj.Rows[0])
	}
}

func TestQuerySpans_WhereOperators(t *testing.T) {
	tr := sqlTestTrace()

	tests := []struct {
		name    string
		query   string
		wantIDs []string
	}{
		{
			name:    "equality and greater-than",
			query:   "SELECT span_id FROM spans WHERE kind = 'llm' AND total_tokens > 1000",
			wantIDs: []string{"sp-1", "sp-3"},
		},
		{
			name:    "not-equal and lte",
			query:   "SELECT span_id FROM spans WHERE status != 'ok' AND duration_ms <= 400",
			wantIDs: []string{"sp-4"},
		},
		{
			name:    "diamond not-equal",
			query:   "SELECT span_id FROM spans WHERE kind <> 'llm'",
			wantIDs: []string{"sp-2"},
		},
		{
			name:    "like percent case-insensitive",
			query:   "SELECT span_id FROM spans WHERE error_signature LIKE '%rate_limit%'",
			wantIDs: []string{"sp-2"},
		},
		{
			name:    "like underscore wildcard",
			query:   "SELECT span_id FROM spans WHERE span_id LIKE 'sp-_'",
			wantIDs: []string{"sp-1", "sp-2", "sp-3", "sp-4"},
		},
		{
			name:    "or precedence with and",
			query:   "SELECT span_id FROM spans WHERE provider = 'openai' OR kind = 'tool' AND status = 'error'",
			wantIDs: []string{"sp-2", "sp-4"},
		},
		{
			name:    "mutating keyword inside string literal allowed",
			query:   "SELECT span_id FROM spans WHERE error_signature LIKE '%delete%'",
			wantIDs: []string{"sp-4"},
		},
		{
			name:    "semicolon inside string literal allowed",
			query:   "SELECT span_id FROM spans WHERE name = 'a;b'",
			wantIDs: []string{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res, err := QuerySpans(tr, tc.query, 50)
			if err != nil {
				t.Fatalf("query failed: %v", err)
			}
			got := make([]string, len(res.Rows))
			for i, r := range res.Rows {
				got[i] = r[0].(string)
			}
			if strings.Join(got, ",") != strings.Join(tc.wantIDs, ",") {
				t.Fatalf("got %v, want %v", got, tc.wantIDs)
			}
		})
	}
}

func TestQuerySpans_GroupByAggregatesAndOrderLimit(t *testing.T) {
	tr := sqlTestTrace()

	q := `SELECT model, COUNT(*) AS n, COUNT(error_signature) AS errs, SUM(total_tokens) AS tok_sum,
		AVG(duration_ms) AS avg_ms, MIN(cost_usd) AS min_cost, MAX(cost_usd) AS max_cost
		FROM spans
		WHERE kind = 'llm'
		GROUP BY model
		ORDER BY tok_sum DESC
		LIMIT 2`
	res, err := QuerySpans(tr, q, 100)
	if err != nil {
		t.Fatalf("grouped query failed: %v", err)
	}
	if res.RowCount != 2 || res.Truncated {
		t.Fatalf("expected 2 non-truncated rows, got count=%d trunc=%v", res.RowCount, res.Truncated)
	}

	r0 := res.Rows[0]
	if r0[0] != "claude-3-7-sonnet" || r0[1] != int64(2) || r0[2] != int64(0) || r0[3] != int64(3750) {
		t.Fatalf("unexpected sonnet group: %v", r0)
	}
	if math.Abs(r0[4].(float64)-725.0) > 1e-9 || math.Abs(r0[5].(float64)-0.015) > 1e-9 || math.Abs(r0[6].(float64)-0.045) > 1e-9 {
		t.Fatalf("unexpected sonnet stats: %v", r0)
	}

	r1 := res.Rows[1]
	if r1[0] != "gpt-4o-mini" || r1[1] != int64(1) || r1[2] != int64(1) || r1[3] != int64(600) {
		t.Fatalf("unexpected mini group: %v", r1)
	}

	// Order by aggregate expression directly and verify LIMIT truncation.
	q2 := "SELECT provider, COUNT(*) FROM spans GROUP BY provider ORDER BY COUNT(*) DESC LIMIT 1"
	res2, err := QuerySpans(tr, q2, 100)
	if err != nil {
		t.Fatalf("order by agg failed: %v", err)
	}
	if res2.RowCount != 1 || !res2.Truncated || res2.Rows[0][0] != "anthropic" || res2.Rows[0][1] != int64(2) {
		t.Fatalf("unexpected res2: %+v", res2)
	}

	// Flat query ordered by non-selected column descending.
	q3 := "SELECT span_id FROM spans ORDER BY duration_ms DESC LIMIT 2"
	res3, err := QuerySpans(tr, q3, 100)
	if err != nil {
		t.Fatalf("order by non-selected col failed: %v", err)
	}
	if res3.RowCount != 2 || !res3.Truncated || res3.Rows[0][0] != "sp-3" || res3.Rows[1][0] != "sp-2" {
		t.Fatalf("unexpected res3: %+v", res3)
	}

	// Ungrouped aggregate on empty match returns 1 row with COUNT=0.
	q4 := "SELECT COUNT(*), SUM(cost_usd) FROM spans WHERE model = 'nonexistent'"
	res4, err := QuerySpans(tr, q4, 10)
	if err != nil {
		t.Fatalf("empty ungrouped agg failed: %v", err)
	}
	if res4.RowCount != 1 || res4.Rows[0][0] != int64(0) || res4.Rows[0][1] != nil {
		t.Fatalf("unexpected res4: %+v", res4)
	}
}

func TestQuerySpans_RowCapAndTruncation(t *testing.T) {
	base := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	spans := make([]model.SpanHeader, 600)
	for i := range spans {
		spans[i] = model.SpanHeader{
			SpanID:    fmt.Sprintf("sp-%03d", i),
			TraceID:   "tr-big",
			Name:      "step",
			Kind:      model.SpanKindLLM,
			Status:    model.SpanStatusOK,
			StartTime: base.Add(time.Duration(i) * time.Millisecond),
			EndTime:   base.Add(time.Duration(i+1) * time.Millisecond),
		}
	}
	tr := &Trace{TraceID: "tr-big", Spans: spans}

	// Default maxRows=0 caps at 100.
	resDefault, err := QuerySpans(tr, "SELECT span_id FROM spans", 0)
	if err != nil {
		t.Fatalf("default cap failed: %v", err)
	}
	if resDefault.RowCount != 100 || !resDefault.Truncated {
		t.Fatalf("expected 100 truncated rows, got %d trunc=%v", resDefault.RowCount, resDefault.Truncated)
	}

	// Hard cap at 500 even when maxRows=1000 and LIMIT 900.
	resHard, err := QuerySpans(tr, "SELECT span_id FROM spans LIMIT 900", 1000)
	if err != nil {
		t.Fatalf("hard cap failed: %v", err)
	}
	if resHard.RowCount != 500 || !resHard.Truncated {
		t.Fatalf("expected 500 truncated rows, got %d trunc=%v", resHard.RowCount, resHard.Truncated)
	}

	// Query LIMIT smaller than maxRows is honored.
	resSmall, err := QuerySpans(tr, "SELECT span_id FROM spans LIMIT 5", 50)
	if err != nil {
		t.Fatalf("small limit failed: %v", err)
	}
	if resSmall.RowCount != 5 || !resSmall.Truncated {
		t.Fatalf("expected 5 truncated rows, got %d trunc=%v", resSmall.RowCount, resSmall.Truncated)
	}
}

func TestQuerySpans_ErrorsAndReadOnlyGuard(t *testing.T) {
	tr := sqlTestTrace()

	if _, err := QuerySpans(nil, "SELECT * FROM spans", 10); err == nil {
		t.Fatal("expected error for nil trace")
	}

	badQueries := []struct {
		name  string
		query string
	}{
		{"empty", "   "},
		{"only semicolon", ";"},
		{"delete", "DELETE FROM spans WHERE span_id = 'sp-1'"},
		{"drop", "DROP TABLE spans"},
		{"insert", "INSERT INTO spans VALUES ('x')"},
		{"update", "UPDATE spans SET status = 'ok'"},
		{"alter", "ALTER TABLE spans ADD col"},
		{"create", "CREATE TABLE foo (id INT)"},
		{"attach", "ATTACH DATABASE 'x' AS y"},
		{"pragma", "PRAGMA table_info(spans)"},
		{"multi-statement", "SELECT * FROM spans; SELECT * FROM spans"},
		{"multi-statement drop", "SELECT * FROM spans; DROP TABLE spans"},
		{"double trailing semicolon", "SELECT * FROM spans;;"},
		{"unknown table", "SELECT * FROM payloads"},
		{"unknown select column", "SELECT prompt_text FROM spans"},
		{"unknown where column", "SELECT span_id FROM spans WHERE secret = 'x'"},
		{"unknown order column", "SELECT span_id FROM spans ORDER BY nope DESC"},
		{"sum on string column", "SELECT SUM(name) FROM spans"},
		{"non-grouped column", "SELECT span_id, COUNT(*) FROM spans GROUP BY model"},
		{"star with group by", "SELECT * FROM spans GROUP BY model"},
	}

	for _, tc := range badQueries {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := QuerySpans(tr, tc.query, 10); err == nil {
				t.Fatalf("expected error for query %q, got nil", tc.query)
			}
		})
	}
}
