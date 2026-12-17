package eval

import (
	"strings"
	"testing"

	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/profiler"
)

func TestLoadScenarios(t *testing.T) {
	scenarios, err := LoadScenarios("../../eval/scenarios")
	if err != nil {
		t.Fatalf("LoadScenarios failed: %v", err)
	}
	if len(scenarios) != 5 {
		t.Fatalf("expected 5 scenarios, got %d", len(scenarios))
	}

	structuralKinds := map[string]model.AnomalyKind{
		"deep_tool_loop":       model.AnomalyLoopWindow,
		"cache_busting_prompt": model.AnomalyCacheMissSpike,
		"p95_latency_outlier":  model.AnomalyP95Outlier,
		"multiday_idle_spike":  model.AnomalyFirstRootError,
	}

	cfg := profiler.DefaultConfig()
	for _, sc := range scenarios {
		sc := sc
		t.Run(sc.ID, func(t *testing.T) {
			tr, err := profiler.LoadFile(sc.CorpusFile)
			if err != nil {
				t.Fatalf("LoadFile(%q) failed: %v", sc.CorpusFile, err)
			}
			if len(tr.Spans) == 0 {
				t.Fatalf("trace %q has no spans", sc.CorpusFile)
			}

			if _, ok := tr.SpanByID(sc.ExpectedSpanID); !ok {
				t.Fatalf("expected span %q not found in trace %q", sc.ExpectedSpanID, tr.TraceID)
			}

			triage := profiler.Triage(tr, cfg)
			if expectedKind, isStructural := structuralKinds[sc.ID]; isStructural {
				matched := false
				for _, bm := range triage.Anomalies {
					if bm.Kind == expectedKind && bm.SpanID == sc.ExpectedSpanID {
						if sc.ExpectedEpisodeID != "" && bm.EpisodeID != sc.ExpectedEpisodeID {
							t.Fatalf("anomaly %s episode=%q, want %q", bm.Kind, bm.EpisodeID, sc.ExpectedEpisodeID)
						}
						matched = true
						break
					}
				}
				if !matched {
					t.Fatalf("expected anomaly (%s, span=%s) not found; got %+v", expectedKind, sc.ExpectedSpanID, triage.Anomalies)
				}
			}

			if sc.ID == "multiday_idle_spike" {
				if len(triage.Episodes) != 5 {
					t.Fatalf("expected 5 episodes, got %d", len(triage.Episodes))
				}
				if len(triage.IdleGaps) != 4 {
					t.Fatalf("expected 4 idle gaps, got %d", len(triage.IdleGaps))
				}
				hasTokenCliff := false
				for _, bm := range triage.Anomalies {
					if bm.Kind == model.AnomalyTokenCliff {
						hasTokenCliff = true
						break
					}
				}
				if !hasTokenCliff {
					t.Fatalf("expected token_cliff anomaly alongside first_root_error; got %+v", triage.Anomalies)
				}
			}

			if sc.ID == "silent_tool_failure" {
				raw, err := ingest.LoadPayloadFromFile(sc.CorpusFile, sc.ExpectedSpanID)
				if err != nil {
					t.Fatalf("LoadPayloadFromFile(%q, %q) failed: %v", sc.CorpusFile, sc.ExpectedSpanID, err)
				}
				if !strings.Contains(raw.Output, "upstream_index_stale") || !strings.Contains(raw.Output, `"rows":0`) {
					t.Fatalf("raw payload missing stale-index signal: %s", raw.Output)
				}

				sliced := ingest.SlicePayload(raw, ingest.SliceOptions{})
				if !sliced.Redacted || sliced.RedactedCount == 0 {
					t.Fatalf("expected default redaction to mask contact email, got count=%d", sliced.RedactedCount)
				}
				if strings.Contains(sliced.OutputSlice, "ops@example.com") {
					t.Fatalf("expected ops@example.com to be redacted in slice: %s", sliced.OutputSlice)
				}
				if !strings.Contains(sliced.OutputSlice, "upstream_index_stale") || !strings.Contains(sliced.OutputSlice, `"rows":0`) {
					t.Fatalf("redacted slice lost diagnostic evidence: %s", sliced.OutputSlice)
				}
			}
		})
	}
}
