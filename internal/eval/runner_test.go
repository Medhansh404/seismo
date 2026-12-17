package eval

import (
	"context"
	"strings"
	"testing"
)

func TestScoreDiagnosis(t *testing.T) {
	scenario := Scenario{
		ID:                  "s1",
		ExpectedSpanID:      "md-092",
		ExpectedFailureMode: "first_root_error",
		RequiredKeywords:    []string{"md-092", "query_db", "db_timeout"},
	}

	acc, spanOK, modeOK := ScoreDiagnosis(scenario, Diagnosis{
		CulpritSpanID: "md-092",
		FailureMode:   "FIRST_ROOT_ERROR",
		Explanation:   "Root error at md-092 in query_db due to db_timeout",
	})
	if !spanOK || !modeOK || acc != 1.0 {
		t.Fatalf("expected perfect score, got acc=%v spanOK=%v modeOK=%v", acc, spanOK, modeOK)
	}

	acc2, spanOK2, modeOK2 := ScoreDiagnosis(scenario, Diagnosis{
		CulpritSpanID: "wrong-span",
		FailureMode:   "first_root_error",
		Explanation:   "query_db failed",
		Evidence:      []string{"db_timeout"},
	})
	if spanOK2 || !modeOK2 {
		t.Fatalf("expected spanOK=false modeOK=true, got spanOK=%v modeOK=%v", spanOK2, modeOK2)
	}
	if acc2 < 0.43 || acc2 > 0.44 {
		t.Fatalf("expected ~0.4333 partial score, got %v", acc2)
	}
}

func TestComputeANS(t *testing.T) {
	high := ComputeANS(1.0, 500, 10000, 2, 700)
	low := ComputeANS(0.4, 10000, 10000, 6, 2800)
	if high <= 90 || high > 100 {
		t.Fatalf("expected high ANS in (90,100], got %v", high)
	}
	if low >= high {
		t.Fatalf("expected low ANS (%v) < high ANS (%v)", low, high)
	}
	if clamped := ComputeANS(2.0, 0, 1000, 1, 500); clamped != 100 {
		t.Fatalf("expected ANS clamped at 100, got %v", clamped)
	}
}

func TestHarnesses(t *testing.T) {
	ctx := context.Background()
	scenarios, err := LoadScenarios("../../eval/scenarios")
	if err != nil {
		t.Fatalf("LoadScenarios: %v", err)
	}

	var silent Scenario
	for _, s := range scenarios {
		if s.ID == "silent_tool_failure" {
			silent = s
			break
		}
	}
	if silent.ID == "" {
		t.Fatal("silent_tool_failure scenario not found")
	}

	raw, err := NewRawBackendHarness(silent.CorpusFile)
	if err != nil {
		t.Fatalf("NewRawBackendHarness: %v", err)
	}
	if raw.SchemaTokens() <= 2000 {
		t.Fatalf("expected raw schema tokens > 2000, got %d", raw.SchemaTokens())
	}
	rawOut, rawTok, err := raw.Call(ctx, "get_trace", nil)
	if err != nil || rawTok <= 0 || !strings.Contains(rawOut, "silent-022") {
		t.Fatalf("raw get_trace failed: err=%v tok=%d", err, rawTok)
	}

	triageOnly, err := NewSeismoHarness(silent.CorpusFile, ConfigSeismoTriageOnly)
	if err != nil {
		t.Fatalf("NewSeismoHarness triage_only: %v", err)
	}
	if _, _, err := triageOnly.Call(ctx, "slice", map[string]any{"span_id": "silent-022"}); err == nil {
		t.Fatal("expected triage_only to block slice tool")
	}

	redacted, err := NewSeismoHarness(silent.CorpusFile, ConfigSeismoFullRedacted)
	if err != nil {
		t.Fatalf("NewSeismoHarness full_redacted: %v", err)
	}
	if redacted.SchemaTokens() >= 1000 {
		t.Fatalf("expected seismo schema tokens < 1000, got %d", redacted.SchemaTokens())
	}
	redOut, _, err := redacted.Call(ctx, "slice", map[string]any{"span_id": "silent-022"})
	if err != nil {
		t.Fatalf("redacted slice: %v", err)
	}
	if strings.Contains(redOut, "ops@example.com") {
		t.Fatalf("expected redacted slice to mask email, got: %s", redOut)
	}
	if !strings.Contains(redOut, "upstream_index_stale") {
		t.Fatalf("expected redacted slice to preserve diagnostic signal, got: %s", redOut)
	}

	unredacted, err := NewSeismoHarness(silent.CorpusFile, ConfigSeismoFullUnredacted)
	if err != nil {
		t.Fatalf("NewSeismoHarness full_unredacted: %v", err)
	}
	unredOut, _, err := unredacted.Call(ctx, "slice", map[string]any{"span_id": "silent-022"})
	if err != nil {
		t.Fatalf("unredacted slice: %v", err)
	}
	if !strings.Contains(unredOut, "ops@example.com") {
		t.Fatalf("expected unredacted slice to preserve email, got: %s", unredOut)
	}

	noBookmarks, err := NewSeismoHarness(scenarios[0].CorpusFile, ConfigSeismoNoBookmarks)
	if err != nil {
		t.Fatalf("NewSeismoHarness no_bookmarks: %v", err)
	}
	nbOut, _, err := noBookmarks.Call(ctx, "triage", nil)
	if err != nil {
		t.Fatalf("no_bookmarks triage: %v", err)
	}
	if strings.Contains(nbOut, "Anomalies") {
		t.Fatalf("expected no_bookmarks to strip Anomalies section, got:\n%s", nbOut)
	}
}

func TestRunOfflineSuiteAblation(t *testing.T) {
	ctx := context.Background()
	scenarios, err := LoadScenarios("../../eval/scenarios")
	if err != nil {
		t.Fatalf("LoadScenarios: %v", err)
	}

	report, err := RunOfflineSuite(ctx, scenarios, DefaultConfigs(), DefaultProfiles())
	if err != nil {
		t.Fatalf("RunOfflineSuite: %v", err)
	}
	if len(report.Results) != len(scenarios)*len(DefaultConfigs())*len(DefaultProfiles()) {
		t.Fatalf("unexpected result count: %d", len(report.Results))
	}

	rowMap := make(map[string]AblationRow, len(report.Summary))
	for _, row := range report.Summary {
		rowMap[row.ToolConfig+"|"+row.AgentProfile] = row
		t.Logf("%-24s %-12s acc=%.3f avg_tok=%8.1f savings=%5.2fx turns=%.2f schema=%4d ANS=%.2f",
			row.ToolConfig, row.AgentProfile, row.AvgAccuracy, row.AvgTokens, row.TokenSavingsRatio, row.AvgTurns, row.SchemaTokens, row.AvgANS)
	}

	rawLegacy := rowMap[ConfigRawBackendMCP+"|"+ProfileLegacySmall]
	rawFrontier := rowMap[ConfigRawBackendMCP+"|"+ProfileFrontier]
	fullRedLegacy := rowMap[ConfigSeismoFullRedacted+"|"+ProfileLegacySmall]
	fullRedFrontier := rowMap[ConfigSeismoFullRedacted+"|"+ProfileFrontier]
	fullUnredFrontier := rowMap[ConfigSeismoFullUnredacted+"|"+ProfileFrontier]

	if fullRedFrontier.TokenSavingsRatio < 4.0 {
		t.Fatalf("expected seismo_full_redacted >= 4x token savings vs raw_backend_mcp, got %.2fx (raw=%.1f seismo=%.1f)",
			fullRedFrontier.TokenSavingsRatio, rawFrontier.AvgTokens, fullRedFrontier.AvgTokens)
	}
	if fullRedFrontier.AvgAccuracy != fullUnredFrontier.AvgAccuracy {
		t.Fatalf("expected redacted accuracy (%.4f) == unredacted accuracy (%.4f)",
			fullRedFrontier.AvgAccuracy, fullUnredFrontier.AvgAccuracy)
	}
	if fullRedLegacy.AvgAccuracy <= rawLegacy.AvgAccuracy {
		t.Fatalf("expected seismo_full_redacted legacy_small accuracy (%.4f) > raw_backend_mcp (%.4f)",
			fullRedLegacy.AvgAccuracy, rawLegacy.AvgAccuracy)
	}
	if fullRedFrontier.SchemaTokens >= 1000 {
		t.Fatalf("expected seismo_full_redacted schema < 1000 tokens, got %d", fullRedFrontier.SchemaTokens)
	}
	if rawFrontier.SchemaTokens <= 2000 {
		t.Fatalf("expected raw_backend_mcp schema > 2000 tokens, got %d", rawFrontier.SchemaTokens)
	}
}
