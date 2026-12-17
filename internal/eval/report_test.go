package eval

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func sampleSuiteReport() *SuiteReport {
	return &SuiteReport{
		GeneratedAt: time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC),
		Mode:        "offline",
		Results: []RunResult{
			{
				ScenarioID:           "scn-01-loop",
				Category:             "deep_tool_loop",
				ToolConfig:           ConfigRawBackendMCP,
				AgentProfile:         ProfileLegacySmall,
				TokensToDiagnosis:    12000,
				SchemaOverheadTokens: 2100,
				TurnsToDiagnosis:     6,
				RootCauseAccuracy:    0.50,
				AgentNativenessScore: 34.0,
			},
			{
				ScenarioID:           "scn-01-loop",
				Category:             "deep_tool_loop",
				ToolConfig:           ConfigSeismoFullRedacted,
				AgentProfile:         ProfileLegacySmall,
				TokensToDiagnosis:    1200,
				SchemaOverheadTokens: 740,
				TurnsToDiagnosis:     2,
				RootCauseAccuracy:    1.00,
				AgentNativenessScore: 93.5,
			},
			{
				ScenarioID:           "scn-02-cache",
				Category:             "cache_busting",
				ToolConfig:           ConfigRawBackendMCP,
				AgentProfile:         ProfileFrontier,
				TokensToDiagnosis:    10000,
				SchemaOverheadTokens: 2100,
				TurnsToDiagnosis:     5,
				RootCauseAccuracy:    1.00,
				AgentNativenessScore: 52.0,
			},
			{
				ScenarioID:           "scn-02-cache",
				Category:             "cache_busting",
				ToolConfig:           ConfigSeismoFullRedacted,
				AgentProfile:         ProfileFrontier,
				TokensToDiagnosis:    1000,
				SchemaOverheadTokens: 740,
				TurnsToDiagnosis:     2,
				RootCauseAccuracy:    1.00,
				AgentNativenessScore: 95.0,
			},
		},
		Summary: []AblationRow{
			{
				ToolConfig:        ConfigRawBackendMCP,
				AgentProfile:      ProfileLegacySmall,
				Scenarios:         2,
				AvgTokens:         12000,
				AvgTurns:          6.0,
				AvgAccuracy:       0.50,
				SchemaTokens:      2100,
				AvgANS:            34.0,
				TokenSavingsRatio: 0.0,
			},
			{
				ToolConfig:        ConfigSeismoNoBookmarks,
				AgentProfile:      ProfileLegacySmall,
				Scenarios:         2,
				AvgTokens:         2400,
				AvgTurns:          3.5,
				AvgAccuracy:       0.90,
				SchemaTokens:      740,
				AvgANS:            82.0,
				TokenSavingsRatio: 5.0,
			},
			{
				ToolConfig:        ConfigSeismoFullRedacted,
				AgentProfile:      ProfileLegacySmall,
				Scenarios:         2,
				AvgTokens:         1200,
				AvgTurns:          2.0,
				AvgAccuracy:       1.00,
				SchemaTokens:      740,
				AvgANS:            93.5,
				TokenSavingsRatio: 10.0,
			},
			{
				ToolConfig:        ConfigSeismoFullUnredacted,
				AgentProfile:      ProfileLegacySmall,
				Scenarios:         2,
				AvgTokens:         1200,
				AvgTurns:          2.0,
				AvgAccuracy:       1.00,
				SchemaTokens:      740,
				AvgANS:            93.5,
				TokenSavingsRatio: 10.0,
			},
		},
	}
}

func TestFormatMarkdownReport(t *testing.T) {
	md := FormatMarkdownReport(sampleSuiteReport())
	checks := []string{
		"# Seismo Agent-Nativeness Evaluation Report",
		"2026-12-17T10:00:00Z",
		"`offline`",
		"Scenarios**: 2 (4 total runs)",
		"| Tool Config | Agent Profile | Accuracy | Avg Tokens | Token Savings | Avg Turns | Schema Tok | ANS (0-100) |",
		"| `seismo_full_redacted` | `legacy_small` | 100.0% | 1200 | 10.0x | 2.0 | 740 | 93.5 |",
		"| Scenario | Category | Raw MCP Tokens/Acc | Seismo Full Tokens/Acc | Savings |",
		"| `scn-01-loop` | `deep_tool_loop` | 12000 / 50% | 1200 / 100% | 90.0% |",
		"Redacted vs. Unredacted Accuracy Parity",
		"Legacy-Model Accuracy Lift",
		"Bookmark Savings",
		"Schema Budget Compliance (PASS)",
	}
	for _, want := range checks {
		if !strings.Contains(md, want) {
			t.Fatalf("markdown report missing %q\n--- report ---\n%s", want, md)
		}
	}
}

func TestWriteReportFiles(t *testing.T) {
	rep := sampleSuiteReport()
	tmp := t.TempDir()
	mdPath := filepath.Join(tmp, "nested", "scorecard.md")
	jsonPath := filepath.Join(tmp, "nested", "scorecard.json")

	if err := WriteReportFiles(rep, mdPath, jsonPath); err != nil {
		t.Fatalf("WriteReportFiles error: %v", err)
	}

	mdBytes, err := os.ReadFile(mdPath)
	if err != nil {
		t.Fatalf("read markdown: %v", err)
	}
	if string(mdBytes) != FormatMarkdownReport(rep) {
		t.Fatal("written markdown does not match FormatMarkdownReport output")
	}

	jsonBytes, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read json: %v", err)
	}
	var decoded SuiteReport
	if err := json.Unmarshal(jsonBytes, &decoded); err != nil {
		t.Fatalf("unmarshal json report: %v", err)
	}
	if decoded.Mode != rep.Mode || len(decoded.Results) != len(rep.Results) || len(decoded.Summary) != len(rep.Summary) {
		t.Fatalf("json round-trip mismatch: got %+v", decoded)
	}

	if err := WriteReportFiles(nil, mdPath, ""); err == nil {
		t.Fatal("expected error for nil report")
	}
}
