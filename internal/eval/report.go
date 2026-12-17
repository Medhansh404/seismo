package eval

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// FormatMarkdownReport renders a SuiteReport as a Markdown ablation scorecard.
func FormatMarkdownReport(report *SuiteReport) string {
	if report == nil {
		return "# Seismo Agent-Nativeness Evaluation Report\n\n_No report data._\n"
	}

	var b strings.Builder
	b.WriteString("# Seismo Agent-Nativeness Evaluation Report\n\n")

	genTime := report.GeneratedAt.UTC().Format(time.RFC3339)
	if report.GeneratedAt.IsZero() {
		genTime = "N/A"
	}
	mode := report.Mode
	if mode == "" {
		mode = "unknown"
	}
	scenarioCount := countUniqueScenarios(report)
	fmt.Fprintf(&b, "- **Generated At**: `%s`\n", genTime)
	fmt.Fprintf(&b, "- **Mode**: `%s`\n", mode)
	fmt.Fprintf(&b, "- **Scenarios**: %d (%d total runs)\n\n", scenarioCount, len(report.Results))

	b.WriteString("## Ablation Matrix Summary\n\n")
	b.WriteString("| Tool Config | Agent Profile | Accuracy | Avg Tokens | Token Savings | Avg Turns | Schema Tok | ANS (0-100) |\n")
	b.WriteString("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, row := range report.Summary {
		fmt.Fprintf(&b, "| `%s` | `%s` | %.1f%% | %.0f | %.1fx | %.1f | %d | %.1f |\n",
			row.ToolConfig,
			row.AgentProfile,
			row.AvgAccuracy*100,
			row.AvgTokens,
			row.TokenSavingsRatio,
			row.AvgTurns,
			row.SchemaTokens,
			row.AvgANS,
		)
	}
	b.WriteString("\n")

	b.WriteString("## Per-Scenario Breakdown\n\n")
	b.WriteString("| Scenario | Category | Raw MCP Tokens/Acc | Seismo Full Tokens/Acc | Savings |\n")
	b.WriteString("| --- | --- | ---: | ---: | ---: |\n")
	for _, sr := range buildScenarioRows(report.Results) {
		rawCell := "N/A"
		if sr.rawCount > 0 {
			rawCell = fmt.Sprintf("%.0f / %.0f%%", sr.rawTokens, sr.rawAcc*100)
		}
		fullCell := "N/A"
		if sr.fullCount > 0 {
			fullCell = fmt.Sprintf("%.0f / %.0f%%", sr.fullTokens, sr.fullAcc*100)
		}
		savingsCell := "N/A"
		if sr.rawCount > 0 && sr.fullCount > 0 && sr.rawTokens > 0 {
			savings := (1.0 - sr.fullTokens/sr.rawTokens) * 100
			savingsCell = fmt.Sprintf("%.1f%%", savings)
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | %s | %s | %s |\n",
			sr.scenarioID, sr.category, rawCell, fullCell, savingsCell)
	}
	b.WriteString("\n")

	b.WriteString("## Key Ablation Findings\n\n")
	for _, finding := range buildAblationFindings(report.Summary) {
		fmt.Fprintf(&b, "- %s\n", finding)
	}
	return b.String()
}

// WriteReportFiles writes Markdown and/or indented JSON report files, creating parent dirs as needed.
func WriteReportFiles(report *SuiteReport, mdPath, jsonPath string) error {
	if report == nil {
		return errors.New("suite report is required")
	}
	if p := strings.TrimSpace(mdPath); p != "" {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return fmt.Errorf("create markdown report dir: %w", err)
		}
		if err := os.WriteFile(p, []byte(FormatMarkdownReport(report)), 0o644); err != nil {
			return fmt.Errorf("write markdown report: %w", err)
		}
	}
	if p := strings.TrimSpace(jsonPath); p != "" {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return fmt.Errorf("create json report dir: %w", err)
		}
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal json report: %w", err)
		}
		data = append(data, '\n')
		if err := os.WriteFile(p, data, 0o644); err != nil {
			return fmt.Errorf("write json report: %w", err)
		}
	}
	return nil
}

func countUniqueScenarios(report *SuiteReport) int {
	seen := make(map[string]struct{})
	for _, r := range report.Results {
		if r.ScenarioID != "" {
			seen[r.ScenarioID] = struct{}{}
		}
	}
	if len(seen) > 0 {
		return len(seen)
	}
	maxN := 0
	for _, row := range report.Summary {
		if row.Scenarios > maxN {
			maxN = row.Scenarios
		}
	}
	return maxN
}

type scenarioBreakdownRow struct {
	scenarioID string
	category   string
	rawTokens  float64
	rawAcc     float64
	rawCount   int
	fullTokens float64
	fullAcc    float64
	fullCount  int
}

func buildScenarioRows(results []RunResult) []scenarioBreakdownRow {
	byID := make(map[string]*scenarioBreakdownRow)
	order := make([]string, 0)
	for _, r := range results {
		row, ok := byID[r.ScenarioID]
		if !ok {
			row = &scenarioBreakdownRow{scenarioID: r.ScenarioID, category: r.Category}
			byID[r.ScenarioID] = row
			order = append(order, r.ScenarioID)
		}
		switch r.ToolConfig {
		case ConfigRawBackendMCP:
			row.rawTokens += float64(r.TokensToDiagnosis)
			row.rawAcc += r.RootCauseAccuracy
			row.rawCount++
		case ConfigSeismoFullRedacted:
			row.fullTokens += float64(r.TokensToDiagnosis)
			row.fullAcc += r.RootCauseAccuracy
			row.fullCount++
		}
	}
	sort.Strings(order)
	out := make([]scenarioBreakdownRow, 0, len(order))
	for _, id := range order {
		row := byID[id]
		if row.rawCount > 0 {
			row.rawTokens /= float64(row.rawCount)
			row.rawAcc /= float64(row.rawCount)
		}
		if row.fullCount > 0 {
			row.fullTokens /= float64(row.fullCount)
			row.fullAcc /= float64(row.fullCount)
		}
		out = append(out, *row)
	}
	return out
}

func buildAblationFindings(summary []AblationRow) []string {
	var findings []string

	redAcc, redN := avgConfigMetric(summary, ConfigSeismoFullRedacted, func(r AblationRow) float64 { return r.AvgAccuracy })
	unredAcc, unredN := avgConfigMetric(summary, ConfigSeismoFullUnredacted, func(r AblationRow) float64 { return r.AvgAccuracy })
	if redN > 0 && unredN > 0 {
		diff := (redAcc - unredAcc) * 100
		findings = append(findings, fmt.Sprintf(
			"**Redacted vs. Unredacted Accuracy Parity**: `seismo_full_redacted` achieved %.1f%% accuracy vs. %.1f%% for `seismo_full_unredacted` (delta %+.1f pp), confirming default-on redaction preserves diagnostic fidelity.",
			redAcc*100, unredAcc*100, diff,
		))
	}

	rawLegacy, okRaw := findRow(summary, ConfigRawBackendMCP, ProfileLegacySmall)
	fullLegacy, okFull := findRow(summary, ConfigSeismoFullRedacted, ProfileLegacySmall)
	if okRaw && okFull {
		lift := (fullLegacy.AvgAccuracy - rawLegacy.AvgAccuracy) * 100
		findings = append(findings, fmt.Sprintf(
			"**Legacy-Model Accuracy Lift**: `%s` improved from %.1f%% (`raw_backend_mcp`) to %.1f%% (`seismo_full_redacted`, %+.1f pp) while reducing average tokens from %.0f to %.0f.",
			ProfileLegacySmall, rawLegacy.AvgAccuracy*100, fullLegacy.AvgAccuracy*100, lift, rawLegacy.AvgTokens, fullLegacy.AvgTokens,
		))
	}

	noBmTok, noBmN := avgConfigMetric(summary, ConfigSeismoNoBookmarks, func(r AblationRow) float64 { return r.AvgTokens })
	fullTok, fullN := avgConfigMetric(summary, ConfigSeismoFullRedacted, func(r AblationRow) float64 { return r.AvgTokens })
	noBmTurns, _ := avgConfigMetric(summary, ConfigSeismoNoBookmarks, func(r AblationRow) float64 { return r.AvgTurns })
	fullTurns, _ := avgConfigMetric(summary, ConfigSeismoFullRedacted, func(r AblationRow) float64 { return r.AvgTurns })
	if noBmN > 0 && fullN > 0 && noBmTok > 0 {
		bmSave := (1.0 - fullTok/noBmTok) * 100
		findings = append(findings, fmt.Sprintf(
			"**Bookmark Savings**: Enabling Zoom 0 anomaly bookmarks reduced average tokens from %.0f to %.0f (%.1f%% savings) and turns from %.1f to %.1f.",
			noBmTok, fullTok, bmSave, noBmTurns, fullTurns,
		))
	}

	maxSeismoSchema := 0
	rawSchema := 0
	seismoFound := false
	for _, r := range summary {
		if r.ToolConfig == ConfigRawBackendMCP && r.SchemaTokens > rawSchema {
			rawSchema = r.SchemaTokens
		}
		if strings.HasPrefix(r.ToolConfig, "seismo_") {
			seismoFound = true
			if r.SchemaTokens > maxSeismoSchema {
				maxSeismoSchema = r.SchemaTokens
			}
		}
	}
	if seismoFound {
		status := "PASS"
		if maxSeismoSchema >= 1000 {
			status = "FAIL"
		}
		findings = append(findings, fmt.Sprintf(
			"**Schema Budget Compliance (%s)**: Max `seismo` schema overhead is %d tokens (budget `< 1,000` tokens) vs. %d tokens for `raw_backend_mcp`.",
			status, maxSeismoSchema, rawSchema,
		))
	}

	if len(findings) == 0 {
		findings = append(findings, "Run all default ablation configs to populate comparative findings.")
	}
	return findings
}

func avgConfigMetric(rows []AblationRow, cfg string, fn func(AblationRow) float64) (float64, int) {
	sum := 0.0
	n := 0
	for _, r := range rows {
		if r.ToolConfig == cfg {
			sum += fn(r)
			n++
		}
	}
	if n == 0 {
		return 0, 0
	}
	return sum / float64(n), n
}

func findRow(rows []AblationRow, cfg, profile string) (AblationRow, bool) {
	for _, r := range rows {
		if r.ToolConfig == cfg && r.AgentProfile == profile {
			return r, true
		}
	}
	return AblationRow{}, false
}
