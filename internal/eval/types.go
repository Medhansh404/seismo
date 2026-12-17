package eval

import "time"

const (
	ConfigRawBackendMCP        = "raw_backend_mcp"
	ConfigSeismoTriageOnly     = "seismo_triage_only"
	ConfigSeismoNoBookmarks    = "seismo_no_bookmarks"
	ConfigSeismoFullRedacted   = "seismo_full_redacted"
	ConfigSeismoFullUnredacted = "seismo_full_unredacted"

	ProfileLegacySmall = "legacy_small"
	ProfileMidTier     = "mid_tier"
	ProfileFrontier    = "frontier"
)

// DefaultConfigs returns the ordered ablation matrix tool configurations.
func DefaultConfigs() []string {
	return []string{
		ConfigRawBackendMCP,
		ConfigSeismoTriageOnly,
		ConfigSeismoNoBookmarks,
		ConfigSeismoFullRedacted,
		ConfigSeismoFullUnredacted,
	}
}

// DefaultProfiles returns the ordered offline agent model tiers.
func DefaultProfiles() []string {
	return []string{
		ProfileLegacySmall,
		ProfileMidTier,
		ProfileFrontier,
	}
}

// Scenario defines one fault-diagnosis benchmark case and its ground-truth rubric.
type Scenario struct {
	ID                  string   `json:"id"`
	Category            string   `json:"category"`
	Title               string   `json:"title"`
	Prompt              string   `json:"prompt"`
	CorpusFile          string   `json:"corpus_file"`
	ExpectedSpanID      string   `json:"expected_span_id"`
	ExpectedEpisodeID   string   `json:"expected_episode_id,omitempty"`
	ExpectedFailureMode string   `json:"expected_failure_mode"`
	RequiredKeywords    []string `json:"required_keywords"`
	MaxAcceptableTokens int      `json:"max_acceptable_tokens"`
}

// Diagnosis captures an agent's final structured root-cause conclusion.
type Diagnosis struct {
	CulpritSpanID string   `json:"culprit_span_id"`
	EpisodeID     string   `json:"episode_id,omitempty"`
	FailureMode   string   `json:"failure_mode"`
	Explanation   string   `json:"explanation"`
	Evidence      []string `json:"evidence,omitempty"`
}

// RunResult records metrics and grading for one scenario, tool config, and agent profile.
type RunResult struct {
	ScenarioID           string    `json:"scenario_id"`
	Category             string    `json:"category"`
	ToolConfig           string    `json:"tool_config"`
	AgentProfile         string    `json:"agent_profile"`
	TokensToDiagnosis    int       `json:"tokens_to_diagnosis"`
	SchemaOverheadTokens int       `json:"schema_overhead_tokens"`
	TurnsToDiagnosis     int       `json:"turns_to_diagnosis"`
	WallTimeMs           float64   `json:"wall_time_ms"`
	RootCauseAccuracy    float64   `json:"root_cause_accuracy"`
	SpanMatch            bool      `json:"span_match"`
	FailureModeMatch     bool      `json:"failure_mode_match"`
	AgentNativenessScore float64   `json:"agent_nativeness_score"`
	Diagnosis            Diagnosis `json:"diagnosis"`
	Error                string    `json:"error,omitempty"`
}

// AblationRow aggregates benchmark metrics for one (tool_config, agent_profile) pair.
type AblationRow struct {
	ToolConfig        string  `json:"tool_config"`
	AgentProfile      string  `json:"agent_profile"`
	Scenarios         int     `json:"scenarios"`
	AvgTokens         float64 `json:"avg_tokens"`
	AvgTurns          float64 `json:"avg_turns"`
	AvgWallMs         float64 `json:"avg_wall_ms"`
	AvgAccuracy       float64 `json:"avg_accuracy"`
	SchemaTokens      int     `json:"schema_tokens"`
	AvgANS            float64 `json:"avg_ans"`
	TokenSavingsRatio float64 `json:"token_savings_ratio"`
}

// SuiteReport holds all run results and aggregated ablation rows for an eval execution.
type SuiteReport struct {
	GeneratedAt time.Time     `json:"generated_at"`
	Mode        string        `json:"mode"`
	Results     []RunResult   `json:"results"`
	Summary     []AblationRow `json:"summary"`
}
