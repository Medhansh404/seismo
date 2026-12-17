package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/profiler"
)

const (
	runnerLegacyWindowTokens  = 8000
	runnerMidTierWindowTokens = 25000
)

var runnerBookmarkRe = regexp.MustCompile(`^-\s+(\S+)\s+(\S+)\s+\[([^\]]+)\]:\s*(.*)$`)

// ScoreDiagnosis grades a Diagnosis against a Scenario's ground-truth rubric in [0.0, 1.0].
func ScoreDiagnosis(s Scenario, d Diagnosis) (accuracy float64, spanMatch bool, modeMatch bool) {
	expectedSpan := strings.TrimSpace(s.ExpectedSpanID)
	actualSpan := strings.TrimSpace(d.CulpritSpanID)
	if expectedSpan != "" && actualSpan == expectedSpan {
		spanMatch = true
		accuracy += 0.50
	}

	expectedMode := strings.TrimSpace(s.ExpectedFailureMode)
	actualMode := strings.TrimSpace(d.FailureMode)
	if expectedMode != "" && strings.EqualFold(actualMode, expectedMode) {
		modeMatch = true
		accuracy += 0.30
	}

	if len(s.RequiredKeywords) == 0 {
		if spanMatch || modeMatch {
			accuracy += 0.20
		}
	} else {
		haystack := strings.ToLower(d.Explanation + " " + strings.Join(d.Evidence, " "))
		matched := 0
		for _, kw := range s.RequiredKeywords {
			k := strings.ToLower(strings.TrimSpace(kw))
			if k != "" && strings.Contains(haystack, k) {
				matched++
			}
		}
		accuracy += 0.20 * (float64(matched) / float64(len(s.RequiredKeywords)))
	}

	accuracy = math.Round(runnerClamp01(accuracy)*10000) / 10000
	return accuracy, spanMatch, modeMatch
}

// ComputeANS computes the 0-100 Agent-Nativeness Score from accuracy, tokens, turns, and schema cost.
func ComputeANS(accuracy float64, tokens, baselineTokens, turns, schemaTokens int) float64 {
	acc := runnerClamp01(accuracy)

	tokEff := 0.0
	if baselineTokens <= 0 {
		if tokens <= 0 {
			tokEff = 1.0
		}
	} else if tokens <= 0 {
		tokEff = 1.0
	} else {
		tokEff = runnerClamp01(1.0 - float64(tokens)/float64(baselineTokens))
	}

	turnEff := 0.0
	if turns > 0 {
		if turns <= 2 {
			turnEff = 1.0
		} else {
			turnEff = runnerClamp01(1.0 - float64(turns-2)/8.0)
		}
	}

	schemaScore := 1.0
	if schemaTokens > 1000 {
		if schemaTokens >= 4000 {
			schemaScore = 0.0
		} else {
			schemaScore = runnerClamp01(1.0 - float64(schemaTokens-1000)/3000.0)
		}
	}

	score := 55.0*acc + 25.0*tokEff + 10.0*turnEff + 10.0*schemaScore
	if score < 0 {
		score = 0
	}
	if score > 100 {
		score = 100
	}
	return math.Round(score*100) / 100
}

// RunOfflineSuite executes the deterministic multi-tier ablation matrix across scenarios, configs, and profiles.
func RunOfflineSuite(ctx context.Context, scenarios []Scenario, configs []string, profiles []string) (*SuiteReport, error) {
	if len(configs) == 0 {
		configs = DefaultConfigs()
	}
	if len(profiles) == 0 {
		profiles = DefaultProfiles()
	}

	baselines := make(map[string]int, len(scenarios))
	for _, s := range scenarios {
		raw, err := NewRawBackendHarness(s.CorpusFile)
		if err != nil {
			return nil, fmt.Errorf("init baseline harness for %s: %w", s.ID, err)
		}
		_, tok, err := raw.Call(ctx, "get_trace", map[string]any{"include_observations": true})
		if err != nil {
			return nil, fmt.Errorf("measure baseline tokens for %s: %w", s.ID, err)
		}
		baselines[s.ID] = tok
	}

	results := make([]RunResult, 0, len(scenarios)*len(configs)*len(profiles))
	for _, s := range scenarios {
		for _, cfg := range configs {
			for _, profile := range profiles {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				res := runnerExecuteOne(ctx, s, cfg, profile, baselines[s.ID])
				results = append(results, res)
			}
		}
	}

	return &SuiteReport{
		GeneratedAt: time.Now().UTC(),
		Mode:        "offline",
		Results:     results,
		Summary:     AggregateSummary(results),
	}, nil
}

// AggregateSummary computes per-(tool_config, agent_profile) averages and token savings vs raw_backend_mcp.
func AggregateSummary(results []RunResult) []AblationRow {
	type key struct {
		cfg     string
		profile string
	}
	type acc struct {
		count        int
		tokens       int
		turns        int
		wallMs       float64
		accuracy     float64
		ans          float64
		schemaTokens int
	}

	order := make([]key, 0)
	byKey := make(map[key]*acc)
	for _, r := range results {
		k := key{cfg: r.ToolConfig, profile: r.AgentProfile}
		a, ok := byKey[k]
		if !ok {
			a = &acc{schemaTokens: r.SchemaOverheadTokens}
			byKey[k] = a
			order = append(order, k)
		}
		a.count++
		a.tokens += r.TokensToDiagnosis
		a.turns += r.TurnsToDiagnosis
		a.wallMs += r.WallTimeMs
		a.accuracy += r.RootCauseAccuracy
		a.ans += r.AgentNativenessScore
	}

	rawAvgByProfile := make(map[string]float64)
	var rawTotalTokens, rawTotalCount float64
	for k, a := range byKey {
		if k.cfg == ConfigRawBackendMCP && a.count > 0 {
			avg := float64(a.tokens) / float64(a.count)
			rawAvgByProfile[k.profile] = avg
			rawTotalTokens += float64(a.tokens)
			rawTotalCount += float64(a.count)
		}
	}
	overallRawAvg := 0.0
	if rawTotalCount > 0 {
		overallRawAvg = rawTotalTokens / rawTotalCount
	}

	rows := make([]AblationRow, 0, len(order))
	for _, k := range order {
		a := byKey[k]
		n := float64(a.count)
		avgTokens := float64(a.tokens) / n
		rawRef := rawAvgByProfile[k.profile]
		if rawRef <= 0 {
			rawRef = overallRawAvg
		}
		savings := 1.0
		if k.cfg != ConfigRawBackendMCP && avgTokens > 0 && rawRef > 0 {
			savings = math.Round((rawRef/avgTokens)*100) / 100
		}
		rows = append(rows, AblationRow{
			ToolConfig:        k.cfg,
			AgentProfile:      k.profile,
			Scenarios:         a.count,
			AvgTokens:         math.Round(avgTokens*10) / 10,
			AvgTurns:          math.Round((float64(a.turns)/n)*100) / 100,
			AvgWallMs:         math.Round((a.wallMs/n)*100) / 100,
			AvgAccuracy:       math.Round((a.accuracy/n)*10000) / 10000,
			SchemaTokens:      a.schemaTokens,
			AvgANS:            math.Round((a.ans/n)*100) / 100,
			TokenSavingsRatio: savings,
		})
	}
	return rows
}

func runnerExecuteOne(ctx context.Context, s Scenario, cfg, profile string, baselineTokens int) RunResult {
	start := time.Now()
	res := RunResult{
		ScenarioID:   s.ID,
		Category:     s.Category,
		ToolConfig:   cfg,
		AgentProfile: profile,
	}

	harness, err := runnerBuildHarness(s.CorpusFile, cfg)
	if err != nil {
		res.Error = err.Error()
		res.WallTimeMs = float64(time.Since(start).Microseconds()) / 1000.0
		return res
	}
	res.SchemaOverheadTokens = harness.SchemaTokens()

	var diag Diagnosis
	var tokens, turns int
	switch cfg {
	case ConfigRawBackendMCP:
		diag, tokens, turns, err = runnerSolveRaw(ctx, s, harness, profile)
	case ConfigSeismoTriageOnly:
		diag, tokens, turns, err = runnerSolveTriageOnly(ctx, s, harness)
	case ConfigSeismoNoBookmarks:
		diag, tokens, turns, err = runnerSolveNoBookmarks(ctx, s, harness)
	case ConfigSeismoFullRedacted, ConfigSeismoFullUnredacted:
		diag, tokens, turns, err = runnerSolveSeismoFull(ctx, s, harness)
	default:
		err = fmt.Errorf("unsupported tool config %q", cfg)
	}

	res.WallTimeMs = math.Round((float64(time.Since(start).Microseconds())/1000.0)*100) / 100
	res.TokensToDiagnosis = tokens
	res.TurnsToDiagnosis = turns
	res.Diagnosis = diag
	if err != nil {
		res.Error = err.Error()
		return res
	}

	acc, spanMatch, modeMatch := ScoreDiagnosis(s, diag)
	res.RootCauseAccuracy = acc
	res.SpanMatch = spanMatch
	res.FailureModeMatch = modeMatch
	res.AgentNativenessScore = ComputeANS(acc, tokens, baselineTokens, turns, harness.SchemaTokens())
	return res
}

func runnerBuildHarness(traceFile, cfg string) (ToolHarness, error) {
	if cfg == ConfigRawBackendMCP {
		return NewRawBackendHarness(traceFile)
	}
	return NewSeismoHarness(traceFile, cfg)
}

type runnerRawSpan struct {
	SpanID         string           `json:"span_id"`
	ParentSpanID   string           `json:"parent_span_id"`
	Name           string           `json:"name"`
	Kind           string           `json:"kind"`
	Model          string           `json:"model"`
	WorkflowNode   string           `json:"workflow_node"`
	StartTime      time.Time        `json:"start_time"`
	EndTime        time.Time        `json:"end_time"`
	TTFTMs         float64          `json:"ttft_ms"`
	Tokens         model.TokenUsage `json:"tokens"`
	Status         string           `json:"status"`
	ErrorSignature string           `json:"error_signature"`
	Input          json.RawMessage  `json:"input"`
	Output         json.RawMessage  `json:"output"`
}

func (s runnerRawSpan) durationMs() float64 {
	if s.EndTime.Before(s.StartTime) {
		return 0
	}
	return float64(s.EndTime.Sub(s.StartTime)) / float64(time.Millisecond)
}

func (s runnerRawSpan) nodeLabel() string {
	if s.WorkflowNode != "" {
		return s.WorkflowNode
	}
	return s.Name
}

func runnerSolveRaw(ctx context.Context, s Scenario, h ToolHarness, profile string) (Diagnosis, int, int, error) {
	var allRaw []json.RawMessage
	totalTokens := 0
	turns := 0

	for page := 1; page <= 20; page++ {
		out, tok, err := h.Call(ctx, "list_observations", map[string]any{"page": page, "limit": rawDefaultPageLimit})
		if err != nil {
			return Diagnosis{}, totalTokens, turns, err
		}
		turns++
		totalTokens += tok

		var resp struct {
			HasMore      bool              `json:"has_more"`
			Observations []json.RawMessage `json:"observations"`
		}
		if err := json.Unmarshal([]byte(out), &resp); err != nil {
			return Diagnosis{}, totalTokens, turns, err
		}
		allRaw = append(allRaw, resp.Observations...)
		if !resp.HasMore || len(resp.Observations) == 0 {
			break
		}
	}

	// Simulate realistic context-rot truncation for smaller model context budgets.
	window := 0
	switch profile {
	case ProfileLegacySmall:
		window = runnerLegacyWindowTokens
	case ProfileMidTier:
		window = runnerMidTierWindowTokens
	}

	visible := make([]runnerRawSpan, 0, len(allRaw))
	usedTokens := h.SchemaTokens()
	for _, raw := range allRaw {
		spanTok := profiler.EstimateTokens(string(raw))
		if window > 0 && usedTokens+spanTok > window {
			break
		}
		usedTokens += spanTok
		var sp runnerRawSpan
		if err := json.Unmarshal(raw, &sp); err == nil {
			visible = append(visible, sp)
		}
	}

	diag := runnerAnalyzeRawSpans(visible, s.Prompt)
	return diag, totalTokens, turns, nil
}

func runnerAnalyzeRawSpans(spans []runnerRawSpan, prompt string) Diagnosis {
	if len(spans) == 0 {
		return Diagnosis{FailureMode: "unknown", Explanation: "context window exhausted before inspecting spans"}
	}
	intent := runnerPromptIntent(prompt)

	candidates := make(map[string]Diagnosis)

	// 1. Earliest leaf root error (skipping cascading parent wrappers that have error children).
	hasErrorChild := make(map[string]bool)
	for _, sp := range spans {
		if strings.EqualFold(sp.Status, "error") && sp.ParentSpanID != "" {
			hasErrorChild[sp.ParentSpanID] = true
		}
	}
	var rootErr runnerRawSpan
	for _, sp := range spans {
		if !strings.EqualFold(sp.Status, "error") {
			continue
		}
		if rootErr.SpanID == "" {
			rootErr = sp
		}
		if !hasErrorChild[sp.SpanID] {
			rootErr = sp
			break
		}
	}
	if rootErr.SpanID != "" {
		sig := rootErr.ErrorSignature
		if sig == "" {
			sig = rootErr.Name
		}
		candidates["first_root_error"] = Diagnosis{
			CulpritSpanID: rootErr.SpanID,
			FailureMode:   "first_root_error",
			Explanation:   fmt.Sprintf("Root error in span %s (%s) with error_signature=%s", rootErr.SpanID, rootErr.Name, sig),
			Evidence:      []string{rootErr.Name, sig, "status=error"},
		}
	}

	// 2. Silent tool failure inside status=ok output payload.
	for _, sp := range spans {
		if strings.EqualFold(sp.Kind, "tool") && strings.EqualFold(sp.Status, "ok") {
			outStr := runnerRawToText(sp.Output)
			if match, reason := runnerDetectSilentFailure(outStr); match {
				candidates["silent_tool_failure"] = Diagnosis{
					CulpritSpanID: sp.SpanID,
					FailureMode:   "silent_tool_failure",
					Explanation:   fmt.Sprintf("Tool %s (%s) returned status=ok with silent failure payload: %s", sp.Name, sp.SpanID, reason),
					Evidence:      []string{sp.Name, outStr},
				}
				break
			}
		}
	}

	// 3. P95 latency outlier across leaf spans (excluding container agent/workflow/wait spans).
	durs := make([]float64, 0, len(spans))
	for _, sp := range spans {
		if runnerIsContainerKind(sp.Kind) {
			continue
		}
		durs = append(durs, sp.durationMs())
	}
	median := profiler.Percentile(durs, 50)
	var worstLat runnerRawSpan
	worstDur := 0.0
	for _, sp := range spans {
		if runnerIsContainerKind(sp.Kind) {
			continue
		}
		d := sp.durationMs()
		if d > worstDur {
			worstDur = d
			worstLat = sp
		}
	}
	if worstLat.SpanID != "" && worstDur >= 5000 && (median <= 0 || worstDur >= median*5.0) {
		candidates["p95_outlier"] = Diagnosis{
			CulpritSpanID: worstLat.SpanID,
			FailureMode:   "p95_outlier",
			Explanation:   fmt.Sprintf("Latency outlier span %s (%s) took %.0fms (ttft=%.0fms) vs median %.0fms", worstLat.SpanID, worstLat.Name, worstDur, worstLat.TTFTMs, median),
			Evidence:      []string{worstLat.Name, fmt.Sprintf("duration_ms=%.0f", worstDur), fmt.Sprintf("ttft_ms=%.0f", worstLat.TTFTMs)},
		}
	}

	// 4. Cache miss spike on LLM spans.
	var earlySum float64
	earlyCount := 0
	for _, sp := range spans {
		if !strings.EqualFold(sp.Kind, "llm") || sp.Tokens.Input < 1000 {
			continue
		}
		ratio := sp.Tokens.CacheHitRatio()
		if earlyCount < 3 {
			earlySum += ratio
			earlyCount++
			continue
		}
		baseline := earlySum / float64(earlyCount)
		if baseline >= 0.50 && ratio <= 0.15 {
			inStr := runnerRawToText(sp.Input)
			candidates["cache_miss_spike"] = Diagnosis{
				CulpritSpanID: sp.SpanID,
				FailureMode:   "cache_miss_spike",
				Explanation:   fmt.Sprintf("Prompt cache hit dropped from %.0f%% to %.0f%% at span %s (%s); prompt prefix mutated", baseline*100, ratio*100, sp.SpanID, sp.Name),
				Evidence:      []string{sp.Name, fmt.Sprintf("cache_hit=%.0f%%", ratio*100), runnerTruncate(inStr, 240)},
			}
			break
		}
	}

	// 5. Repeated tool/node loop window.
	if sp, label, count := runnerFindLoopWindow(spans); sp.SpanID != "" {
		candidates["loop_window"] = Diagnosis{
			CulpritSpanID: sp.SpanID,
			FailureMode:   "loop_window",
			Explanation:   fmt.Sprintf("Repeated %s loop (%dx) starting at span %s burning excess tokens", label, count, sp.SpanID),
			Evidence:      []string{label, fmt.Sprintf("repetitions=%d", count)},
		}
	}

	return runnerPickBestCandidate(candidates, intent)
}

type runnerBookmark struct {
	Severity  string
	Kind      string
	SpanID    string
	EpisodeID string
	Summary   string
	RawLine   string
}

func runnerSolveTriageOnly(ctx context.Context, s Scenario, h ToolHarness) (Diagnosis, int, int, error) {
	out, tok, err := h.Call(ctx, "triage", nil)
	if err != nil {
		return Diagnosis{}, tok, 1, err
	}
	bookmarks := runnerParseTriageBookmarks(out)
	if len(bookmarks) == 0 {
		return Diagnosis{
			FailureMode: "unknown",
			Explanation: "triage reported no structural anomalies and drill-down tools are disabled",
		}, tok, 1, nil
	}
	b := runnerSelectBookmark(bookmarks, s.Prompt)
	return Diagnosis{
		CulpritSpanID: b.SpanID,
		EpisodeID:     b.EpisodeID,
		FailureMode:   b.Kind,
		Explanation:   fmt.Sprintf("Triage bookmark %s at %s: %s", b.Kind, b.SpanID, b.Summary),
		Evidence:      []string{b.RawLine},
	}, tok, 1, nil
}

func runnerSolveSeismoFull(ctx context.Context, s Scenario, h ToolHarness) (Diagnosis, int, int, error) {
	totalTokens := 0
	turns := 0

	triageOut, tok, err := h.Call(ctx, "triage", nil)
	if err != nil {
		return Diagnosis{}, tok, 1, err
	}
	turns++
	totalTokens += tok

	bookmarks := runnerParseTriageBookmarks(triageOut)
	if len(bookmarks) > 0 {
		b := runnerSelectBookmark(bookmarks, s.Prompt)
		diag := Diagnosis{
			CulpritSpanID: b.SpanID,
			EpisodeID:     b.EpisodeID,
			FailureMode:   b.Kind,
			Explanation:   fmt.Sprintf("Triage bookmark %s at %s: %s", b.Kind, b.SpanID, b.Summary),
			Evidence:      []string{b.RawLine},
		}

		if b.SpanID != "" {
			spanOut, sTok, sErr := h.Call(ctx, "span", map[string]any{"span_id": b.SpanID})
			if sErr == nil {
				turns++
				totalTokens += sTok
				var detail profiler.SpanDetail
				if json.Unmarshal([]byte(spanOut), &detail) == nil {
					if detail.EpisodeID != "" && diag.EpisodeID == "" {
						diag.EpisodeID = detail.EpisodeID
					}
					diag.Explanation = runnerEnrichSpanExplanation(b, detail)
					diag.Evidence = append(diag.Evidence, runnerSpanEvidence(detail)...)
				}
			}
			if b.Kind == string(model.AnomalyCacheMissSpike) {
				sliceOut, slTok, slErr := h.Call(ctx, "slice", map[string]any{"span_id": b.SpanID, "max_bytes": 512})
				if slErr == nil {
					turns++
					totalTokens += slTok
					var sl ingest.PayloadSlice
					if json.Unmarshal([]byte(sliceOut), &sl) == nil && sl.InputSlice != "" {
						diag.Explanation += "; input slice: " + runnerTruncate(sl.InputSlice, 180)
						diag.Evidence = append(diag.Evidence, runnerTruncate(sl.InputSlice, 200))
					}
				}
			}
		}
		return diag, totalTokens, turns, nil
	}

	// No structural anomaly bookmarks: drill down with SQL + bounded Zoom 3 slice for silent failures.
	diag, addTok, addTurns, err := runnerFindSilentFailureViaSeismo(ctx, s.Prompt, h)
	return diag, totalTokens + addTok, turns + addTurns, err
}

func runnerSolveNoBookmarks(ctx context.Context, s Scenario, h ToolHarness) (Diagnosis, int, int, error) {
	totalTokens := 0
	turns := 0

	triageOut, tok, err := h.Call(ctx, "triage", nil)
	if err != nil {
		return Diagnosis{}, tok, 1, err
	}
	turns++
	totalTokens += tok

	intent := runnerPromptIntent(s.Prompt)
	hasErrors := !strings.Contains(triageOut, "errors=0")

	// Step 1: check error groups when errors exist or prompt asks about errors.
	if hasErrors || intent == "first_root_error" {
		errOut, eTok, eErr := h.Call(ctx, "errors", nil)
		if eErr == nil {
			turns++
			totalTokens += eTok
			var groups []profiler.ErrorGroup
			if json.Unmarshal([]byte(errOut), &groups) == nil && len(groups) > 0 {
				root := groups[0]
				for _, g := range groups {
					if g.IsRootCause {
						root = g
						break
					}
				}
				diag := Diagnosis{
					CulpritSpanID: root.FirstSpanID,
					EpisodeID:     root.EpisodeID,
					FailureMode:   "first_root_error",
					Explanation:   fmt.Sprintf("Root error %s (%dx) originated at span %s in %s", root.Signature, root.Count, root.FirstSpanID, root.EpisodeID),
					Evidence:      append([]string{root.Signature}, root.AffectedNodes...),
				}
				if spanOut, sTok, sErr := h.Call(ctx, "span", map[string]any{"span_id": root.FirstSpanID}); sErr == nil {
					turns++
					totalTokens += sTok
					var detail profiler.SpanDetail
					if json.Unmarshal([]byte(spanOut), &detail) == nil {
						diag.Evidence = append(diag.Evidence, runnerSpanEvidence(detail)...)
					}
				}
				return diag, totalTokens, turns, nil
			}
		}
	}

	// Step 2: inspect state graph for loops.
	graphOut, gTok, gErr := h.Call(ctx, "graph", nil)
	if gErr == nil {
		turns++
		totalTokens += gTok
		var edges []model.StateEdge
		if json.Unmarshal([]byte(graphOut), &edges) == nil {
			var hotEdge model.StateEdge
			for _, e := range edges {
				if e.Count >= 10 && e.Count > hotEdge.Count {
					hotEdge = e
				}
			}
			if hotEdge.Count >= 10 && (intent == "" || intent == "loop_window") {
				node := hotEdge.From
				if node == "" {
					node = hotEdge.To
				}
				q := fmt.Sprintf("SELECT span_id, name, total_tokens FROM spans WHERE name = '%s' ORDER BY start_time ASC LIMIT 5", strings.ReplaceAll(node, "'", ""))
				sqlOut, qTok, qErr := h.Call(ctx, "sql", map[string]any{"query": q})
				if qErr == nil {
					turns++
					totalTokens += qTok
					if spanID := runnerFirstSQLString(sqlOut, "span_id"); spanID != "" {
						return Diagnosis{
							CulpritSpanID: spanID,
							FailureMode:   "loop_window",
							Explanation:   fmt.Sprintf("State graph loop %s -> %s (%dx, %d tokens) started at span %s", hotEdge.From, hotEdge.To, hotEdge.Count, hotEdge.TotalTokens, spanID),
							Evidence:      []string{hotEdge.From, hotEdge.To, fmt.Sprintf("count=%d", hotEdge.Count)},
						}, totalTokens, turns, nil
					}
				}
			}
		}
	}

	// Step 3: inspect duration hotspots for p95 latency outliers.
	if intent == "" || intent == "p95_outlier" {
		hsOut, hTok, hErr := h.Call(ctx, "hotspots", map[string]any{"by": "duration", "limit": 10})
		if hErr == nil {
			turns++
			totalTokens += hTok
			var hs []profiler.Hotspot
			if json.Unmarshal([]byte(hsOut), &hs) == nil && len(hs) >= 2 {
				var active []profiler.Hotspot
				for _, item := range hs {
					if !runnerIsContainerKind(string(item.Kind)) {
						active = append(active, item)
					}
				}
				if len(active) >= 2 && active[0].DurationMs >= 5000 && active[0].DurationMs >= active[len(active)-1].DurationMs*5.0 {
					top := active[0]
					diag := Diagnosis{
						CulpritSpanID: top.SpanID,
						FailureMode:   "p95_outlier",
						Explanation:   fmt.Sprintf("Duration hotspot %s (%s) took %.0fms vs %.0fms peers", top.SpanID, top.Key, top.DurationMs, active[len(active)-1].DurationMs),
						Evidence:      []string{top.Key, fmt.Sprintf("duration_ms=%.0f", top.DurationMs)},
					}
					if spanOut, sTok, sErr := h.Call(ctx, "span", map[string]any{"span_id": top.SpanID}); sErr == nil {
						turns++
						totalTokens += sTok
						var detail profiler.SpanDetail
						if json.Unmarshal([]byte(spanOut), &detail) == nil {
							diag.Explanation = fmt.Sprintf("Latency outlier %s (%s) took %.0fms (ttft=%.0fms)", top.SpanID, detail.Header.Name, detail.DurationMs, detail.Header.TTFTMs)
							diag.Evidence = append(diag.Evidence, runnerSpanEvidence(detail)...)
						}
					}
					return diag, totalTokens, turns, nil
				}
			}
		}
	}

	// Step 4: inspect LLM cache hit ratio over time via SQL.
	sqlOut, qTok, qErr := h.Call(ctx, "sql", map[string]any{
		"query": "SELECT span_id, name, input_tokens, cached_tokens, cache_hit_ratio FROM spans WHERE kind = 'llm' ORDER BY start_time ASC",
		"limit": 50,
	})
	if qErr == nil {
		turns++
		totalTokens += qTok
		if spanID, name, dropInfo := runnerDetectCacheDropSQL(sqlOut); spanID != "" {
			diag := Diagnosis{
				CulpritSpanID: spanID,
				FailureMode:   "cache_miss_spike",
				Explanation:   fmt.Sprintf("Cache hit ratio collapsed at span %s (%s): %s", spanID, name, dropInfo),
				Evidence:      []string{name, dropInfo},
			}
			if sliceOut, slTok, slErr := h.Call(ctx, "slice", map[string]any{"span_id": spanID, "max_bytes": 512}); slErr == nil {
				turns++
				totalTokens += slTok
				var sl ingest.PayloadSlice
				if json.Unmarshal([]byte(sliceOut), &sl) == nil && sl.InputSlice != "" {
					diag.Explanation += "; input slice: " + runnerTruncate(sl.InputSlice, 180)
					diag.Evidence = append(diag.Evidence, runnerTruncate(sl.InputSlice, 200))
				}
			}
			return diag, totalTokens, turns, nil
		}
	}

	// Step 5: fall back to Zoom 3 silent tool failure inspection.
	diag, addTok, addTurns, err := runnerFindSilentFailureViaSeismo(ctx, s.Prompt, h)
	return diag, totalTokens + addTok, turns + addTurns, err
}

func runnerFindSilentFailureViaSeismo(ctx context.Context, prompt string, h ToolHarness) (Diagnosis, int, int, error) {
	totalTokens := 0
	turns := 0

	sqlOut, tok, err := h.Call(ctx, "sql", map[string]any{
		"query": "SELECT span_id, name, kind, status FROM spans WHERE kind = 'tool' ORDER BY start_time ASC",
		"limit": 40,
	})
	if err != nil {
		return Diagnosis{FailureMode: "unknown", Explanation: "sql tool query failed"}, tok, 1, err
	}
	turns++
	totalTokens += tok

	var qr profiler.QueryResult
	if err := json.Unmarshal([]byte(sqlOut), &qr); err != nil {
		return Diagnosis{FailureMode: "unknown", Explanation: "could not parse sql result"}, totalTokens, turns, nil
	}

	type toolRow struct {
		spanID string
		name   string
	}
	var prioritized, rest []toolRow
	promptLower := strings.ToLower(prompt)
	for _, row := range qr.Rows {
		if len(row) < 2 {
			continue
		}
		sid, _ := row[0].(string)
		name, _ := row[1].(string)
		if sid == "" {
			continue
		}
		tr := toolRow{spanID: sid, name: name}
		if name != "" && strings.Contains(promptLower, strings.ToLower(name)) {
			prioritized = append(prioritized, tr)
		} else {
			rest = append(rest, tr)
		}
	}

	candidates := append(prioritized, rest...)
	if len(candidates) > 12 {
		candidates = candidates[:12]
	}

	for _, cand := range candidates {
		sliceOut, sTok, sErr := h.Call(ctx, "slice", map[string]any{"span_id": cand.spanID, "max_bytes": 1024})
		if sErr != nil {
			continue
		}
		turns++
		totalTokens += sTok

		var sl ingest.PayloadSlice
		if err := json.Unmarshal([]byte(sliceOut), &sl); err != nil {
			continue
		}
		if ok, reason := runnerDetectSilentFailure(sl.OutputSlice); ok {
			return Diagnosis{
				CulpritSpanID: cand.spanID,
				FailureMode:   "silent_tool_failure",
				Explanation:   fmt.Sprintf("Tool %s (%s) returned status=ok with silent failure: %s", cand.name, cand.spanID, reason),
				Evidence:      []string{cand.name, sl.OutputSlice},
			}, totalTokens, turns, nil
		}
	}

	return Diagnosis{
		FailureMode: "unknown",
		Explanation: "no silent tool failure found in inspected tool slices",
	}, totalTokens, turns, nil
}

func runnerParseTriageBookmarks(out string) []runnerBookmark {
	lines := strings.Split(out, "\n")
	var bookmarks []runnerBookmark
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		m := runnerBookmarkRe.FindStringSubmatch(trimmed)
		if len(m) != 5 {
			continue
		}
		ref := m[3]
		spanID, epID := ref, ""
		if parts := strings.SplitN(ref, "/", 2); len(parts) == 2 {
			spanID = parts[0]
			epID = parts[1]
		} else if strings.HasPrefix(ref, "ep-") {
			spanID = ""
			epID = ref
		}
		bookmarks = append(bookmarks, runnerBookmark{
			Severity:  m[1],
			Kind:      m[2],
			SpanID:    spanID,
			EpisodeID: epID,
			Summary:   m[4],
			RawLine:   trimmed,
		})
	}
	return bookmarks
}

func runnerSelectBookmark(bookmarks []runnerBookmark, prompt string) runnerBookmark {
	intent := runnerPromptIntent(prompt)
	if intent != "" {
		for _, b := range bookmarks {
			if strings.EqualFold(b.Kind, intent) {
				return b
			}
		}
	}
	for _, b := range bookmarks {
		if b.Severity == "high" && b.SpanID != "" {
			return b
		}
	}
	return bookmarks[0]
}

func runnerPromptIntent(prompt string) string {
	p := strings.ToLower(prompt)
	switch {
	case strings.Contains(p, "cache") || strings.Contains(p, "prefix"):
		return "cache_miss_spike"
	case strings.Contains(p, "p95") || strings.Contains(p, "latency") || strings.Contains(p, "slow") || strings.Contains(p, "ttft"):
		return "p95_outlier"
	case strings.Contains(p, "loop") || strings.Contains(p, "repeat") || strings.Contains(p, "runaway"):
		return "loop_window"
	case strings.Contains(p, "silent") || strings.Contains(p, "stale") || strings.Contains(p, "empty") || strings.Contains(p, "inventory"):
		return "silent_tool_failure"
	case strings.Contains(p, "error") || strings.Contains(p, "timeout") || strings.Contains(p, "fail") || strings.Contains(p, "cascad"):
		return "first_root_error"
	default:
		return ""
	}
}

func runnerPickBestCandidate(candidates map[string]Diagnosis, intent string) Diagnosis {
	if intent != "" {
		if d, ok := candidates[intent]; ok {
			return d
		}
	}
	priority := []string{"first_root_error", "silent_tool_failure", "loop_window", "cache_miss_spike", "p95_outlier"}
	for _, k := range priority {
		if d, ok := candidates[k]; ok {
			return d
		}
	}
	return Diagnosis{FailureMode: "unknown", Explanation: "no fault signature detected in visible spans"}
}

func runnerDetectSilentFailure(output string) (bool, string) {
	lower := strings.ToLower(output)
	markers := []string{
		"upstream_index_stale",
		"stale",
		`"rows":0`,
		`"rows": 0`,
		`"warning"`,
		"degraded",
	}
	for _, m := range markers {
		if strings.Contains(lower, m) {
			return true, runnerTruncate(strings.TrimSpace(output), 180)
		}
	}
	return false, ""
}

func runnerFindLoopWindow(spans []runnerRawSpan) (runnerRawSpan, string, int) {
	type counts struct {
		first runnerRawSpan
		total int
	}
	byLabel := make(map[string]*counts)
	for _, sp := range spans {
		if strings.EqualFold(sp.Kind, "wait") || strings.EqualFold(sp.Kind, "agent") || strings.EqualFold(sp.Kind, "workflow") {
			continue
		}
		label := sp.nodeLabel()
		if label == "" {
			continue
		}
		c, ok := byLabel[label]
		if !ok {
			c = &counts{first: sp}
			byLabel[label] = c
		}
		c.total++
	}

	var bestLabel string
	var best *counts
	keys := make([]string, 0, len(byLabel))
	for k := range byLabel {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		c := byLabel[k]
		if c.total < 10 {
			continue
		}
		if best == nil || c.total > best.total || (c.total == best.total && c.first.StartTime.Before(best.first.StartTime)) {
			best = c
			bestLabel = k
		}
	}
	if best == nil {
		return runnerRawSpan{}, "", 0
	}
	return best.first, bestLabel, best.total
}

func runnerIsContainerKind(kind string) bool {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "wait", "agent", "workflow":
		return true
	default:
		return false
	}
}

func runnerDetectCacheDropSQL(sqlOut string) (string, string, string) {
	var qr profiler.QueryResult
	if err := json.Unmarshal([]byte(sqlOut), &qr); err != nil {
		return "", "", ""
	}
	var earlySum float64
	earlyCount := 0
	for _, row := range qr.Rows {
		if len(row) < 5 {
			continue
		}
		sid, _ := row[0].(string)
		name, _ := row[1].(string)
		inTok, _ := row[2].(float64)
		ratio, _ := row[4].(float64)
		if inTok < 1000 {
			continue
		}
		if earlyCount < 3 {
			earlySum += ratio
			earlyCount++
			continue
		}
		baseline := earlySum / float64(earlyCount)
		if baseline >= 0.50 && ratio <= 0.15 {
			return sid, name, fmt.Sprintf("cache_hit_ratio dropped from %.0f%% to %.0f%%", baseline*100, ratio*100)
		}
	}
	return "", "", ""
}

func runnerFirstSQLString(sqlOut, col string) string {
	var qr profiler.QueryResult
	if err := json.Unmarshal([]byte(sqlOut), &qr); err != nil || len(qr.Rows) == 0 {
		return ""
	}
	idx := -1
	for i, c := range qr.Columns {
		if c == col {
			idx = i
			break
		}
	}
	if idx < 0 || idx >= len(qr.Rows[0]) {
		return ""
	}
	s, _ := qr.Rows[0][idx].(string)
	return s
}

func runnerEnrichSpanExplanation(b runnerBookmark, detail profiler.SpanDetail) string {
	h := detail.Header
	parts := []string{
		fmt.Sprintf("%s at span %s (%s)", b.Kind, h.SpanID, h.Name),
	}
	if h.ErrorSignature != "" {
		parts = append(parts, "error_signature="+h.ErrorSignature)
	}
	if detail.DurationMs >= 1000 {
		parts = append(parts, fmt.Sprintf("duration=%.0fms", detail.DurationMs))
	}
	if h.TTFTMs > 0 {
		parts = append(parts, fmt.Sprintf("ttft=%.0fms", h.TTFTMs))
	}
	if h.Tokens.Total() > 0 {
		parts = append(parts, fmt.Sprintf("tokens=%d cache=%.0f%%", h.Tokens.Total(), h.Tokens.CacheHitRatio()*100))
	}
	if b.Summary != "" {
		parts = append(parts, b.Summary)
	}
	return strings.Join(parts, "; ")
}

func runnerSpanEvidence(detail profiler.SpanDetail) []string {
	h := detail.Header
	ev := []string{h.Name}
	if h.ErrorSignature != "" {
		ev = append(ev, h.ErrorSignature)
	}
	if detail.EpisodeID != "" {
		ev = append(ev, detail.EpisodeID)
	}
	if h.TTFTMs > 0 {
		ev = append(ev, fmt.Sprintf("ttft_ms=%.0f", h.TTFTMs))
	}
	return ev
}

func runnerRawToText(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	return trimmed
}

func runnerTruncate(s string, maxLen int) string {
	if len(s) <= maxLen || maxLen <= 3 {
		return s
	}
	return s[:maxLen-3] + "..."
}

func runnerClamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}
