package eval

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/Medhansh404/seismo/internal/mcp"
	"github.com/Medhansh404/seismo/internal/profiler"
)

const rawDefaultPageLimit = 25

// ToolHarness abstracts an MCP tool backend for offline and live evaluation runs.
type ToolHarness interface {
	Name() string
	SchemaTokens() int
	ToolNames() []string
	Call(ctx context.Context, tool string, args map[string]any) (output string, tokens int, err error)
}

// RawBackendHarness simulates an unfiltered upstream observability CRUD MCP server.
type RawBackendHarness struct {
	traceFile    string
	traceID      string
	rawSpans     []json.RawMessage
	bySpanID     map[string]json.RawMessage
	tools        []mcp.Tool
	schemaTokens int
}

// NewRawBackendHarness loads raw span JSON from traceFile to simulate a raw observability MCP.
func NewRawBackendHarness(traceFile string) (*RawBackendHarness, error) {
	if strings.TrimSpace(traceFile) == "" {
		return nil, errors.New("trace file path is required")
	}
	rawSpans, traceID, byID, err := harnessLoadRawSpans(traceFile)
	if err != nil {
		return nil, err
	}
	tools := harnessRawToolDefinitions()
	schemaTokens, err := harnessMeasureSchemaTokens(tools)
	if err != nil {
		return nil, err
	}
	return &RawBackendHarness{
		traceFile:    traceFile,
		traceID:      traceID,
		rawSpans:     rawSpans,
		bySpanID:     byID,
		tools:        tools,
		schemaTokens: schemaTokens,
	}, nil
}

// Name returns the ablation configuration identifier for the raw backend MCP.
func (h *RawBackendHarness) Name() string {
	return ConfigRawBackendMCP
}

// SchemaTokens returns the estimated token overhead of the raw CRUD tool definitions.
func (h *RawBackendHarness) SchemaTokens() int {
	return h.schemaTokens
}

// ToolNames returns the list of raw CRUD tool names exposed by this harness.
func (h *RawBackendHarness) ToolNames() []string {
	names := make([]string, len(h.tools))
	for i, t := range h.tools {
		names[i] = t.Name
	}
	return names
}

// Call executes one simulated raw CRUD MCP tool call and returns output and estimated tokens.
func (h *RawBackendHarness) Call(_ context.Context, tool string, args map[string]any) (string, int, error) {
	switch tool {
	case "list_traces":
		payload := map[string]any{
			"data": []map[string]any{
				{
					"id":                h.traceID,
					"observation_count": len(h.rawSpans),
					"source":            h.traceFile,
				},
			},
			"meta": map[string]any{"page": 1, "limit": 20, "total_items": 1},
		}
		return harnessMarshalOutput(payload)

	case "get_trace":
		payload := map[string]any{
			"id":           h.traceID,
			"observations": h.rawSpans,
		}
		return harnessMarshalOutput(payload)

	case "list_observations":
		limit := harnessIntArg(args, "limit", rawDefaultPageLimit)
		if limit <= 0 {
			limit = rawDefaultPageLimit
		}
		page := harnessIntArg(args, "page", 1)
		if page <= 0 {
			page = 1
		}
		offset := (page - 1) * limit
		if v := harnessIntArg(args, "offset", -1); v >= 0 {
			offset = v
		}
		total := len(h.rawSpans)
		var items []json.RawMessage
		if offset < total {
			end := offset + limit
			if end > total {
				end = total
			}
			items = h.rawSpans[offset:end]
		} else {
			items = []json.RawMessage{}
		}
		hasMore := offset+len(items) < total
		payload := map[string]any{
			"trace_id":     h.traceID,
			"page":         page,
			"limit":        limit,
			"offset":       offset,
			"total":        total,
			"has_more":     hasMore,
			"observations": items,
		}
		return harnessMarshalOutput(payload)

	case "get_observation":
		id := harnessStringArg(args, "observation_id")
		if id == "" {
			id = harnessStringArg(args, "span_id")
		}
		if id == "" {
			return "", 0, errors.New("observation_id is required")
		}
		raw, ok := h.bySpanID[id]
		if !ok {
			return "", 0, fmt.Errorf("observation %q not found", id)
		}
		out := string(raw)
		return out, profiler.EstimateTokens(out), nil

	case "list_scores", "list_prompts", "list_datasets", "list_sessions":
		return harnessMarshalOutput(map[string]any{"data": []any{}, "meta": map[string]any{"total_items": 0}})

	case "create_score":
		return harnessMarshalOutput(map[string]any{"status": "read_only_disabled"})

	case "get_prompt":
		return harnessMarshalOutput(map[string]any{"name": harnessStringArg(args, "name"), "prompt": ""})

	case "get_metrics":
		return harnessMarshalOutput(map[string]any{"trace_id": h.traceID, "observation_count": len(h.rawSpans)})

	case "get_observation_filter_schema":
		return harnessMarshalOutput(map[string]any{
			"fields": []string{"trace_id", "type", "name", "level", "model", "start_time", "end_time", "parent_observation_id"},
		})

	default:
		return "", 0, fmt.Errorf("unknown raw backend tool %q", tool)
	}
}

// SeismoHarness drives the real seismo MCP dispatcher under a specific ablation configuration.
type SeismoHarness struct {
	cfg          string
	dispatcher   *mcp.Dispatcher
	tools        []mcp.Tool
	allowed      map[string]bool
	schemaTokens int
}

// NewSeismoHarness creates a SeismoHarness for traceFile under one of the seismo ablation configs.
func NewSeismoHarness(traceFile string, cfg string) (*SeismoHarness, error) {
	if strings.TrimSpace(traceFile) == "" {
		return nil, errors.New("trace file path is required")
	}
	if _, err := os.Stat(traceFile); err != nil {
		return nil, fmt.Errorf("stat trace file %q: %w", traceFile, err)
	}

	allTools := mcp.ToolDefinitions()
	var exposed []mcp.Tool
	switch cfg {
	case ConfigSeismoTriageOnly:
		for _, t := range allTools {
			if t.Name == "triage" {
				exposed = append(exposed, t)
			}
		}
	case ConfigSeismoNoBookmarks, ConfigSeismoFullRedacted, ConfigSeismoFullUnredacted:
		exposed = append(exposed, allTools...)
	default:
		return nil, fmt.Errorf("unsupported seismo harness config %q", cfg)
	}

	allowed := make(map[string]bool, len(exposed))
	for _, t := range exposed {
		allowed[t.Name] = true
	}
	schemaTokens, err := harnessMeasureSchemaTokens(exposed)
	if err != nil {
		return nil, err
	}

	return &SeismoHarness{
		cfg:          cfg,
		dispatcher:   mcp.NewDispatcher(mcp.ServerConfig{DefaultFile: traceFile}),
		tools:        exposed,
		allowed:      allowed,
		schemaTokens: schemaTokens,
	}, nil
}

// Name returns the seismo ablation configuration identifier.
func (h *SeismoHarness) Name() string {
	return h.cfg
}

// SchemaTokens returns the exact estimated token overhead of the exposed seismo MCP schemas.
func (h *SeismoHarness) SchemaTokens() int {
	return h.schemaTokens
}

// ToolNames returns the names of the seismo MCP tools exposed in this ablation config.
func (h *SeismoHarness) ToolNames() []string {
	names := make([]string, len(h.tools))
	for i, t := range h.tools {
		names[i] = t.Name
	}
	return names
}

// Call dispatches a real seismo MCP tool call and applies config-specific ablation behavior.
func (h *SeismoHarness) Call(ctx context.Context, tool string, args map[string]any) (string, int, error) {
	if !h.allowed[tool] {
		return "", 0, fmt.Errorf("tool %q is disabled in config %q", tool, h.cfg)
	}

	callArgs := make(map[string]any, len(args)+1)
	for k, v := range args {
		callArgs[k] = v
	}
	if tool == "slice" {
		switch h.cfg {
		case ConfigSeismoFullRedacted:
			callArgs["no_redact"] = false
		case ConfigSeismoFullUnredacted:
			callArgs["no_redact"] = true
		}
	}

	rawArgs, err := json.Marshal(callArgs)
	if err != nil {
		return "", 0, fmt.Errorf("encode args for %q: %w", tool, err)
	}

	res := h.dispatcher.Call(ctx, tool, rawArgs)
	var b strings.Builder
	for i, c := range res.Content {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(c.Text)
	}
	out := b.String()
	if res.IsError {
		return "", 0, errors.New(out)
	}

	if h.cfg == ConfigSeismoNoBookmarks && tool == "triage" {
		out = harnessStripTriageBookmarks(out, harnessStringArg(callArgs, "format"))
	}
	return out, profiler.EstimateTokens(out), nil
}

func harnessStripTriageBookmarks(out, format string) string {
	if strings.EqualFold(strings.TrimSpace(format), "json") {
		var obj map[string]any
		if err := json.Unmarshal([]byte(out), &obj); err == nil {
			delete(obj, "anomalies")
			if b, err := json.Marshal(obj); err == nil {
				return string(b)
			}
		}
		return out
	}

	lines := strings.Split(out, "\n")
	kept := make([]string, 0, len(lines))
	inAnomalies := false
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "Anomalies") {
			inAnomalies = true
			continue
		}
		if inAnomalies {
			if strings.HasPrefix(trimmed, "Next:") {
				inAnomalies = false
				kept = append(kept, line)
			}
			continue
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}

func harnessMeasureSchemaTokens(tools []mcp.Tool) (int, error) {
	b, err := json.Marshal(tools)
	if err != nil {
		return 0, fmt.Errorf("marshal tool schemas: %w", err)
	}
	return profiler.EstimateTokens(string(b)), nil
}

func harnessMarshalOutput(v any) (string, int, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", 0, err
	}
	out := string(b)
	return out, profiler.EstimateTokens(out), nil
}

func harnessIntArg(args map[string]any, key string, fallback int) int {
	if args == nil {
		return fallback
	}
	v, ok := args[key]
	if !ok || v == nil {
		return fallback
	}
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	default:
		return fallback
	}
}

func harnessStringArg(args map[string]any, key string) string {
	if args == nil {
		return ""
	}
	s, _ := args[key].(string)
	return strings.TrimSpace(s)
}

func harnessLoadRawSpans(path string) ([]json.RawMessage, string, map[string]json.RawMessage, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, "", nil, fmt.Errorf("open trace file %q: %w", path, err)
	}
	defer f.Close()

	br := bufio.NewReader(f)
	first, err := harnessPeekNonSpace(br)
	if errors.Is(err, io.EOF) {
		return nil, "", nil, fmt.Errorf("trace file %q is empty", path)
	}
	if err != nil {
		return nil, "", nil, fmt.Errorf("read trace file %q: %w", path, err)
	}

	var spans []json.RawMessage
	dec := json.NewDecoder(br)
	if first == '[' {
		if err := dec.Decode(&spans); err != nil {
			return nil, "", nil, fmt.Errorf("decode trace array %q: %w", path, err)
		}
	} else {
		for {
			var raw json.RawMessage
			err := dec.Decode(&raw)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, "", nil, fmt.Errorf("decode trace jsonl %q: %w", path, err)
			}
			var wrapper struct {
				SpanID string            `json:"span_id"`
				Spans  []json.RawMessage `json:"spans"`
			}
			if err := json.Unmarshal(raw, &wrapper); err == nil && wrapper.SpanID == "" && len(wrapper.Spans) > 0 {
				spans = append(spans, wrapper.Spans...)
				continue
			}
			spans = append(spans, raw)
		}
	}

	byID := make(map[string]json.RawMessage, len(spans))
	traceID := ""
	for _, raw := range spans {
		var meta struct {
			SpanID  string `json:"span_id"`
			TraceID string `json:"trace_id"`
		}
		if err := json.Unmarshal(raw, &meta); err == nil {
			if meta.SpanID != "" {
				byID[meta.SpanID] = raw
			}
			if traceID == "" && meta.TraceID != "" {
				traceID = meta.TraceID
			}
		}
	}
	if traceID == "" {
		traceID = "unknown"
	}
	return spans, traceID, byID, nil
}

func harnessPeekNonSpace(br *bufio.Reader) (byte, error) {
	for {
		b, err := br.ReadByte()
		if err != nil {
			return 0, err
		}
		switch b {
		case ' ', '\t', '\r', '\n':
			continue
		default:
			if err := br.UnreadByte(); err != nil {
				return 0, err
			}
			return b, nil
		}
	}
}

func harnessRawToolDefinitions() []mcp.Tool {
	return []mcp.Tool{
		{
			Name:        "list_traces",
			Description: "List historical execution traces with pagination, timestamp bounds, tag filters, user/session attribution, release version matching, environment scoping, and full metadata records.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"page":{"type":"integer","description":"1-indexed page number for paginated trace listings."},"limit":{"type":"integer","description":"Maximum number of trace records to return per page (default 50, max 100)."},"user_id":{"type":"string","description":"Filter traces associated with a specific end-user identifier."},"session_id":{"type":"string","description":"Filter traces belonging to a multi-turn session identifier."},"name":{"type":"string","description":"Exact or prefix match on the top-level trace name."},"tags":{"type":"array","items":{"type":"string"},"description":"Require all specified tag strings to be present on matching traces."},"from_timestamp":{"type":"string","description":"ISO-8601 UTC lower bound for trace start timestamp."},"to_timestamp":{"type":"string","description":"ISO-8601 UTC upper bound for trace start timestamp."},"order_by":{"type":"string","description":"Sort expression such as timestamp.desc, latency.desc, or total_cost.desc."},"environment":{"type":"string","description":"Deployment environment label such as production, staging, or evaluation."}}}`),
		},
		{
			Name:        "get_trace",
			Description: "Retrieve a complete trace object by trace_id including all nested observations, generations, spans, events, raw prompt inputs, raw model completions, tool call payloads, scores, and metadata.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"trace_id":{"type":"string","description":"Unique trace identifier to fetch with all child observations and payloads."},"include_observations":{"type":"boolean","description":"When true, embeds full observation objects with raw input/output payloads."},"include_scores":{"type":"boolean","description":"When true, attaches all evaluation scores linked to this trace."},"include_metadata":{"type":"boolean","description":"When true, returns arbitrary key-value metadata dictionaries on every observation."},"fields":{"type":"array","items":{"type":"string"},"description":"Optional projection list of observation fields; defaults to returning all raw fields."}},"required":["trace_id"]}`),
		},
		{
			Name:        "list_observations",
			Description: "Query paginated observations (LLM generations, tool spans, retriever calls, and workflow events) with raw input/output payloads, token usage, latency, model parameters, and parent linkage.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"trace_id":{"type":"string","description":"Filter observations belonging to a single trace identifier."},"parent_observation_id":{"type":"string","description":"Filter direct children of a specific parent observation."},"type":{"type":"string","description":"Observation type filter: GENERATION, SPAN, or EVENT."},"name":{"type":"string","description":"Filter observations by exact span or tool name."},"level":{"type":"string","description":"Severity level filter: DEBUG, DEFAULT, WARNING, or ERROR."},"model":{"type":"string","description":"Filter LLM generation observations by provider model name."},"page":{"type":"integer","description":"1-indexed page number for paginated observation results."},"limit":{"type":"integer","description":"Number of raw observations per page (default 25, max 100)."},"offset":{"type":"integer","description":"Zero-based record offset overriding page when supplied."},"from_start_time":{"type":"string","description":"ISO-8601 lower bound on observation start time."},"to_start_time":{"type":"string","description":"ISO-8601 upper bound on observation start time."}}}`),
		},
		{
			Name:        "get_observation",
			Description: "Fetch a single observation record by observation_id including its full raw prompt input, raw completion output, model parameters, usage breakdown, status message, and nested metadata.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"observation_id":{"type":"string","description":"Unique observation or span identifier to retrieve."},"trace_id":{"type":"string","description":"Optional parent trace identifier used for shard routing."},"include_raw_payload":{"type":"boolean","description":"Include full unredacted input and output JSON payloads (default true)."}},"required":["observation_id"]}`),
		},
		{
			Name:        "list_scores",
			Description: "List numeric, categorical, or boolean evaluation scores attached to traces or observations with source, evaluator name, comment, timestamp, and config reference.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"trace_id":{"type":"string","description":"Filter scores attached to a specific trace identifier."},"observation_id":{"type":"string","description":"Filter scores attached to a specific observation identifier."},"name":{"type":"string","description":"Score metric name such as accuracy, hallucination, or latency_grade."},"source":{"type":"string","description":"Score origin: API, ANNOTATION, or EVAL."},"data_type":{"type":"string","description":"Score value type: NUMERIC, CATEGORICAL, or BOOLEAN."},"page":{"type":"integer","description":"1-indexed page number."},"limit":{"type":"integer","description":"Maximum score records per page."}}}`),
		},
		{
			Name:        "create_score",
			Description: "Create or upsert an evaluation score annotation on a trace or observation for downstream quality dashboards and regression gates.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"trace_id":{"type":"string","description":"Target trace identifier to score."},"observation_id":{"type":"string","description":"Optional target observation identifier within the trace."},"name":{"type":"string","description":"Name of the score metric."},"value":{"type":"number","description":"Numeric score value."},"string_value":{"type":"string","description":"Categorical label when data_type is CATEGORICAL."},"comment":{"type":"string","description":"Free-form rationale explaining the assigned score."},"config_id":{"type":"string","description":"Optional score configuration schema identifier."}},"required":["trace_id","name"]}`),
		},
		{
			Name:        "list_prompts",
			Description: "List versioned prompt templates managed in the observability registry with labels, tags, model configs, and last-updated timestamps.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"name":{"type":"string","description":"Filter prompt templates by exact name."},"label":{"type":"string","description":"Filter prompts by deployment label such as production or latest."},"tag":{"type":"string","description":"Filter prompts containing the specified tag."},"page":{"type":"integer","description":"1-indexed page number."},"limit":{"type":"integer","description":"Maximum prompt definitions per page."}}}`),
		},
		{
			Name:        "get_prompt",
			Description: "Retrieve a specific prompt template version or deployment label including system messages, variables, and associated model parameter defaults.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"name":{"type":"string","description":"Prompt template name in the registry."},"version":{"type":"integer","description":"Explicit integer prompt version number."},"label":{"type":"string","description":"Deployment label such as production or canary."}},"required":["name"]}`),
		},
		{
			Name:        "list_datasets",
			Description: "List evaluation datasets and benchmark item collections stored in the observability workspace with item counts and run metadata.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"name":{"type":"string","description":"Optional dataset name filter."},"page":{"type":"integer","description":"1-indexed page number."},"limit":{"type":"integer","description":"Maximum dataset records per page."}}}`),
		},
		{
			Name:        "list_sessions",
			Description: "List grouped multi-turn user sessions with aggregate trace counts, total latency, cumulative token usage, and total cost.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"from_timestamp":{"type":"string","description":"ISO-8601 UTC start bound for session creation."},"to_timestamp":{"type":"string","description":"ISO-8601 UTC end bound for session creation."},"environment":{"type":"string","description":"Optional deployment environment filter."},"page":{"type":"integer","description":"1-indexed page number."},"limit":{"type":"integer","description":"Maximum session summaries per page."}}}`),
		},
		{
			Name:        "get_metrics",
			Description: "Execute an aggregated metrics query over traces or observations with custom dimensions, time granularity, percentile aggregations, and filter clauses.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"view":{"type":"string","description":"Metrics view to query: traces, observations, or scores-numeric."},"metrics":{"type":"array","items":{"type":"string"},"description":"Aggregations to compute such as count, latency_p95, total_tokens, and total_cost."},"dimensions":{"type":"array","items":{"type":"string"},"description":"Grouping dimensions such as name, model, level, or environment."},"from_timestamp":{"type":"string","description":"ISO-8601 UTC start bound."},"to_timestamp":{"type":"string","description":"ISO-8601 UTC end bound."},"granularity":{"type":"string","description":"Time bucket granularity: minute, hour, day, or week."}}}`),
		},
		{
			Name:        "get_observation_filter_schema",
			Description: "Return the dynamic filterable column schema, operators, and enum values supported by list_observations and get_metrics queries.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"view":{"type":"string","description":"Target query view whose filterable schema should be described."},"include_examples":{"type":"boolean","description":"Include example filter predicates for each supported field."}}}`),
		},
	}
}
