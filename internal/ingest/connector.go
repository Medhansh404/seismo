package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/redact"
)

// ListOptions filters trace discovery queries on external or local connectors.
type ListOptions struct {
	Limit   int
	Since   time.Time
	Project string
}

// TraceMeta summarizes a discoverable trace without loading its spans.
type TraceMeta struct {
	TraceID    string    `json:"trace_id"`
	Name       string    `json:"name,omitempty"`
	Source     string    `json:"source"`
	StartTime  time.Time `json:"start_time"`
	SpanCount  int       `json:"span_count,omitempty"`
	CostUSD    float64   `json:"cost_usd,omitempty"`
	ErrorCount int       `json:"error_count,omitempty"`
}

// RawPayload holds unredacted input/output bodies fetched lazily at Zoom 3.
type RawPayload struct {
	SpanID        string            `json:"span_id"`
	Input         string            `json:"input,omitempty"`
	Output        string            `json:"output,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
	StatusMessage string            `json:"status_message,omitempty"`
	RawJSON       json.RawMessage   `json:"-"`
}

// SliceOptions bounds and optionally disables default redaction for Zoom 3 slices.
type SliceOptions struct {
	MaxBytes      int
	MaxLines      int
	OffsetBytes   int
	MaxTotalBytes int
	NoRedact      bool
	Redactor      *redact.Redactor
}

// SliceTiming reports latency, cache, and token estimates for Zoom 3 slicing.
type SliceTiming struct {
	WindowSelectUs int64 `json:"window_select_us,omitempty"`
	FetchMs        int64 `json:"fetch_ms,omitempty"`
	ExtractUs      int64 `json:"extract_us,omitempty"`
	RedactUs       int64 `json:"redact_us,omitempty"`
	TotalMs        int64 `json:"total_ms,omitempty"`
	CacheHits      int   `json:"cache_hits,omitempty"`
	CacheMisses    int   `json:"cache_misses,omitempty"`
	SpansFetched   int   `json:"spans_fetched,omitempty"`
	TokensEst      int   `json:"tokens_est,omitempty"`
}

// PayloadSlice is the bounded, redacted Zoom 3 output returned to CLI, MCP, or UI.
type PayloadSlice struct {
	SpanID           string         `json:"span_id"`
	SpanName         string         `json:"span_name,omitempty"`
	SpanKind         string         `json:"span_kind,omitempty"`
	Status           string         `json:"status,omitempty"`
	ErrorSignature   string         `json:"error_signature,omitempty"`
	DurationMs       float64        `json:"duration_ms,omitempty"`
	Tokens           int64          `json:"tokens,omitempty"`
	Depth            int            `json:"depth,omitempty"`
	ThinkingSlice    string         `json:"thinking_slice,omitempty"`
	InputSlice       string         `json:"input_slice,omitempty"`
	OutputSlice      string         `json:"output_slice,omitempty"`
	ErrorSlice       string         `json:"error_slice,omitempty"`
	MetadataSlice    string         `json:"metadata_slice,omitempty"`
	InputTruncated   bool           `json:"input_truncated"`
	OutputTruncated  bool           `json:"output_truncated"`
	InputTotalBytes  int            `json:"input_total_bytes"`
	OutputTotalBytes int            `json:"output_total_bytes"`
	RedactedCount    int            `json:"redacted_count"`
	Redacted         bool           `json:"redacted"`
	ExtractedPaths   []string       `json:"extracted_paths,omitempty"`
	Note             string         `json:"note,omitempty"`
	FetchError       string         `json:"fetch_error,omitempty"`
	Descendants      []PayloadSlice `json:"descendants,omitempty"`
	Timing           *SliceTiming   `json:"timing,omitempty"`
}

// HasContent reports whether the slice contains any extracted payload signal.
func (p PayloadSlice) HasContent() bool {
	return p.ThinkingSlice != "" || p.InputSlice != "" || p.OutputSlice != "" || p.ErrorSlice != "" || p.MetadataSlice != ""
}

// PayloadWindow holds an ordered window of Zoom 3 payload slices with cursors and timing.
type PayloadWindow struct {
	AnchorSpanID  string         `json:"anchor_span_id,omitempty"`
	ToSpanID      string         `json:"to_span_id,omitempty"`
	Spans         []PayloadSlice `json:"spans"`
	TotalMatched  int            `json:"total_matched"`
	Truncated     bool           `json:"truncated,omitempty"`
	NextSpanID    string         `json:"next_span_id,omitempty"`
	PrevSpanID    string         `json:"prev_span_id,omitempty"`
	Redacted      bool           `json:"redacted"`
	RedactedCount int            `json:"redacted_count"`
	Timing        SliceTiming    `json:"timing"`
}

// Connector defines the read-only Header-First ingestion contract across backends.
type Connector interface {
	Name() string
	ListTraces(ctx context.Context, opts ListOptions) ([]TraceMeta, error)
	FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error)
	FetchPayload(ctx context.Context, ref model.PayloadRef) (RawPayload, error)
}

// BatchPayloadFetcher fetches multiple span payloads in a single backend call.
type BatchPayloadFetcher interface {
	FetchPayloads(ctx context.Context, refs []model.PayloadRef) (map[string]RawPayload, error)
}

// RemoteTriageOptions configures server-side Zoom 0 push-down aggregation.
type RemoteTriageOptions struct {
	IdleGapThreshold time.Duration
}

// RemoteTriager computes Zoom 0 triage server-side without downloading every span.
type RemoteTriager interface {
	TriageRemote(ctx context.Context, traceID string, opts RemoteTriageOptions) (model.TraceSummary, error)
}

// WindowFetcher pulls span headers strictly within a bounded [from, to] time window.
type WindowFetcher interface {
	FetchHeadersWindow(ctx context.Context, traceID string, from, to time.Time) ([]model.SpanHeader, error)
}

// PartialFetchError wraps a failure that occurred after fetching a prefix of spans.
type PartialFetchError struct {
	Fetched    int
	TotalSpans int
	Headers    []model.SpanHeader
	Cause      error
}

// TraceEstimate describes expected trace size and pull duration before full pagination.
type TraceEstimate struct {
	TotalSpans int           `json:"total_spans"`
	TotalPages int           `json:"total_pages"`
	Estimated  time.Duration `json:"estimated"`
	APIMode    string        `json:"api_mode,omitempty"`
}

// TraceEstimator probes trace size before committing to a full pagination pull.
type TraceEstimator interface {
	EstimateFetch(ctx context.Context, traceID string) (TraceEstimate, error)
}

func (e *PartialFetchError) Error() string {
	return fmt.Sprintf("partial fetch (%d spans fetched): %v", e.Fetched, e.Cause)
}

func (e *PartialFetchError) Unwrap() error {
	return e.Cause
}

// FetchProgress reports incremental progress while paginating or streaming a trace.
type FetchProgress struct {
	Phase        string `json:"phase"`
	TraceID      string `json:"trace_id,omitempty"`
	Backend      string `json:"backend,omitempty"`
	SpansFetched int    `json:"spans_fetched"`
	TotalSpans   int    `json:"total_spans,omitempty"`
	PagesFetched int    `json:"pages_fetched"`
	TotalPages   int    `json:"total_pages,omitempty"`
	Percent      int    `json:"percent"`
	PageSize     int    `json:"page_size,omitempty"`
	ETASeconds   int    `json:"eta_seconds,omitempty"`
	Message      string `json:"message,omitempty"`
	CacheHit     bool   `json:"cache_hit,omitempty"`
}

type progressFuncKey struct{}

// WithProgress attaches a progress reporter callback to ctx.
func WithProgress(ctx context.Context, fn func(FetchProgress)) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, progressFuncKey{}, fn)
}

// ReportProgress invokes any progress reporter attached to ctx.
func ReportProgress(ctx context.Context, p FetchProgress) {
	if ctx == nil {
		return
	}
	if fn, ok := ctx.Value(progressFuncKey{}).(func(FetchProgress)); ok && fn != nil {
		fn(p)
	}
}

// IsLoopbackAddr reports whether addr binds strictly to a loopback host.
func IsLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = strings.Trim(addr, "[]")
	}
	host = strings.ToLower(strings.TrimSpace(host))
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// NormalizeOTelAttributes maps OTel GenAI and OpenInference attributes to canonical fields.
func NormalizeOTelAttributes(attrs map[string]string, name string) (model.SpanKind, string, string, string, model.TokenUsage, float64, float64) {
	modelName := firstAttr(attrs, "gen_ai.request.model", "gen_ai.response.model", "llm.model_name", "model")
	provider := firstAttr(attrs, "gen_ai.system", "gen_ai.provider.name", "llm.provider", "provider")
	workflowNode := firstAttr(attrs, "gen_ai.agent.name", "langgraph.node", "crewai.agent.role", "workflow.node", "openinference.node")

	tokens := model.TokenUsage{
		Input:         firstInt64Attr(attrs, "gen_ai.usage.input_tokens", "gen_ai.usage.prompt_tokens", "llm.token_count.prompt"),
		Output:        firstInt64Attr(attrs, "gen_ai.usage.output_tokens", "gen_ai.usage.completion_tokens", "llm.token_count.completion"),
		Reasoning:     firstInt64Attr(attrs, "gen_ai.usage.reasoning_tokens", "llm.token_count.completion_details.reasoning"),
		CachedInput:   firstInt64Attr(attrs, "gen_ai.usage.cache_read.input_tokens", "gen_ai.usage.cached_input_tokens", "llm.token_count.prompt_details.cache_read"),
		UncachedInput: firstInt64Attr(attrs, "gen_ai.usage.uncached_input_tokens"),
	}
	if tokens.UncachedInput == 0 && tokens.Input > 0 && tokens.CachedInput > 0 && tokens.Input >= tokens.CachedInput {
		tokens.UncachedInput = tokens.Input - tokens.CachedInput
	}

	costUSD := firstFloat64Attr(attrs, "gen_ai.usage.cost", "llm.cost.total", "cost_usd")
	ttftMs := firstFloat64Attr(attrs, "gen_ai.server.time_to_first_token_ms", "llm.ttft_ms", "ttft_ms")
	if ttftMs == 0 {
		if sec := firstFloat64Attr(attrs, "gen_ai.server.time_to_first_token"); sec > 0 {
			ttftMs = sec * 1000.0
		}
	}

	kind := classifyOTelKind(attrs, name, modelName)
	return kind, modelName, provider, workflowNode, tokens, costUSD, ttftMs
}

func classifyOTelKind(attrs map[string]string, name, modelName string) model.SpanKind {
	rawKind := strings.ToLower(firstAttr(attrs, "openinference.span.kind", "gen_ai.operation.name", "mlflow.spanType", "span.kind.genai"))
	switch rawKind {
	case "llm", "chat", "chat_model", "completion", "text_completion", "generate_content", "generation":
		return model.SpanKindLLM
	case "tool", "execute_tool", "function":
		return model.SpanKindTool
	case "agent", "invoke_agent":
		return model.SpanKindAgent
	case "chain", "workflow", "graph":
		return model.SpanKindWorkflow
	case "retriever", "retrieval", "embedding":
		return model.SpanKindRetrieval
	case "guardrail", "evaluator":
		return model.SpanKindGuardrail
	case "wait", "sleep", "idle":
		return model.SpanKindWait
	}
	if modelName != "" {
		return model.SpanKindLLM
	}
	lower := strings.ToLower(name)
	switch {
	case strings.Contains(lower, "tool"):
		return model.SpanKindTool
	case strings.Contains(lower, "agent"):
		return model.SpanKindAgent
	case strings.Contains(lower, "retriev"):
		return model.SpanKindRetrieval
	case strings.Contains(lower, "workflow") || strings.Contains(lower, "chain"):
		return model.SpanKindWorkflow
	default:
		return model.SpanKindUnknown
	}
}

func firstAttr(attrs map[string]string, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(attrs[k]); v != "" {
			return v
		}
	}
	return ""
}

func firstInt64Attr(attrs map[string]string, keys ...string) int64 {
	for _, k := range keys {
		if raw := strings.TrimSpace(attrs[k]); raw != "" {
			if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n >= 0 {
				return n
			}
		}
	}
	return 0
}

func firstFloat64Attr(attrs map[string]string, keys ...string) float64 {
	for _, k := range keys {
		if raw := strings.TrimSpace(attrs[k]); raw != "" {
			if f, err := strconv.ParseFloat(raw, 64); err == nil && f >= 0 {
				return f
			}
		}
	}
	return 0
}
