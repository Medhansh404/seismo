package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

const (
	lfDefaultBaseURL = "https://cloud.langfuse.com"
	lfPageLimit      = 100
	lfMaxBodyBytes   = 16 << 20
)

// LangfuseConfig configures the read-only Langfuse REST connector.
type LangfuseConfig struct {
	BaseURL    string
	PublicKey  string
	SecretKey  string
	HTTPClient *http.Client
}

// LangfuseConnector fetches traces and observations from Langfuse using HTTP GET only.
type LangfuseConnector struct {
	baseURL   string
	publicKey string
	secretKey string
	client    *http.Client
}

// NewLangfuseConnector validates cfg and returns a read-only Langfuse connector.
func NewLangfuseConnector(cfg LangfuseConfig) (*LangfuseConnector, error) {
	if strings.TrimSpace(cfg.PublicKey) == "" {
		return nil, errors.New("langfuse public key is required")
	}
	if strings.TrimSpace(cfg.SecretKey) == "" {
		return nil, errors.New("langfuse secret key is required")
	}
	baseURL := strings.TrimSpace(cfg.BaseURL)
	if baseURL == "" {
		baseURL = lfDefaultBaseURL
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("invalid langfuse base URL: %q", cfg.BaseURL)
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	return &LangfuseConnector{
		baseURL:   strings.TrimRight(baseURL, "/"),
		publicKey: cfg.PublicKey,
		secretKey: cfg.SecretKey,
		client:    client,
	}, nil
}

func (c *LangfuseConnector) Name() string {
	return "langfuse"
}

func (c *LangfuseConnector) ListTraces(ctx context.Context, opts ListOptions) ([]TraceMeta, error) {
	q := url.Values{}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if !opts.Since.IsZero() {
		q.Set("fromTimestamp", opts.Since.UTC().Format(time.RFC3339Nano))
	}
	endpoint := "/api/public/traces"
	if encoded := q.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	var resp lfTracesResponse
	if err := c.lfGetJSON(ctx, endpoint, &resp); err != nil {
		return nil, err
	}
	out := make([]TraceMeta, 0, len(resp.Data))
	for _, t := range resp.Data {
		start, _ := lfParseTime(t.Timestamp)
		out = append(out, TraceMeta{
			TraceID:   t.ID,
			Name:      t.Name,
			Source:    c.Name(),
			StartTime: start,
			SpanCount: len(t.Observations),
			CostUSD:   lfClampFloat(t.TotalCost),
		})
	}
	return out, nil
}

func (c *LangfuseConnector) FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error) {
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		return nil, errors.New("trace_id is required")
	}
	var headers []model.SpanHeader
	for page := 1; ; page++ {
		q := url.Values{}
		q.Set("traceId", traceID)
		q.Set("page", strconv.Itoa(page))
		q.Set("limit", strconv.Itoa(lfPageLimit))
		var resp lfObservationsResponse
		if err := c.lfGetJSON(ctx, "/api/public/observations?"+q.Encode(), &resp); err != nil {
			return nil, err
		}
		for _, obs := range resp.Data {
			headers = append(headers, lfNormalizeObservation(obs, traceID))
		}
		if len(resp.Data) == 0 {
			break
		}
		if resp.Meta.TotalPages > 0 && page >= resp.Meta.TotalPages {
			break
		}
		if resp.Meta.TotalPages == 0 && len(resp.Data) < lfPageLimit {
			break
		}
	}
	return headers, nil
}

func (c *LangfuseConnector) FetchPayload(ctx context.Context, ref model.PayloadRef) (RawPayload, error) {
	spanID := strings.TrimSpace(ref.SpanID)
	if spanID == "" {
		return RawPayload{}, errors.New("span_id is required")
	}
	var obs lfObservation
	if err := c.lfGetJSON(ctx, "/api/public/observations/"+url.PathEscape(spanID), &obs); err != nil {
		return RawPayload{}, err
	}
	id := obs.ID
	if id == "" {
		id = spanID
	}
	return RawPayload{
		SpanID:   id,
		Input:    lfRawToString(obs.Input),
		Output:   lfRawToString(obs.Output),
		Metadata: lfStringMap(obs.Metadata),
	}, nil
}

func (c *LangfuseConnector) lfGetJSON(ctx context.Context, pathAndQuery string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+pathAndQuery, nil)
	if err != nil {
		return fmt.Errorf("langfuse build request: %w", err)
	}
	req.SetBasicAuth(c.publicKey, c.secretKey)
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("langfuse request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, lfMaxBodyBytes))
	if err != nil {
		return fmt.Errorf("langfuse read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(body))
		if len(msg) > 256 {
			msg = msg[:256]
		}
		return fmt.Errorf("langfuse HTTP %d: %s", resp.StatusCode, msg)
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("langfuse decode response: %w", err)
	}
	return nil
}

type lfTracesResponse struct {
	Data []lfTrace `json:"data"`
}

type lfTrace struct {
	ID           string            `json:"id"`
	Name         string            `json:"name"`
	Timestamp    string            `json:"timestamp"`
	TotalCost    float64           `json:"totalCost"`
	Observations []json.RawMessage `json:"observations"`
}

type lfObservationsResponse struct {
	Data []lfObservation `json:"data"`
	Meta lfPageMeta      `json:"meta"`
}

type lfPageMeta struct {
	Page       int `json:"page"`
	Limit      int `json:"limit"`
	TotalItems int `json:"totalItems"`
	TotalPages int `json:"totalPages"`
}

type lfObservation struct {
	ID                  string             `json:"id"`
	TraceID             string             `json:"traceId"`
	ParentObservationID string             `json:"parentObservationId"`
	Type                string             `json:"type"`
	Name                string             `json:"name"`
	Model               string             `json:"model"`
	StartTime           string             `json:"startTime"`
	EndTime             string             `json:"endTime"`
	CompletionStartTime string             `json:"completionStartTime"`
	Level               string             `json:"level"`
	StatusMessage       string             `json:"statusMessage"`
	CalculatedTotalCost *float64           `json:"calculatedTotalCost"`
	TotalCost           *float64           `json:"totalCost"`
	UsageDetails        map[string]float64 `json:"usageDetails"`
	Usage               *lfUsage           `json:"usage"`
	Metadata            map[string]any     `json:"metadata"`
	Input               json.RawMessage    `json:"input"`
	Output              json.RawMessage    `json:"output"`
}

type lfUsage struct {
	Input            int64 `json:"input"`
	Output           int64 `json:"output"`
	PromptTokens     int64 `json:"promptTokens"`
	CompletionTokens int64 `json:"completionTokens"`
	CachedInput      int64 `json:"cachedInputTokens"`
	Reasoning        int64 `json:"reasoningTokens"`
}

func lfNormalizeObservation(obs lfObservation, fallbackTraceID string) model.SpanHeader {
	traceID := obs.TraceID
	if traceID == "" {
		traceID = fallbackTraceID
	}
	start, _ := lfParseTime(obs.StartTime)
	end, ok := lfParseTime(obs.EndTime)
	if !ok || end.Before(start) {
		end = start
	}
	var ttftMs float64
	if compStart, ok := lfParseTime(obs.CompletionStartTime); ok && !start.IsZero() && !compStart.Before(start) {
		ttftMs = float64(compStart.Sub(start)) / float64(time.Millisecond)
	}
	cost := 0.0
	if obs.CalculatedTotalCost != nil {
		cost = lfClampFloat(*obs.CalculatedTotalCost)
	} else if obs.TotalCost != nil {
		cost = lfClampFloat(*obs.TotalCost)
	}

	status := model.SpanStatusOK
	errSig := ""
	if strings.EqualFold(strings.TrimSpace(obs.Level), "ERROR") {
		status = model.SpanStatusError
		errSig = strings.TrimSpace(obs.StatusMessage)
		if errSig == "" {
			errSig = "error"
		}
	}

	meta := lfStringMap(obs.Metadata)
	provider := firstAttr(meta, "provider", "gen_ai.system", "llm.provider")
	workflowNode := firstAttr(meta, "workflow_node", "langgraph_node", "gen_ai.agent.name")

	return model.SpanHeader{
		SpanID:         obs.ID,
		TraceID:        traceID,
		ParentSpanID:   obs.ParentObservationID,
		Name:           obs.Name,
		Kind:           lfClassifyKind(obs.Type, obs.Name, meta),
		Model:          obs.Model,
		Provider:       provider,
		StartTime:      start,
		EndTime:        end,
		TTFTMs:         ttftMs,
		Tokens:         lfNormalizeTokens(obs.UsageDetails, obs.Usage),
		CostUSD:        cost,
		Status:         status,
		ErrorSignature: errSig,
		WorkflowNode:   workflowNode,
		Payload: model.PayloadRef{
			Backend:     "langfuse",
			TraceID:     traceID,
			SpanID:      obs.ID,
			InputBytes:  lfRawBytes(obs.Input),
			OutputBytes: lfRawBytes(obs.Output),
			Loaded:      false,
		},
	}
}

func lfClassifyKind(obsType, name string, meta map[string]string) model.SpanKind {
	switch strings.ToUpper(strings.TrimSpace(obsType)) {
	case "GENERATION":
		return model.SpanKindLLM
	case "SPAN":
		hint := strings.ToLower(name + " " + meta["kind"] + " " + meta["span_type"])
		switch {
		case strings.Contains(hint, "agent"):
			return model.SpanKindAgent
		case strings.Contains(hint, "workflow") || strings.Contains(hint, "chain") || strings.Contains(hint, "graph"):
			return model.SpanKindWorkflow
		default:
			return model.SpanKindTool
		}
	case "EVENT":
		return model.SpanKindUnknown
	default:
		return model.SpanKindUnknown
	}
}

func lfNormalizeTokens(details map[string]float64, usage *lfUsage) model.TokenUsage {
	t := model.TokenUsage{
		Input:         lfDetailInt(details, "input", "prompt_tokens", "input_tokens"),
		Output:        lfDetailInt(details, "output", "completion_tokens", "output_tokens"),
		CachedInput:   lfDetailInt(details, "input_cache_read", "cached_input_tokens", "cache_read_input_tokens", "cached_tokens"),
		Reasoning:     lfDetailInt(details, "output_reasoning", "reasoning_tokens", "reasoning"),
		UncachedInput: lfDetailInt(details, "input_uncached", "uncached_input_tokens"),
	}
	if usage != nil {
		if t.Input == 0 {
			t.Input = lfFirstPos(usage.Input, usage.PromptTokens)
		}
		if t.Output == 0 {
			t.Output = lfFirstPos(usage.Output, usage.CompletionTokens)
		}
		if t.CachedInput == 0 && usage.CachedInput > 0 {
			t.CachedInput = usage.CachedInput
		}
		if t.Reasoning == 0 && usage.Reasoning > 0 {
			t.Reasoning = usage.Reasoning
		}
	}
	if t.UncachedInput == 0 && t.Input > 0 && t.CachedInput > 0 && t.Input >= t.CachedInput {
		t.UncachedInput = t.Input - t.CachedInput
	}
	return t
}

func lfDetailInt(details map[string]float64, keys ...string) int64 {
	for _, k := range keys {
		if v, ok := details[k]; ok && v > 0 {
			return int64(v)
		}
	}
	return 0
}

func lfFirstPos(vals ...int64) int64 {
	for _, v := range vals {
		if v > 0 {
			return v
		}
	}
	return 0
}

func lfParseTime(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UTC(), true
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC(), true
	}
	return time.Time{}, false
}

func lfClampFloat(v float64) float64 {
	if v < 0 {
		return 0
	}
	return v
}

func lfRawBytes(raw json.RawMessage) int64 {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0
	}
	return int64(len(trimmed))
}

func lfRawToString(raw json.RawMessage) string {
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

func lfStringMap(src map[string]any) map[string]string {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]string, len(src))
	for k, v := range src {
		if v == nil {
			continue
		}
		switch val := v.(type) {
		case string:
			out[k] = val
		case float64:
			out[k] = strconv.FormatFloat(val, 'f', -1, 64)
		case bool:
			out[k] = strconv.FormatBool(val)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
