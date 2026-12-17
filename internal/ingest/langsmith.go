package ingest

import (
	"bytes"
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
	lsDefaultBaseURL      = "https://api.smith.langchain.com"
	lsDefaultMaxBodyBytes = 128 << 20
)

var lsHeaderSelectFields = []string{
	"id",
	"trace_id",
	"parent_run_id",
	"name",
	"run_type",
	"start_time",
	"end_time",
	"first_token_time",
	"prompt_tokens",
	"completion_tokens",
	"prompt_token_details",
	"completion_token_details",
	"total_cost",
	"error",
	"status",
	"extra",
}

var lsListSelectFields = []string{
	"id",
	"trace_id",
	"name",
	"start_time",
	"end_time",
	"total_cost",
	"error",
	"child_run_ids",
}

// LangSmithConfig configures the read-only LangSmith REST connector.
type LangSmithConfig struct {
	BaseURL      string
	APIKey       string
	Project      string
	HTTPClient   *http.Client
	MaxBodyBytes int64
}

// LangSmithConnector executes read-only run queries and payload fetches against LangSmith.
type LangSmithConnector struct {
	baseURL      string
	apiKey       string
	project      string
	client       *http.Client
	maxBodyBytes int64
}

// NewLangSmithConnector validates cfg and returns a read-only LangSmith connector.
func NewLangSmithConnector(cfg LangSmithConfig) (*LangSmithConnector, error) {
	if strings.TrimSpace(cfg.APIKey) == "" {
		return nil, errors.New("langsmith API key is required")
	}
	baseURL := strings.TrimSpace(cfg.BaseURL)
	if baseURL == "" {
		baseURL = lsDefaultBaseURL
	}
	normalized, err := ValidateBaseURL(baseURL)
	if err != nil {
		return nil, fmt.Errorf("invalid langsmith base URL: %w", err)
	}
	client := cfg.HTTPClient
	if client == nil {
		client = NewSafeHTTPClient(60*time.Second, false)
	}
	maxBodyBytes := cfg.MaxBodyBytes
	if maxBodyBytes <= 0 {
		maxBodyBytes = lsDefaultMaxBodyBytes
	}
	return &LangSmithConnector{
		baseURL:      normalized,
		apiKey:       cfg.APIKey,
		project:      strings.TrimSpace(cfg.Project),
		client:       client,
		maxBodyBytes: maxBodyBytes,
	}, nil
}

func (c *LangSmithConnector) Name() string {
	return "langsmith"
}

func (c *LangSmithConnector) ListTraces(ctx context.Context, opts ListOptions) ([]TraceMeta, error) {
	isRoot := true
	reqBody := lsQueryRequest{
		IsRoot: &isRoot,
		Select: lsListSelectFields,
	}
	if opts.Limit > 0 {
		reqBody.Limit = opts.Limit
	}
	if !opts.Since.IsZero() {
		reqBody.StartTime = opts.Since.UTC().Format(time.RFC3339Nano)
	}
	if project := strings.TrimSpace(opts.Project); project != "" {
		reqBody.ProjectName = project
	} else if c.project != "" {
		reqBody.ProjectName = c.project
	}

	var resp lsQueryResponse
	if err := c.lsDoJSON(ctx, http.MethodPost, "/api/v1/runs/query", reqBody, &resp); err != nil {
		return nil, err
	}
	out := make([]TraceMeta, 0, len(resp.Runs))
	for _, r := range resp.Runs {
		traceID := r.TraceID
		if traceID == "" {
			traceID = r.ID
		}
		start, _ := lsParseTime(r.StartTime)
		spanCount := 0
		if len(r.ChildRunIDs) > 0 {
			spanCount = 1 + len(r.ChildRunIDs)
		}
		errCount := 0
		if strings.TrimSpace(r.Error) != "" {
			errCount = 1
		}
		out = append(out, TraceMeta{
			TraceID:    traceID,
			Name:       r.Name,
			Source:     c.Name(),
			StartTime:  start,
			SpanCount:  spanCount,
			CostUSD:    lsClampFloat(r.TotalCost),
			ErrorCount: errCount,
		})
	}
	return out, nil
}

func (c *LangSmithConnector) FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error) {
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		return nil, errors.New("trace_id is required")
	}
	var headers []model.SpanHeader
	cursor := ""
	for {
		reqBody := lsQueryRequest{
			Trace:  traceID,
			Select: lsHeaderSelectFields,
			Cursor: cursor,
		}
		var resp lsQueryResponse
		if err := c.lsDoJSON(ctx, http.MethodPost, "/api/v1/runs/query", reqBody, &resp); err != nil {
			return nil, err
		}
		for _, r := range resp.Runs {
			headers = append(headers, lsNormalizeRun(r, traceID))
		}
		next := strings.TrimSpace(resp.Cursors["next"])
		if next == "" || next == cursor {
			break
		}
		cursor = next
	}
	return headers, nil
}

func (c *LangSmithConnector) FetchPayload(ctx context.Context, ref model.PayloadRef) (RawPayload, error) {
	spanID := strings.TrimSpace(ref.SpanID)
	if spanID == "" {
		return RawPayload{}, errors.New("span_id is required")
	}
	var run lsRun
	if err := c.lsDoJSON(ctx, http.MethodGet, "/api/v1/runs/"+url.PathEscape(spanID), nil, &run); err != nil {
		return RawPayload{}, err
	}
	id := run.ID
	if id == "" {
		id = spanID
	}
	var meta map[string]string
	if run.Extra != nil {
		meta = lsStringMap(run.Extra.Metadata)
	}
	return RawPayload{
		SpanID:   id,
		Input:    lsRawToString(run.Inputs),
		Output:   lsRawToString(run.Outputs),
		Metadata: meta,
	}, nil
}

func (c *LangSmithConnector) lsDoJSON(ctx context.Context, method, path string, payload any, dst any) error {
	var bodyReader io.Reader
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("langsmith encode request: %w", err)
		}
		bodyReader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return fmt.Errorf("langsmith build request: %w", err)
	}
	req.Header.Set("x-api-key", c.apiKey)
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("langsmith request failed: %w", err)
	}
	defer resp.Body.Close()

	maxBytes := c.maxBodyBytes
	if maxBytes <= 0 {
		maxBytes = lsDefaultMaxBodyBytes
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return fmt.Errorf("langsmith read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(body))
		if len(msg) > 256 {
			msg = msg[:256]
		}
		return fmt.Errorf("langsmith HTTP %d: %s", resp.StatusCode, msg)
	}
	if int64(len(body)) > maxBytes {
		return fmt.Errorf("langsmith response exceeded %d-byte limit: %w", maxBytes, ErrResponseTooLarge)
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("langsmith decode response: %w", err)
	}
	return nil
}

type lsQueryRequest struct {
	IsRoot      *bool    `json:"is_root,omitempty"`
	Trace       string   `json:"trace,omitempty"`
	Limit       int      `json:"limit,omitempty"`
	StartTime   string   `json:"start_time,omitempty"`
	ProjectName string   `json:"project_name,omitempty"`
	Select      []string `json:"select,omitempty"`
	Cursor      string   `json:"cursor,omitempty"`
}

type lsQueryResponse struct {
	Runs    []lsRun           `json:"runs"`
	Cursors map[string]string `json:"cursors"`
}

type lsRun struct {
	ID                     string           `json:"id"`
	TraceID                string           `json:"trace_id"`
	ParentRunID            string           `json:"parent_run_id"`
	Name                   string           `json:"name"`
	RunType                string           `json:"run_type"`
	StartTime              string           `json:"start_time"`
	EndTime                string           `json:"end_time"`
	FirstTokenTime         string           `json:"first_token_time"`
	PromptTokens           int64            `json:"prompt_tokens"`
	CompletionTokens       int64            `json:"completion_tokens"`
	PromptTokenDetails     map[string]int64 `json:"prompt_token_details"`
	CompletionTokenDetails map[string]int64 `json:"completion_token_details"`
	TotalCost              float64          `json:"total_cost"`
	Error                  string           `json:"error"`
	Status                 string           `json:"status"`
	ChildRunIDs            []string         `json:"child_run_ids"`
	Extra                  *lsRunExtra      `json:"extra"`
	Inputs                 json.RawMessage  `json:"inputs"`
	Outputs                json.RawMessage  `json:"outputs"`
}

type lsRunExtra struct {
	Metadata         map[string]any `json:"metadata"`
	InvocationParams map[string]any `json:"invocation_params"`
}

func lsNormalizeRun(r lsRun, fallbackTraceID string) model.SpanHeader {
	traceID := r.TraceID
	if traceID == "" {
		traceID = fallbackTraceID
	}
	start, _ := lsParseTime(r.StartTime)
	end, ok := lsParseTime(r.EndTime)
	if !ok || end.Before(start) {
		end = start
	}
	var ttftMs float64
	if firstTok, ok := lsParseTime(r.FirstTokenTime); ok && !start.IsZero() && !firstTok.Before(start) {
		ttftMs = float64(firstTok.Sub(start)) / float64(time.Millisecond)
	}

	tokens := model.TokenUsage{
		Input:       lsClampInt(r.PromptTokens),
		Output:      lsClampInt(r.CompletionTokens),
		CachedInput: lsClampInt(r.PromptTokenDetails["cache_read"]),
		Reasoning:   lsClampInt(r.CompletionTokenDetails["reasoning"]),
	}
	if tokens.Input > 0 && tokens.CachedInput > 0 && tokens.Input >= tokens.CachedInput {
		tokens.UncachedInput = tokens.Input - tokens.CachedInput
	}

	status := model.SpanStatusOK
	errSig := strings.TrimSpace(r.Error)
	if errSig != "" {
		status = model.SpanStatusError
	} else if strings.EqualFold(strings.TrimSpace(r.Status), "error") {
		status = model.SpanStatusError
		errSig = "error"
	}

	var meta, inv map[string]string
	if r.Extra != nil {
		meta = lsStringMap(r.Extra.Metadata)
		inv = lsStringMap(r.Extra.InvocationParams)
	}
	modelName := firstAttr(meta, "ls_model_name", "model", "model_name")
	if modelName == "" {
		modelName = firstAttr(inv, "model", "model_name")
	}
	provider := firstAttr(meta, "ls_provider", "provider")
	workflowNode := firstAttr(meta, "langgraph_node", "workflow_node")

	return model.SpanHeader{
		SpanID:         r.ID,
		TraceID:        traceID,
		ParentSpanID:   r.ParentRunID,
		Name:           r.Name,
		Kind:           lsClassifyKind(r.RunType),
		Model:          modelName,
		Provider:       provider,
		StartTime:      start,
		EndTime:        end,
		TTFTMs:         ttftMs,
		Tokens:         tokens,
		CostUSD:        lsClampFloat(r.TotalCost),
		Status:         status,
		ErrorSignature: errSig,
		WorkflowNode:   workflowNode,
		Payload: model.PayloadRef{
			Backend: "langsmith",
			TraceID: traceID,
			SpanID:  r.ID,
			Loaded:  false,
		},
	}
}

func lsClassifyKind(runType string) model.SpanKind {
	switch strings.ToLower(strings.TrimSpace(runType)) {
	case "llm":
		return model.SpanKindLLM
	case "tool":
		return model.SpanKindTool
	case "chain":
		return model.SpanKindWorkflow
	case "retriever":
		return model.SpanKindRetrieval
	case "agent":
		return model.SpanKindAgent
	case "guardrail":
		return model.SpanKindGuardrail
	case "wait":
		return model.SpanKindWait
	default:
		return model.SpanKindUnknown
	}
}

func lsParseTime(raw string) (time.Time, bool) {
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

func lsClampInt(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}

func lsClampFloat(v float64) float64 {
	if v < 0 {
		return 0
	}
	return v
}

func lsRawToString(raw json.RawMessage) string {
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

func lsStringMap(src map[string]any) map[string]string {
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
