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

// MLflowConfig configures a read-only MLflow Tracking trace connector.
type MLflowConfig struct {
	BaseURL      string
	Token        string
	ExperimentID string
	HTTPClient   *http.Client
}

// MLflowConnector fetches traces and spans from an MLflow Tracking server.
type MLflowConnector struct {
	baseURL      string
	token        string
	experimentID string
	client       *http.Client
}

// NewMLflowConnector validates cfg and returns a read-only MLflowConnector.
func NewMLflowConnector(cfg MLflowConfig) (*MLflowConnector, error) {
	base, err := mlfNormalizeBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, err
	}
	client := cfg.HTTPClient
	if client == nil {
		client = NewSafeHTTPClient(60*time.Second, false)
	}
	return &MLflowConnector{
		baseURL:      base,
		token:        strings.TrimSpace(cfg.Token),
		experimentID: strings.TrimSpace(cfg.ExperimentID),
		client:       client,
	}, nil
}

// Name returns the connector identifier.
func (c *MLflowConnector) Name() string { return "mlflow" }

// ListTraces queries MLflow for recent trace metadata without loading spans.
func (c *MLflowConnector) ListTraces(ctx context.Context, opts ListOptions) ([]TraceMeta, error) {
	q := url.Values{}
	expID := strings.TrimSpace(opts.Project)
	if expID == "" {
		expID = c.experimentID
	}
	if expID != "" {
		q.Set("experiment_ids", expID)
	}
	if opts.Limit > 0 {
		q.Set("max_results", strconv.Itoa(opts.Limit))
	}
	if !opts.Since.IsZero() {
		q.Set("filter", fmt.Sprintf("timestamp_ms >= %d", opts.Since.UnixMilli()))
	}

	endpoint := c.baseURL + "/api/2.0/mlflow/traces"
	if encoded := q.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}

	var resp mlfListTracesResponse
	if err := c.mlfGetJSON(ctx, endpoint, &resp); err != nil {
		return nil, err
	}

	rawTraces := resp.Traces
	if len(rawTraces) == 0 {
		rawTraces = resp.TraceInfos
	}

	metas := make([]TraceMeta, 0, len(rawTraces))
	for _, t := range rawTraces {
		id := strings.TrimSpace(t.RequestID)
		if id == "" {
			id = strings.TrimSpace(t.TraceID)
		}
		if id == "" {
			continue
		}
		start := mlfParseMillis(t.TimestampMs)
		if !opts.Since.IsZero() && !start.IsZero() && start.Before(opts.Since) {
			continue
		}
		name := mlfFirstNonEmpty(t.Tags["mlflow.traceName"], t.RequestMetadata["mlflow.traceName"], t.Name)
		errCount := 0
		if strings.EqualFold(t.Status, "ERROR") {
			errCount = 1
		}
		metas = append(metas, TraceMeta{
			TraceID:    id,
			Name:       name,
			Source:     c.Name(),
			StartTime:  start,
			ErrorCount: errCount,
		})
		if opts.Limit > 0 && len(metas) >= opts.Limit {
			break
		}
	}
	return metas, nil
}

// FetchHeaders loads structural span headers for traceID without storing payload bodies.
func (c *MLflowConnector) FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error) {
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		return nil, errors.New("mlflow: trace_id is required")
	}

	spans, err := c.mlfFetchRawSpans(ctx, traceID)
	if err != nil {
		return nil, err
	}

	headers := make([]model.SpanHeader, 0, len(spans))
	for _, sp := range spans {
		headers = append(headers, mlfSpanToHeader(traceID, sp))
	}
	return headers, nil
}

var _ BatchPayloadFetcher = (*MLflowConnector)(nil)

// FetchPayload lazily extracts input and output payload bodies for a single span.
func (c *MLflowConnector) FetchPayload(ctx context.Context, ref model.PayloadRef) (RawPayload, error) {
	traceID := strings.TrimSpace(ref.TraceID)
	spanID := strings.TrimSpace(ref.SpanID)
	if traceID == "" || spanID == "" {
		return RawPayload{}, errors.New("mlflow: payload ref requires trace_id and span_id")
	}

	spans, err := c.mlfFetchRawSpans(ctx, traceID)
	if err != nil {
		return RawPayload{}, err
	}

	for _, sp := range spans {
		if mlfSpanID(sp) != spanID {
			continue
		}
		attrs := mlfDecodeAttrs(sp.Attributes)
		return RawPayload{
			SpanID: spanID,
			Input:  firstAttr(attrs, "mlflow.spanInputs", "input.value", "gen_ai.prompt"),
			Output: firstAttr(attrs, "mlflow.spanOutputs", "output.value", "gen_ai.completion"),
		}, nil
	}
	return RawPayload{}, fmt.Errorf("mlflow: span %q not found in trace %q", spanID, traceID)
}

// FetchPayloads fetches each unique MLflow trace once and extracts all requested spans.
func (c *MLflowConnector) FetchPayloads(ctx context.Context, refs []model.PayloadRef) (map[string]RawPayload, error) {
	byTrace := make(map[string]map[string]struct{})
	var traceOrder []string
	for _, ref := range refs {
		tid := strings.TrimSpace(ref.TraceID)
		sid := strings.TrimSpace(ref.SpanID)
		if tid == "" || sid == "" {
			continue
		}
		if _, ok := byTrace[tid]; !ok {
			byTrace[tid] = make(map[string]struct{})
			traceOrder = append(traceOrder, tid)
		}
		byTrace[tid][sid] = struct{}{}
	}

	out := make(map[string]RawPayload, len(refs))
	for _, tid := range traceOrder {
		spans, err := c.mlfFetchRawSpans(ctx, tid)
		if err != nil {
			return out, err
		}
		wanted := byTrace[tid]
		for _, sp := range spans {
			sid := mlfSpanID(sp)
			if _, ok := wanted[sid]; !ok {
				continue
			}
			attrs := mlfDecodeAttrs(sp.Attributes)
			out[sid] = RawPayload{
				SpanID: sid,
				Input:  firstAttr(attrs, "mlflow.spanInputs", "input.value", "gen_ai.prompt"),
				Output: firstAttr(attrs, "mlflow.spanOutputs", "output.value", "gen_ai.completion"),
			}
		}
	}
	return out, nil
}

func (c *MLflowConnector) mlfFetchRawSpans(ctx context.Context, traceID string) ([]mlfSpan, error) {
	endpoint := c.baseURL + "/api/2.0/mlflow/traces/" + url.PathEscape(traceID)
	var resp mlfGetTraceResponse
	if err := c.mlfGetJSON(ctx, endpoint, &resp); err != nil {
		return nil, err
	}
	switch {
	case len(resp.Trace.Data.Spans) > 0:
		return resp.Trace.Data.Spans, nil
	case len(resp.Data.Spans) > 0:
		return resp.Data.Spans, nil
	default:
		return resp.Spans, nil
	}
}

func (c *MLflowConnector) mlfGetJSON(ctx context.Context, endpoint string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("mlflow: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("mlflow: request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("mlflow: http %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("mlflow: decode response: %w", err)
	}
	return nil
}

func mlfSpanToHeader(traceID string, sp mlfSpan) model.SpanHeader {
	attrs := mlfDecodeAttrs(sp.Attributes)
	if sp.SpanType != "" && attrs["mlflow.spanType"] == "" {
		attrs["mlflow.spanType"] = sp.SpanType
	}

	inputBody := firstAttr(attrs, "mlflow.spanInputs", "input.value", "gen_ai.prompt")
	outputBody := firstAttr(attrs, "mlflow.spanOutputs", "output.value", "gen_ai.completion")
	headerAttrs := mlfStripPayloadAttrs(attrs)

	kind, modelName, provider, workflowNode, tokens, costUSD, ttftMs := NormalizeOTelAttributes(headerAttrs, sp.Name)
	status, errSig := mlfParseStatus(sp.Status, headerAttrs)

	spanID := mlfSpanID(sp)
	parentID := mlfFirstNonEmpty(sp.ParentID, sp.ParentSpanID)
	resolvedTraceID := mlfFirstNonEmpty(sp.Context.TraceID, sp.TraceID, traceID)
	start := mlfParseNanos(sp.StartTimeUnixNano)
	end := mlfParseNanos(sp.EndTimeUnixNano)
	if end.Before(start) {
		end = start
	}

	return model.SpanHeader{
		SpanID:         spanID,
		TraceID:        resolvedTraceID,
		ParentSpanID:   parentID,
		Name:           sp.Name,
		Kind:           kind,
		Model:          modelName,
		Provider:       provider,
		StartTime:      start,
		EndTime:        end,
		TTFTMs:         ttftMs,
		Tokens:         tokens,
		CostUSD:        costUSD,
		Status:         status,
		ErrorSignature: errSig,
		WorkflowNode:   workflowNode,
		Attributes:     headerAttrs,
		Payload: model.PayloadRef{
			Backend:     "mlflow",
			TraceID:     traceID,
			SpanID:      spanID,
			InputBytes:  int64(len(inputBody)),
			OutputBytes: int64(len(outputBody)),
			Loaded:      false,
		},
	}
}

func mlfNormalizeBaseURL(raw string) (string, error) {
	normalized, err := ValidateBaseURL(raw)
	if err != nil {
		return "", fmt.Errorf("mlflow: %w", err)
	}
	return normalized, nil
}

func mlfSpanID(sp mlfSpan) string {
	return mlfFirstNonEmpty(sp.Context.SpanID, sp.SpanID)
}

func mlfDecodeAttrs(raw map[string]json.RawMessage) map[string]string {
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		out[k] = mlfRawToString(v)
	}
	return out
}

func mlfRawToString(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		// Unwrap MLflow's JSON-encoded scalar string attributes such as "\"CHAT_MODEL\"".
		var inner string
		if strings.HasPrefix(s, `"`) && strings.HasSuffix(s, `"`) && json.Unmarshal([]byte(s), &inner) == nil {
			return inner
		}
		return s
	}
	return trimmed
}

func mlfStripPayloadAttrs(attrs map[string]string) map[string]string {
	out := make(map[string]string, len(attrs))
	for k, v := range attrs {
		switch k {
		case "mlflow.spanInputs", "mlflow.spanOutputs", "input.value", "output.value", "gen_ai.prompt", "gen_ai.completion":
			continue
		default:
			out[k] = v
		}
	}
	return out
}

func mlfParseStatus(raw json.RawMessage, attrs map[string]string) (model.SpanStatus, string) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return model.SpanStatusUnset, ""
	}
	var code, msg string
	var obj struct {
		Code    any    `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(raw, &obj); err == nil {
		msg = strings.TrimSpace(obj.Message)
		code = fmt.Sprint(obj.Code)
	} else {
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			code = s
		} else {
			code = trimmed
		}
	}

	upper := strings.ToUpper(strings.TrimSpace(code))
	switch upper {
	case "STATUS_CODE_ERROR", "ERROR", "2":
		if msg == "" {
			msg = firstAttr(attrs, "error.type", "exception.type", "exception.message")
		}
		return model.SpanStatusError, msg
	case "STATUS_CODE_OK", "OK", "1":
		return model.SpanStatusOK, ""
	default:
		return model.SpanStatusUnset, ""
	}
}

func mlfParseNanos(raw json.RawMessage) time.Time {
	n := mlfParseInt64(raw)
	if n <= 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}

func mlfParseMillis(raw json.RawMessage) time.Time {
	ms := mlfParseInt64(raw)
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

func mlfParseInt64(raw json.RawMessage) int64 {
	s := strings.Trim(strings.TrimSpace(string(raw)), `"`)
	if s == "" || s == "null" {
		return 0
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func mlfFirstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

type mlfListTracesResponse struct {
	Traces     []mlfTraceInfo `json:"traces"`
	TraceInfos []mlfTraceInfo `json:"trace_infos"`
}

type mlfTraceInfo struct {
	RequestID       string            `json:"request_id"`
	TraceID         string            `json:"trace_id"`
	Name            string            `json:"name"`
	TimestampMs     json.RawMessage   `json:"timestamp_ms"`
	Status          string            `json:"status"`
	RequestMetadata map[string]string `json:"request_metadata"`
	Tags            map[string]string `json:"tags"`
}

type mlfGetTraceResponse struct {
	Trace struct {
		Data struct {
			Spans []mlfSpan `json:"spans"`
		} `json:"data"`
	} `json:"trace"`
	Data struct {
		Spans []mlfSpan `json:"spans"`
	} `json:"data"`
	Spans []mlfSpan `json:"spans"`
}

type mlfSpan struct {
	Name    string `json:"name"`
	Context struct {
		TraceID string `json:"trace_id"`
		SpanID  string `json:"span_id"`
	} `json:"context"`
	TraceID           string                     `json:"trace_id"`
	SpanID            string                     `json:"span_id"`
	ParentID          string                     `json:"parent_id"`
	ParentSpanID      string                     `json:"parent_span_id"`
	SpanType          string                     `json:"span_type"`
	StartTimeUnixNano json.RawMessage            `json:"start_time_unix_nano"`
	EndTimeUnixNano   json.RawMessage            `json:"end_time_unix_nano"`
	Status            json.RawMessage            `json:"status"`
	Attributes        map[string]json.RawMessage `json:"attributes"`
}
