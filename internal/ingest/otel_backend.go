package ingest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

// TempoConfig configures a read-only Grafana Tempo or Jaeger HTTP connector.
type TempoConfig struct {
	BaseURL    string
	Token      string
	HTTPClient *http.Client
}

// TempoConnector fetches OTLP or Jaeger JSON traces from Tempo-compatible APIs.
type TempoConnector struct {
	baseURL string
	token   string
	client  *http.Client
}

// NewTempoConnector validates cfg and returns a read-only TempoConnector.
func NewTempoConnector(cfg TempoConfig) (*TempoConnector, error) {
	base, err := tempoNormalizeBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, err
	}
	client := cfg.HTTPClient
	if client == nil {
		client = NewSafeHTTPClient(60*time.Second, false)
	}
	return &TempoConnector{
		baseURL: base,
		token:   strings.TrimSpace(cfg.Token),
		client:  client,
	}, nil
}

// Name returns the connector identifier.
func (c *TempoConnector) Name() string { return "tempo" }

// ListTraces queries Tempo /api/search for recent trace summaries.
func (c *TempoConnector) ListTraces(ctx context.Context, opts ListOptions) ([]TraceMeta, error) {
	q := url.Values{}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if !opts.Since.IsZero() {
		q.Set("start", strconv.FormatInt(opts.Since.Unix(), 10))
	}
	if proj := strings.TrimSpace(opts.Project); proj != "" {
		q.Set("tags", "service.name="+proj)
	}

	endpoint := c.baseURL + "/api/search"
	if encoded := q.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}

	var resp tempoSearchResponse
	if err := c.tempoGetJSON(ctx, endpoint, &resp); err != nil {
		return nil, err
	}

	metas := make([]TraceMeta, 0, len(resp.Traces))
	for _, t := range resp.Traces {
		id := strings.TrimSpace(t.TraceID)
		if id == "" {
			continue
		}
		name := strings.TrimSpace(t.RootTraceName)
		if name == "" {
			name = strings.TrimSpace(t.RootServiceName)
		}
		metas = append(metas, TraceMeta{
			TraceID:   id,
			Name:      name,
			Source:    c.Name(),
			StartTime: tempoParseNanos(t.StartTimeUnixNano),
		})
	}
	return metas, nil
}

// FetchHeaders loads structural headers from Tempo OTLP JSON or Jaeger JSON responses.
func (c *TempoConnector) FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error) {
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		return nil, errors.New("tempo: trace_id is required")
	}

	doc, err := c.tempoFetchTraceDoc(ctx, traceID)
	if err != nil {
		return nil, err
	}

	rawSpans := tempoExtractSpans(traceID, doc)
	headers := make([]model.SpanHeader, 0, len(rawSpans))
	for _, sp := range rawSpans {
		headers = append(headers, tempoBuildHeader(traceID, sp))
	}
	return headers, nil
}

// FetchPayload lazily extracts prompt/tool payload bodies for a single Tempo/Jaeger span.
func (c *TempoConnector) FetchPayload(ctx context.Context, ref model.PayloadRef) (RawPayload, error) {
	traceID := strings.TrimSpace(ref.TraceID)
	spanID := strings.TrimSpace(ref.SpanID)
	if traceID == "" || spanID == "" {
		return RawPayload{}, errors.New("tempo: payload ref requires trace_id and span_id")
	}

	doc, err := c.tempoFetchTraceDoc(ctx, traceID)
	if err != nil {
		return RawPayload{}, err
	}

	for _, sp := range tempoExtractSpans(traceID, doc) {
		if sp.spanID != spanID {
			continue
		}
		inBody, outBody := tempoExtractPayloadBodies(sp.attrs)
		return RawPayload{
			SpanID:        spanID,
			Input:         inBody,
			Output:        outBody,
			StatusMessage: strings.TrimSpace(sp.errSig),
		}, nil
	}
	return RawPayload{}, fmt.Errorf("tempo: span %q not found in trace %q", spanID, traceID)
}

// FetchPayloads fetches each unique Tempo trace once and extracts all requested spans.
func (c *TempoConnector) FetchPayloads(ctx context.Context, refs []model.PayloadRef) (map[string]RawPayload, error) {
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
		doc, err := c.tempoFetchTraceDoc(ctx, tid)
		if err != nil {
			return out, err
		}
		wanted := byTrace[tid]
		for _, sp := range tempoExtractSpans(tid, doc) {
			if _, ok := wanted[sp.spanID]; !ok {
				continue
			}
			inBody, outBody := tempoExtractPayloadBodies(sp.attrs)
			out[sp.spanID] = RawPayload{
				SpanID:        sp.spanID,
				Input:         inBody,
				Output:        outBody,
				StatusMessage: strings.TrimSpace(sp.errSig),
			}
		}
	}
	return out, nil
}

func (c *TempoConnector) tempoFetchTraceDoc(ctx context.Context, traceID string) (tempoTraceDocument, error) {
	endpoint := c.baseURL + "/api/traces/" + url.PathEscape(traceID)
	var doc tempoTraceDocument
	if err := c.tempoGetJSON(ctx, endpoint, &doc); err != nil {
		return tempoTraceDocument{}, err
	}
	return doc, nil
}

func (c *TempoConnector) tempoGetJSON(ctx context.Context, endpoint string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("tempo: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("tempo: request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("tempo: http %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("tempo: decode response: %w", err)
	}
	return nil
}

func tempoExtractSpans(traceID string, doc tempoTraceDocument) []tempoNormalizedSpan {
	batches := doc.Batches
	if len(batches) == 0 {
		batches = doc.ResourceSpans
	}
	if len(batches) > 0 {
		var out []tempoNormalizedSpan
		for _, batch := range batches {
			resAttrs := tempoOTLPAttrsToMap(batch.Resource.Attributes)
			scopes := batch.ScopeSpans
			if len(scopes) == 0 {
				scopes = batch.InstrumentationLibrarySpans
			}
			for _, scope := range scopes {
				for _, sp := range scope.Spans {
					attrs := tempoMergeAttrs(resAttrs, tempoOTLPAttrsToMap(sp.Attributes))
					status, errSig := tempoOTLPStatus(sp.Status, attrs)
					resolvedTrace := strings.TrimSpace(sp.TraceID)
					if resolvedTrace == "" {
						resolvedTrace = traceID
					}
					out = append(out, tempoNormalizedSpan{
						traceID:      resolvedTrace,
						spanID:       strings.TrimSpace(sp.SpanID),
						parentSpanID: strings.TrimSpace(sp.ParentSpanID),
						name:         sp.Name,
						start:        tempoParseNanos(sp.StartTimeUnixNano),
						end:          tempoParseNanos(sp.EndTimeUnixNano),
						status:       status,
						errSig:       errSig,
						attrs:        attrs,
					})
				}
			}
		}
		return out
	}

	var out []tempoNormalizedSpan
	for _, jt := range doc.Data {
		for _, sp := range jt.Spans {
			attrs := tempoJaegerTagsToMap(sp.Tags)
			if proc, ok := jt.Processes[sp.ProcessID]; ok {
				if proc.ServiceName != "" && attrs["service.name"] == "" {
					attrs["service.name"] = proc.ServiceName
				}
				attrs = tempoMergeAttrs(tempoJaegerTagsToMap(proc.Tags), attrs)
			}
			parentID := ""
			for _, ref := range sp.References {
				if strings.EqualFold(ref.RefType, "CHILD_OF") && ref.SpanID != "" {
					parentID = ref.SpanID
					break
				}
			}
			start := time.UnixMicro(sp.StartTime).UTC()
			end := start.Add(time.Duration(sp.Duration) * time.Microsecond)
			status, errSig := tempoJaegerStatus(attrs)
			resolvedTrace := strings.TrimSpace(sp.TraceID)
			if resolvedTrace == "" {
				resolvedTrace = strings.TrimSpace(jt.TraceID)
			}
			if resolvedTrace == "" {
				resolvedTrace = traceID
			}
			out = append(out, tempoNormalizedSpan{
				traceID:      resolvedTrace,
				spanID:       strings.TrimSpace(sp.SpanID),
				parentSpanID: parentID,
				name:         sp.OperationName,
				start:        start,
				end:          end,
				status:       status,
				errSig:       errSig,
				attrs:        attrs,
			})
		}
	}
	return out
}

func tempoBuildHeader(traceID string, sp tempoNormalizedSpan) model.SpanHeader {
	inBody, outBody := tempoExtractPayloadBodies(sp.attrs)
	headerAttrs := tempoStripPayloadAttrs(sp.attrs)
	kind, modelName, provider, workflowNode, tokens, costUSD, ttftMs := NormalizeOTelAttributes(headerAttrs, sp.name)

	end := sp.end
	if end.Before(sp.start) {
		end = sp.start
	}
	return model.SpanHeader{
		SpanID:         sp.spanID,
		TraceID:        sp.traceID,
		ParentSpanID:   sp.parentSpanID,
		Name:           sp.name,
		Kind:           kind,
		Model:          modelName,
		Provider:       provider,
		StartTime:      sp.start,
		EndTime:        end,
		TTFTMs:         ttftMs,
		Tokens:         tokens,
		CostUSD:        costUSD,
		Status:         sp.status,
		ErrorSignature: sp.errSig,
		WorkflowNode:   workflowNode,
		Attributes:     headerAttrs,
		Payload: model.PayloadRef{
			Backend:     "tempo",
			TraceID:     traceID,
			SpanID:      sp.spanID,
			InputBytes:  int64(len(inBody)),
			OutputBytes: int64(len(outBody)),
			Loaded:      false,
		},
	}
}

func tempoExtractPayloadBodies(attrs map[string]string) (string, string) {
	inBody := firstAttr(attrs, "gen_ai.prompt", "gen_ai.input.messages", "input.value", "llm.prompts", "mlflow.spanInputs")
	outBody := firstAttr(attrs, "gen_ai.completion", "gen_ai.output.messages", "output.value", "llm.completions", "mlflow.spanOutputs")
	return inBody, outBody
}

func tempoStripPayloadAttrs(attrs map[string]string) map[string]string {
	out := make(map[string]string, len(attrs))
	for k, v := range attrs {
		if tempoIsPayloadKey(k) {
			continue
		}
		out[k] = v
	}
	return out
}

func tempoIsPayloadKey(k string) bool {
	switch k {
	case "gen_ai.prompt", "gen_ai.completion",
		"gen_ai.input.messages", "gen_ai.output.messages",
		"input.value", "output.value",
		"llm.prompts", "llm.completions",
		"mlflow.spanInputs", "mlflow.spanOutputs":
		return true
	default:
		return false
	}
}

func tempoOTLPAttrsToMap(kvs []tempoOTLPKeyValue) map[string]string {
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		if kv.Key == "" {
			continue
		}
		out[kv.Key] = tempoOTLPValToString(kv.Value)
	}
	return out
}

func tempoOTLPValToString(v tempoOTLPValue) string {
	switch {
	case v.StringValue != nil:
		return *v.StringValue
	case len(v.IntValue) > 0 && string(v.IntValue) != "null":
		return strings.Trim(strings.TrimSpace(string(v.IntValue)), `"`)
	case v.DoubleValue != nil:
		return strconv.FormatFloat(*v.DoubleValue, 'f', -1, 64)
	case v.BoolValue != nil:
		return strconv.FormatBool(*v.BoolValue)
	default:
		return ""
	}
}

func tempoJaegerTagsToMap(tags []tempoJaegerTag) map[string]string {
	out := make(map[string]string, len(tags))
	for _, t := range tags {
		if t.Key == "" {
			continue
		}
		out[t.Key] = fmt.Sprint(t.Value)
	}
	return out
}

func tempoMergeAttrs(base, override map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(override))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range override {
		out[k] = v
	}
	return out
}

func tempoOTLPStatus(st tempoOTLPStatusObj, attrs map[string]string) (model.SpanStatus, string) {
	code := strings.ToUpper(strings.Trim(strings.TrimSpace(string(st.Code)), `"`))
	switch code {
	case "STATUS_CODE_ERROR", "ERROR", "2":
		sig := strings.TrimSpace(st.Message)
		if sig == "" {
			sig = firstAttr(attrs, "error.type", "exception.type", "exception.message")
		}
		return model.SpanStatusError, sig
	case "STATUS_CODE_OK", "OK", "1":
		return model.SpanStatusOK, ""
	default:
		return model.SpanStatusUnset, ""
	}
}

func tempoJaegerStatus(attrs map[string]string) (model.SpanStatus, string) {
	if strings.EqualFold(attrs["error"], "true") || strings.EqualFold(attrs["otel.status_code"], "ERROR") {
		sig := firstAttr(attrs, "otel.status_description", "error.type", "exception.message")
		return model.SpanStatusError, sig
	}
	if strings.EqualFold(attrs["otel.status_code"], "OK") {
		return model.SpanStatusOK, ""
	}
	return model.SpanStatusUnset, ""
}

func tempoNormalizeBaseURL(raw string) (string, error) {
	normalized, err := ValidateBaseURL(raw)
	if err != nil {
		return "", fmt.Errorf("tempo: %w", err)
	}
	return normalized, nil
}

func tempoParseNanos(raw json.RawMessage) time.Time {
	s := strings.Trim(strings.TrimSpace(string(raw)), `"`)
	if s == "" || s == "null" {
		return time.Time{}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}

type tempoNormalizedSpan struct {
	traceID      string
	spanID       string
	parentSpanID string
	name         string
	start        time.Time
	end          time.Time
	status       model.SpanStatus
	errSig       string
	attrs        map[string]string
}

type tempoSearchResponse struct {
	Traces []struct {
		TraceID           string          `json:"traceID"`
		RootServiceName   string          `json:"rootServiceName"`
		RootTraceName     string          `json:"rootTraceName"`
		StartTimeUnixNano json.RawMessage `json:"startTimeUnixNano"`
	} `json:"traces"`
}

type tempoTraceDocument struct {
	Batches       []tempoOTLPResourceSpan `json:"batches"`
	ResourceSpans []tempoOTLPResourceSpan `json:"resourceSpans"`
	Data          []tempoJaegerTrace      `json:"data"`
}

type tempoOTLPResourceSpan struct {
	Resource struct {
		Attributes []tempoOTLPKeyValue `json:"attributes"`
	} `json:"resource"`
	ScopeSpans                  []tempoOTLPScopeSpan `json:"scopeSpans"`
	InstrumentationLibrarySpans []tempoOTLPScopeSpan `json:"instrumentationLibrarySpans"`
}

type tempoOTLPScopeSpan struct {
	Spans []tempoOTLPSpan `json:"spans"`
}

type tempoOTLPSpan struct {
	TraceID           string              `json:"traceId"`
	SpanID            string              `json:"spanId"`
	ParentSpanID      string              `json:"parentSpanId"`
	Name              string              `json:"name"`
	StartTimeUnixNano json.RawMessage     `json:"startTimeUnixNano"`
	EndTimeUnixNano   json.RawMessage     `json:"endTimeUnixNano"`
	Attributes        []tempoOTLPKeyValue `json:"attributes"`
	Status            tempoOTLPStatusObj  `json:"status"`
}

type tempoOTLPStatusObj struct {
	Code    json.RawMessage `json:"code"`
	Message string          `json:"message"`
}

type tempoOTLPKeyValue struct {
	Key   string         `json:"key"`
	Value tempoOTLPValue `json:"value"`
}

type tempoOTLPValue struct {
	StringValue *string         `json:"stringValue,omitempty"`
	IntValue    json.RawMessage `json:"intValue,omitempty"`
	DoubleValue *float64        `json:"doubleValue,omitempty"`
	BoolValue   *bool           `json:"boolValue,omitempty"`
}

type tempoJaegerTrace struct {
	TraceID   string                     `json:"traceID"`
	Spans     []tempoJaegerSpan          `json:"spans"`
	Processes map[string]tempoJaegerProc `json:"processes"`
}

type tempoJaegerProc struct {
	ServiceName string           `json:"serviceName"`
	Tags        []tempoJaegerTag `json:"tags"`
}

type tempoJaegerSpan struct {
	TraceID       string           `json:"traceID"`
	SpanID        string           `json:"spanID"`
	OperationName string           `json:"operationName"`
	References    []tempoJaegerRef `json:"references"`
	StartTime     int64            `json:"startTime"`
	Duration      int64            `json:"duration"`
	Tags          []tempoJaegerTag `json:"tags"`
	ProcessID     string           `json:"processID"`
}

type tempoJaegerRef struct {
	RefType string `json:"refType"`
	SpanID  string `json:"spanID"`
}

type tempoJaegerTag struct {
	Key   string `json:"key"`
	Value any    `json:"value"`
}

var chSafeIdentRe = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// ClickHouseConfig configures a strictly read-only ClickHouse OTel traces connector.
type ClickHouseConfig struct {
	BaseURL    string
	Database   string
	Table      string
	User       string
	Password   string
	HTTPClient *http.Client
}

// ClickHouseConnector queries an OTel traces table in ClickHouse over read-only HTTP.
type ClickHouseConnector struct {
	baseURL  string
	database string
	table    string
	user     string
	password string
	client   *http.Client
}

// NewClickHouseConnector validates cfg and returns a read-only ClickHouseConnector.
func NewClickHouseConnector(cfg ClickHouseConfig) (*ClickHouseConnector, error) {
	base, err := chNormalizeBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, err
	}
	db := strings.TrimSpace(cfg.Database)
	if db == "" {
		db = "default"
	}
	if err := chValidateIdent("database", db); err != nil {
		return nil, err
	}
	table := strings.TrimSpace(cfg.Table)
	if table == "" {
		table = "otel_traces"
	}
	if err := chValidateIdent("table", table); err != nil {
		return nil, err
	}
	client := cfg.HTTPClient
	if client == nil {
		client = NewSafeHTTPClient(60*time.Second, false)
	}
	return &ClickHouseConnector{
		baseURL:  base,
		database: db,
		table:    table,
		user:     strings.TrimSpace(cfg.User),
		password: cfg.Password,
		client:   client,
	}, nil
}

// Name returns the connector identifier.
func (c *ClickHouseConnector) Name() string { return "clickhouse" }

// ListTraces queries ClickHouse for recent trace summaries using readonly=1.
func (c *ClickHouseConnector) ListTraces(ctx context.Context, opts ListOptions) ([]TraceMeta, error) {
	var conds []string
	if !opts.Since.IsZero() {
		conds = append(conds, fmt.Sprintf("Timestamp >= '%s'", opts.Since.UTC().Format(time.RFC3339)))
	}
	if proj := strings.TrimSpace(opts.Project); proj != "" {
		if err := chValidateIdent("project", proj); err != nil {
			return nil, err
		}
		conds = append(conds, fmt.Sprintf("ServiceName = '%s'", proj))
	}

	limit := opts.Limit
	if limit <= 0 {
		limit = 50
	}

	whereClause := ""
	if len(conds) > 0 {
		whereClause = " WHERE " + strings.Join(conds, " AND ")
	}
	query := fmt.Sprintf(
		"SELECT TraceId, any(SpanName) AS Name, min(Timestamp) AS StartTime, count() AS SpanCount, "+
			"countIf(StatusCode = 'STATUS_CODE_ERROR' OR StatusCode = 'Error') AS ErrorCount "+
			"FROM %s.%s%s GROUP BY TraceId ORDER BY StartTime DESC LIMIT %d FORMAT JSONEachRow",
		c.database, c.table, whereClause, limit,
	)

	lines, err := c.chExecQuery(ctx, query)
	if err != nil {
		return nil, err
	}

	metas := make([]TraceMeta, 0, len(lines))
	for _, line := range lines {
		var row chTraceMetaRow
		if err := json.Unmarshal(line, &row); err != nil {
			return nil, fmt.Errorf("clickhouse: decode trace row: %w", err)
		}
		metas = append(metas, TraceMeta{
			TraceID:    row.TraceID,
			Name:       row.Name,
			Source:     c.Name(),
			StartTime:  chParseTime(row.StartTime),
			SpanCount:  int(chParseInt64(row.SpanCount)),
			ErrorCount: int(chParseInt64(row.ErrorCount)),
		})
	}
	return metas, nil
}

// FetchHeaders queries only structural span columns without transferring payload blobs.
func (c *ClickHouseConnector) FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error) {
	traceID = strings.TrimSpace(traceID)
	if err := chValidateIdent("trace_id", traceID); err != nil {
		return nil, err
	}

	query := fmt.Sprintf(
		"SELECT TraceId, SpanId, ParentSpanId, SpanName, Timestamp, Duration, StatusCode, StatusMessage, ServiceName, "+
			"mapFilter((k, v) -> k NOT IN ('gen_ai.prompt','gen_ai.completion','gen_ai.input.messages','gen_ai.output.messages','input.value','output.value','llm.prompts','llm.completions','mlflow.spanInputs','mlflow.spanOutputs'), SpanAttributes) AS HeaderAttributes, "+
			"length(SpanAttributes['gen_ai.prompt']) + length(SpanAttributes['input.value']) + length(SpanAttributes['gen_ai.input.messages']) + length(SpanAttributes['mlflow.spanInputs']) AS InputBytes, "+
			"length(SpanAttributes['gen_ai.completion']) + length(SpanAttributes['output.value']) + length(SpanAttributes['gen_ai.output.messages']) + length(SpanAttributes['mlflow.spanOutputs']) AS OutputBytes "+
			"FROM %s.%s WHERE TraceId = '%s' ORDER BY Timestamp ASC FORMAT JSONEachRow",
		c.database, c.table, traceID,
	)

	lines, err := c.chExecQuery(ctx, query)
	if err != nil {
		return nil, err
	}

	headers := make([]model.SpanHeader, 0, len(lines))
	for _, line := range lines {
		var row chSpanHeaderRow
		if err := json.Unmarshal(line, &row); err != nil {
			return nil, fmt.Errorf("clickhouse: decode span row: %w", err)
		}
		attrs := tempoStripPayloadAttrs(row.HeaderAttributes)
		if row.ServiceName != "" && attrs["service.name"] == "" {
			attrs["service.name"] = row.ServiceName
		}
		kind, modelName, provider, workflowNode, tokens, costUSD, ttftMs := NormalizeOTelAttributes(attrs, row.SpanName)
		start := chParseTime(row.Timestamp)
		dur := time.Duration(chParseInt64(row.Duration))
		if dur < 0 {
			dur = 0
		}
		status, errSig := chParseStatus(row.StatusCode, row.StatusMessage, attrs)

		headers = append(headers, model.SpanHeader{
			SpanID:         row.SpanID,
			TraceID:        row.TraceID,
			ParentSpanID:   row.ParentSpanID,
			Name:           row.SpanName,
			Kind:           kind,
			Model:          modelName,
			Provider:       provider,
			StartTime:      start,
			EndTime:        start.Add(dur),
			TTFTMs:         ttftMs,
			Tokens:         tokens,
			CostUSD:        costUSD,
			Status:         status,
			ErrorSignature: errSig,
			WorkflowNode:   workflowNode,
			Attributes:     attrs,
			Payload: model.PayloadRef{
				Backend:     "clickhouse",
				TraceID:     traceID,
				SpanID:      row.SpanID,
				InputBytes:  chParseInt64(row.InputBytes),
				OutputBytes: chParseInt64(row.OutputBytes),
				Loaded:      false,
			},
		})
	}
	return headers, nil
}

var (
	_ BatchPayloadFetcher = (*TempoConnector)(nil)
	_ BatchPayloadFetcher = (*ClickHouseConnector)(nil)
)

const chPayloadAttrKeysSQL = "'gen_ai.prompt','gen_ai.completion','gen_ai.input.messages','gen_ai.output.messages','input.value','output.value','llm.prompts','llm.completions','mlflow.spanInputs','mlflow.spanOutputs','exception.message','exception.stacktrace','tool.input','tool.output'"

// FetchPayload lazily queries prompt/tool attributes for a single (traceID, spanID).
func (c *ClickHouseConnector) FetchPayload(ctx context.Context, ref model.PayloadRef) (RawPayload, error) {
	traceID := strings.TrimSpace(ref.TraceID)
	spanID := strings.TrimSpace(ref.SpanID)
	if err := chValidateIdent("trace_id", traceID); err != nil {
		return RawPayload{}, err
	}
	if err := chValidateIdent("span_id", spanID); err != nil {
		return RawPayload{}, err
	}

	query := fmt.Sprintf(
		"SELECT SpanId, StatusMessage, "+
			"mapFilter((k, v) -> k IN (%s), SpanAttributes) AS PayloadAttributes "+
			"FROM %s.%s WHERE TraceId = '%s' AND SpanId = '%s' LIMIT 1 FORMAT JSONEachRow",
		chPayloadAttrKeysSQL, c.database, c.table, traceID, spanID,
	)

	lines, err := c.chExecQuery(ctx, query)
	if err != nil {
		return RawPayload{}, err
	}
	if len(lines) == 0 {
		return RawPayload{}, fmt.Errorf("clickhouse: span %q not found in trace %q", spanID, traceID)
	}

	var row chPayloadRow
	if err := json.Unmarshal(lines[0], &row); err != nil {
		return RawPayload{}, fmt.Errorf("clickhouse: decode payload row: %w", err)
	}
	return chBuildPayload(spanID, row.StatusMessage, row.PayloadAttributes), nil
}

// FetchPayloads queries all requested spans per validated trace_id in a single ClickHouse query.
func (c *ClickHouseConnector) FetchPayloads(ctx context.Context, refs []model.PayloadRef) (map[string]RawPayload, error) {
	byTrace := make(map[string][]string)
	seen := make(map[string]map[string]struct{})
	var traceOrder []string
	for _, ref := range refs {
		tid := strings.TrimSpace(ref.TraceID)
		sid := strings.TrimSpace(ref.SpanID)
		if tid == "" || sid == "" {
			continue
		}
		if err := chValidateIdent("trace_id", tid); err != nil {
			return nil, err
		}
		if err := chValidateIdent("span_id", sid); err != nil {
			return nil, err
		}
		if _, ok := byTrace[tid]; !ok {
			traceOrder = append(traceOrder, tid)
			seen[tid] = make(map[string]struct{})
		}
		if _, dup := seen[tid][sid]; dup {
			continue
		}
		seen[tid][sid] = struct{}{}
		byTrace[tid] = append(byTrace[tid], sid)
	}

	out := make(map[string]RawPayload, len(refs))
	for _, tid := range traceOrder {
		spanIDs := byTrace[tid]
		quoted := make([]string, len(spanIDs))
		for i, sid := range spanIDs {
			quoted[i] = "'" + sid + "'"
		}
		query := fmt.Sprintf(
			"SELECT SpanId, StatusMessage, "+
				"mapFilter((k, v) -> k IN (%s), SpanAttributes) AS PayloadAttributes "+
				"FROM %s.%s WHERE TraceId = '%s' AND SpanId IN (%s) FORMAT JSONEachRow",
			chPayloadAttrKeysSQL, c.database, c.table, tid, strings.Join(quoted, ","),
		)

		lines, err := c.chExecQuery(ctx, query)
		if err != nil {
			return out, err
		}
		for _, line := range lines {
			var row chPayloadRow
			if err := json.Unmarshal(line, &row); err != nil {
				return out, fmt.Errorf("clickhouse: decode payload row: %w", err)
			}
			if row.SpanID == "" {
				continue
			}
			out[row.SpanID] = chBuildPayload(row.SpanID, row.StatusMessage, row.PayloadAttributes)
		}
	}
	return out, nil
}

func chBuildPayload(spanID, statusMsg string, attrs map[string]string) RawPayload {
	inBody, outBody := tempoExtractPayloadBodies(attrs)
	if inBody == "" {
		inBody = strings.TrimSpace(attrs["tool.input"])
	}
	if outBody == "" {
		outBody = strings.TrimSpace(attrs["tool.output"])
	}
	var meta map[string]string
	for _, k := range []string{"exception.message", "exception.stacktrace", "tool.input", "tool.output"} {
		if v := strings.TrimSpace(attrs[k]); v != "" {
			if meta == nil {
				meta = make(map[string]string)
			}
			meta[k] = v
		}
	}
	return RawPayload{
		SpanID:        spanID,
		Input:         inBody,
		Output:        outBody,
		Metadata:      meta,
		StatusMessage: strings.TrimSpace(statusMsg),
	}
}

func (c *ClickHouseConnector) chExecQuery(ctx context.Context, sql string) ([][]byte, error) {
	endpoint := c.baseURL + "/?readonly=1"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(sql))
	if err != nil {
		return nil, fmt.Errorf("clickhouse: build request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if c.user != "" || c.password != "" {
		req.SetBasicAuth(c.user, c.password)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("clickhouse: http %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}

	var lines [][]byte
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		lines = append(lines, []byte(line))
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse: read response: %w", err)
	}
	return lines, nil
}

func chValidateIdent(field, val string) error {
	if !chSafeIdentRe.MatchString(val) {
		return fmt.Errorf("clickhouse: invalid %s %q", field, val)
	}
	return nil
}

func chNormalizeBaseURL(raw string) (string, error) {
	normalized, err := ValidateBaseURL(raw)
	if err != nil {
		return "", fmt.Errorf("clickhouse: %w", err)
	}
	return normalized, nil
}

func chParseTime(raw string) time.Time {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}
	}
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

func chParseInt64(raw json.RawMessage) int64 {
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

func chParseStatus(code, msg string, attrs map[string]string) (model.SpanStatus, string) {
	upper := strings.ToUpper(strings.TrimSpace(code))
	switch upper {
	case "STATUS_CODE_ERROR", "ERROR", "2":
		sig := strings.TrimSpace(msg)
		if sig == "" {
			sig = firstAttr(attrs, "error.type", "exception.type", "exception.message")
		}
		return model.SpanStatusError, sig
	case "STATUS_CODE_OK", "OK", "1":
		return model.SpanStatusOK, ""
	default:
		return model.SpanStatusUnset, ""
	}
}

type chTraceMetaRow struct {
	TraceID    string          `json:"TraceId"`
	Name       string          `json:"Name"`
	StartTime  string          `json:"StartTime"`
	SpanCount  json.RawMessage `json:"SpanCount"`
	ErrorCount json.RawMessage `json:"ErrorCount"`
}

type chSpanHeaderRow struct {
	TraceID          string            `json:"TraceId"`
	SpanID           string            `json:"SpanId"`
	ParentSpanID     string            `json:"ParentSpanId"`
	SpanName         string            `json:"SpanName"`
	Timestamp        string            `json:"Timestamp"`
	Duration         json.RawMessage   `json:"Duration"`
	StatusCode       string            `json:"StatusCode"`
	StatusMessage    string            `json:"StatusMessage"`
	ServiceName      string            `json:"ServiceName"`
	HeaderAttributes map[string]string `json:"HeaderAttributes"`
	InputBytes       json.RawMessage   `json:"InputBytes"`
	OutputBytes      json.RawMessage   `json:"OutputBytes"`
}

type chPayloadRow struct {
	SpanID            string            `json:"SpanId"`
	StatusMessage     string            `json:"StatusMessage"`
	PayloadAttributes map[string]string `json:"PayloadAttributes"`
}
