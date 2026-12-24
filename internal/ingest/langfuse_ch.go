package ingest

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

const lfchDefaultMaxBodyBytes int64 = 256 << 20

var lfchRequiredObservationCols = []string{"id", "trace_id", "project_id", "type", "start_time"}

var (
	_ Connector           = (*LangfuseCHConnector)(nil)
	_ BatchPayloadFetcher = (*LangfuseCHConnector)(nil)
	_ RemoteTriager       = (*LangfuseCHConnector)(nil)
	_ WindowFetcher       = (*LangfuseCHConnector)(nil)
)

// LangfuseCHConfig configures a read-only ClickHouse connector for self-hosted Langfuse v3+.
type LangfuseCHConfig struct {
	BaseURL      string
	Database     string
	ProjectID    string
	User         string
	Password     string
	HTTPClient   *http.Client
	MaxBodyBytes int64
}

// LangfuseCHConnector queries Langfuse v3+ ClickHouse tables directly over read-only HTTP.
type LangfuseCHConnector struct {
	baseURL          string
	database         string
	projectID        string
	user             string
	password         string
	client           *http.Client
	maxBodyBytes     int64
	probeOnce        sync.Once
	probeErr         error
	hasStatusMessage bool
}

// NewLangfuseCHConnector validates cfg and returns a read-only LangfuseCHConnector.
func NewLangfuseCHConnector(cfg LangfuseCHConfig) (*LangfuseCHConnector, error) {
	base, err := ValidateBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("langfuse-ch: %w", err)
	}
	db := strings.TrimSpace(cfg.Database)
	if db == "" {
		db = "default"
	}
	if !chSafeIdentRe.MatchString(db) {
		return nil, fmt.Errorf("langfuse-ch: invalid database %q", db)
	}
	projectID := strings.TrimSpace(cfg.ProjectID)
	if projectID == "" {
		return nil, errors.New("langfuse-ch: project_id is required")
	}
	client := cfg.HTTPClient
	if client == nil {
		client = NewSafeHTTPClient(60*time.Second, false)
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = lfchDefaultMaxBodyBytes
	}
	return &LangfuseCHConnector{
		baseURL:      base,
		database:     db,
		projectID:    projectID,
		user:         strings.TrimSpace(cfg.User),
		password:     cfg.Password,
		client:       client,
		maxBodyBytes: maxBody,
	}, nil
}

// Name returns the connector identifier.
func (c *LangfuseCHConnector) Name() string { return "langfuse-ch" }

// ListTraces queries ClickHouse traces filtered by project_id and optional since bound.
func (c *LangfuseCHConnector) ListTraces(ctx context.Context, opts ListOptions) ([]TraceMeta, error) {
	if err := c.ensureSchema(ctx); err != nil {
		return nil, err
	}
	pid := c.projectID
	if p := strings.TrimSpace(opts.Project); p != "" {
		pid = p
	}
	limit := opts.Limit
	if limit <= 0 {
		limit = 50
	}
	params := map[string]string{
		"pid":   pid,
		"limit": strconv.Itoa(limit),
	}
	where := "project_id = {pid:String}"
	if !opts.Since.IsZero() {
		params["since"] = lfchFormatTime(opts.Since)
		where += " AND timestamp >= {since:String}"
	}
	sql := fmt.Sprintf(
		"SELECT id, name, timestamp, event_ts, is_deleted FROM %s.traces WHERE %s ORDER BY id, event_ts DESC LIMIT 1 BY id LIMIT {limit:UInt64} FORMAT JSONEachRow",
		c.database, where,
	)

	var metas []TraceMeta
	err := c.execStream(ctx, sql, params, func(dec *json.Decoder) error {
		var row lfchTraceRow
		if err := dec.Decode(&row); err != nil {
			return err
		}
		if lfchIsDeleted(row.IsDeleted) {
			return nil
		}
		metas = append(metas, TraceMeta{
			TraceID:   row.ID,
			Name:      row.Name,
			Source:    c.Name(),
			StartTime: chParseTime(row.Timestamp),
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(metas, func(i, j int) bool {
		if metas[i].StartTime.Equal(metas[j].StartTime) {
			return metas[i].TraceID < metas[j].TraceID
		}
		return metas[i].StartTime.After(metas[j].StartTime)
	})
	return metas, nil
}

// FetchHeaders streams header-only observation columns for traceID with 48h partition pruning.
func (c *LangfuseCHConnector) FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error) {
	return c.FetchHeadersWindow(ctx, traceID, time.Time{}, time.Time{})
}

// FetchHeadersWindow streams header-only observation columns within an optional [from, to] window.
func (c *LangfuseCHConnector) FetchHeadersWindow(ctx context.Context, traceID string, from, to time.Time) ([]model.SpanHeader, error) {
	if err := c.ensureSchema(ctx); err != nil {
		return nil, err
	}
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		return nil, errors.New("langfuse-ch: trace_id is required")
	}
	if from.IsZero() {
		traceTS, err := c.lookupTraceTime(ctx, traceID)
		if err != nil {
			return nil, err
		}
		if !traceTS.IsZero() {
			from = traceTS.Add(-48 * time.Hour)
		}
	}

	params := map[string]string{
		"pid": c.projectID,
		"tid": traceID,
	}
	where := "project_id = {pid:String} AND trace_id = {tid:String}"
	if !from.IsZero() {
		params["since"] = lfchFormatTime(from)
		where += " AND start_time >= {since:String}"
	}
	if !to.IsZero() {
		params["until"] = lfchFormatTime(to)
		where += " AND start_time <= {until:String}"
	}

	sql := fmt.Sprintf(
		"SELECT id, trace_id, parent_observation_id, type, name, level, status_message, start_time, end_time, completion_start_time, provided_model_name, usage_details, cost_details, total_cost, event_ts, is_deleted FROM %s.observations WHERE %s FORMAT JSONEachRow",
		c.database, where,
	)

	ReportProgress(ctx, FetchProgress{
		Phase:   "fetching",
		TraceID: traceID,
		Backend: c.Name(),
		Percent: -1,
		Message: "Querying ClickHouse observations...",
	})

	byID := make(map[string]lfchDedupEntry)
	streamed := 0
	err := c.execStream(ctx, sql, params, func(dec *json.Decoder) error {
		var row lfchObservationRow
		if err := dec.Decode(&row); err != nil {
			return err
		}
		if row.ID == "" {
			return nil
		}
		evTS := chParseTime(row.EventTS)
		if prev, ok := byID[row.ID]; ok && !lfchNewerEvent(evTS, row.EventTS, prev.eventTS, prev.eventTSRaw) {
			return nil
		}
		byID[row.ID] = lfchDedupEntry{
			header:     lfchNormalizeRow(row, traceID),
			eventTS:    evTS,
			eventTSRaw: row.EventTS,
			deleted:    lfchIsDeleted(row.IsDeleted),
		}
		streamed++
		if streamed%1000 == 0 {
			ReportProgress(ctx, FetchProgress{
				Phase:        "fetching",
				TraceID:      traceID,
				Backend:      c.Name(),
				SpansFetched: streamed,
				Percent:      -1,
				Message:      fmt.Sprintf("Streaming ClickHouse rows · %d spans", streamed),
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	headers := make([]model.SpanHeader, 0, len(byID))
	for _, entry := range byID {
		if entry.deleted {
			continue
		}
		headers = append(headers, entry.header)
	}
	sort.Slice(headers, func(i, j int) bool {
		if headers[i].StartTime.Equal(headers[j].StartTime) {
			return headers[i].SpanID < headers[j].SpanID
		}
		return headers[i].StartTime.Before(headers[j].StartTime)
	})
	return headers, nil
}

// TriageRemote computes an approximate Zoom 0 TraceSummary in one ClickHouse aggregate query.
func (c *LangfuseCHConnector) TriageRemote(ctx context.Context, traceID string, _ RemoteTriageOptions) (model.TraceSummary, error) {
	if err := c.ensureSchema(ctx); err != nil {
		return model.TraceSummary{}, err
	}
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		return model.TraceSummary{}, errors.New("langfuse-ch: trace_id is required")
	}

	sql := fmt.Sprintf(
		"SELECT count() AS span_count, min(start_time) AS min_start, max(end_time) AS max_end, "+
			"sum(total_cost) AS total_cost, sum(usage_details['input']) AS input_tokens, "+
			"sum(usage_details['output']) AS output_tokens, countIf(level='ERROR') AS error_count, "+
			"quantile(0.95)(dateDiff('millisecond', start_time, end_time)) AS p95_ms "+
			"FROM %s.observations WHERE project_id = {pid:String} AND trace_id = {tid:String} AND is_deleted = 0 FORMAT JSONEachRow",
		c.database,
	)
	params := map[string]string{
		"pid": c.projectID,
		"tid": traceID,
	}

	var agg lfchTriageRow
	var gotRow bool
	err := c.execStream(ctx, sql, params, func(dec *json.Decoder) error {
		if err := dec.Decode(&agg); err != nil {
			return err
		}
		gotRow = true
		return nil
	})
	if err != nil {
		return model.TraceSummary{}, err
	}

	summary := model.TraceSummary{
		TraceID:       traceID,
		Source:        c.Name(),
		WorkflowShape: model.WorkflowShape("unknown"),
		Approximate:   true,
	}
	if !gotRow {
		return summary, nil
	}

	minStart := chParseTime(agg.MinStart)
	maxEnd := chParseTime(agg.MaxEnd)
	if !minStart.IsZero() && !maxEnd.IsZero() && !maxEnd.Before(minStart) {
		summary.WallDuration = maxEnd.Sub(minStart)
		summary.ActiveDuration = summary.WallDuration
	}
	summary.SpanCount = int(chParseInt64(agg.SpanCount))
	summary.Tokens = model.TokenUsage{
		Input:  chParseInt64(agg.InputTokens),
		Output: chParseInt64(agg.OutputTokens),
	}
	summary.CostUSD = lfClampFloat(lfchParseFloat64(agg.TotalCost))
	summary.ErrorCount = int(chParseInt64(agg.ErrorCount))
	return summary, nil
}

// FetchPayload lazily loads input, output, metadata, and optional status_message for a single observation.
func (c *LangfuseCHConnector) FetchPayload(ctx context.Context, ref model.PayloadRef) (RawPayload, error) {
	if err := c.ensureSchema(ctx); err != nil {
		return RawPayload{}, err
	}
	traceID := strings.TrimSpace(ref.TraceID)
	spanID := strings.TrimSpace(ref.SpanID)
	if traceID == "" {
		return RawPayload{}, errors.New("langfuse-ch: trace_id is required")
	}
	if spanID == "" {
		return RawPayload{}, errors.New("langfuse-ch: span_id is required")
	}

	cols := "input, output, metadata"
	if c.hasStatusMessage {
		cols += ", status_message"
	}
	sql := fmt.Sprintf(
		"SELECT %s FROM %s.observations WHERE project_id = {pid:String} AND trace_id = {tid:String} AND id = {sid:String} AND is_deleted = 0 ORDER BY event_ts DESC LIMIT 1 FORMAT JSONEachRow",
		cols, c.database,
	)
	params := map[string]string{
		"pid": c.projectID,
		"tid": traceID,
		"sid": spanID,
	}

	var raw json.RawMessage
	var found bool
	err := c.execStream(ctx, sql, params, func(dec *json.Decoder) error {
		if err := dec.Decode(&raw); err != nil {
			return err
		}
		found = true
		return nil
	})
	if err != nil {
		var httpErr *lfchHTTPError
		if errors.As(err, &httpErr) && lfchIsGrantDenied(httpErr) {
			return RawPayload{}, fmt.Errorf("langfuse-ch: column-level GRANT blocks input/output access for span %q: %w", spanID, err)
		}
		return RawPayload{}, err
	}
	if !found {
		return RawPayload{}, fmt.Errorf("langfuse-ch: observation %q not found in trace %q", spanID, traceID)
	}
	var row lfchPayloadRow
	if err := json.Unmarshal(raw, &row); err != nil {
		return RawPayload{}, fmt.Errorf("langfuse-ch: decode payload row: %w", err)
	}
	return RawPayload{
		SpanID:        spanID,
		Input:         lfRawToString(row.Input),
		Output:        lfRawToString(row.Output),
		Metadata:      lfStringMap(row.Metadata),
		StatusMessage: strings.TrimSpace(row.StatusMessage),
		RawJSON:       append(json.RawMessage(nil), raw...),
	}, nil
}

// FetchPayloads loads multiple observations in one parameterized ClickHouse query per trace_id.
func (c *LangfuseCHConnector) FetchPayloads(ctx context.Context, refs []model.PayloadRef) (map[string]RawPayload, error) {
	if err := c.ensureSchema(ctx); err != nil {
		return nil, err
	}
	byTrace := make(map[string][]string)
	seen := make(map[string]map[string]struct{})
	var traceOrder []string
	for _, ref := range refs {
		tid := strings.TrimSpace(ref.TraceID)
		sid := strings.TrimSpace(ref.SpanID)
		if tid == "" || sid == "" {
			continue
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
	cols := "id, input, output, metadata, event_ts"
	if c.hasStatusMessage {
		cols = "id, input, output, metadata, status_message, event_ts"
	}

	for _, tid := range traceOrder {
		spanIDs := byTrace[tid]
		params := map[string]string{
			"pid": c.projectID,
			"tid": tid,
		}
		placeholders := make([]string, len(spanIDs))
		for i, sid := range spanIDs {
			pname := "sid_" + strconv.Itoa(i)
			params[pname] = sid
			placeholders[i] = "{" + pname + ":String}"
		}
		sql := fmt.Sprintf(
			"SELECT %s FROM %s.observations WHERE project_id = {pid:String} AND trace_id = {tid:String} AND id IN (%s) AND is_deleted = 0 ORDER BY id, event_ts DESC LIMIT 1 BY id FORMAT JSONEachRow",
			cols, c.database, strings.Join(placeholders, ", "),
		)

		type dedupPayload struct {
			payload    RawPayload
			eventTS    time.Time
			eventTSRaw string
		}
		best := make(map[string]dedupPayload, len(spanIDs))
		err := c.execStream(ctx, sql, params, func(dec *json.Decoder) error {
			var raw json.RawMessage
			if err := dec.Decode(&raw); err != nil {
				return err
			}
			var row lfchPayloadRow
			if err := json.Unmarshal(raw, &row); err != nil {
				return err
			}
			if row.ID == "" {
				return nil
			}
			evTS := chParseTime(row.EventTS)
			if prev, ok := best[row.ID]; ok && !lfchNewerEvent(evTS, row.EventTS, prev.eventTS, prev.eventTSRaw) {
				return nil
			}
			best[row.ID] = dedupPayload{
				payload: RawPayload{
					SpanID:        row.ID,
					Input:         lfRawToString(row.Input),
					Output:        lfRawToString(row.Output),
					Metadata:      lfStringMap(row.Metadata),
					StatusMessage: strings.TrimSpace(row.StatusMessage),
					RawJSON:       append(json.RawMessage(nil), raw...),
				},
				eventTS:    evTS,
				eventTSRaw: row.EventTS,
			}
			return nil
		})
		if err != nil {
			var httpErr *lfchHTTPError
			if errors.As(err, &httpErr) && lfchIsGrantDenied(httpErr) {
				return out, fmt.Errorf("langfuse-ch: column-level GRANT blocks input/output access for trace %q: %w", tid, err)
			}
			return out, err
		}
		for sid, entry := range best {
			out[sid] = entry.payload
		}
	}
	return out, nil
}

func (c *LangfuseCHConnector) ensureSchema(ctx context.Context) error {
	c.probeOnce.Do(func() {
		sql := fmt.Sprintf("DESCRIBE TABLE %s.observations FORMAT JSONEachRow", c.database)
		cols := make(map[string]bool)
		err := c.execStream(ctx, sql, nil, func(dec *json.Decoder) error {
			var row struct {
				Name string `json:"name"`
			}
			if err := dec.Decode(&row); err != nil {
				return err
			}
			if name := strings.TrimSpace(row.Name); name != "" {
				cols[name] = true
			}
			return nil
		})
		if err != nil {
			c.probeErr = fmt.Errorf("langfuse-ch: schema probe failed: %w", err)
			return
		}
		var missing []string
		for _, req := range lfchRequiredObservationCols {
			if !cols[req] {
				missing = append(missing, req)
			}
		}
		if len(missing) > 0 {
			c.probeErr = fmt.Errorf("langfuse-ch: observations schema missing required columns: %s", strings.Join(missing, ", "))
			return
		}
		c.hasStatusMessage = cols["status_message"]
	})
	return c.probeErr
}

func (c *LangfuseCHConnector) lookupTraceTime(ctx context.Context, traceID string) (time.Time, error) {
	sql := fmt.Sprintf(
		"SELECT timestamp FROM %s.traces WHERE project_id = {pid:String} AND id = {tid:String} ORDER BY event_ts DESC LIMIT 1 FORMAT JSONEachRow",
		c.database,
	)
	params := map[string]string{
		"pid": c.projectID,
		"tid": traceID,
	}
	var ts time.Time
	err := c.execStream(ctx, sql, params, func(dec *json.Decoder) error {
		var row struct {
			Timestamp string `json:"timestamp"`
		}
		if err := dec.Decode(&row); err != nil {
			return err
		}
		ts = chParseTime(row.Timestamp)
		return nil
	})
	if err != nil {
		return time.Time{}, err
	}
	return ts, nil
}

func (c *LangfuseCHConnector) execStream(ctx context.Context, sql string, params map[string]string, onRow func(*json.Decoder) error) error {
	q := url.Values{}
	q.Set("readonly", "1")
	for k, v := range params {
		q.Set("param_"+k, v)
	}
	endpoint := c.baseURL + "/?" + q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(sql))
	if err != nil {
		return fmt.Errorf("langfuse-ch: build request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	req.Header.Set("Accept-Encoding", "gzip")
	if c.user != "" || c.password != "" {
		req.SetBasicAuth(c.user, c.password)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("langfuse-ch: request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return &lfchHTTPError{
			statusCode: resp.StatusCode,
			body:       strings.TrimSpace(string(snippet)),
		}
	}

	var reader io.Reader = resp.Body
	if strings.EqualFold(resp.Header.Get("Content-Encoding"), "gzip") {
		gz, err := gzip.NewReader(resp.Body)
		if err != nil {
			return fmt.Errorf("langfuse-ch: open gzip stream: %w", err)
		}
		defer gz.Close()
		reader = gz
	}

	limited := newLimitCheckReader(reader, c.maxBodyBytes)
	dec := json.NewDecoder(limited)
	for {
		if err := onRow(dec); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			if limited.exceeded || errors.Is(err, ErrResponseTooLarge) {
				return fmt.Errorf("langfuse-ch response exceeded %d-byte limit: %w", c.maxBodyBytes, ErrResponseTooLarge)
			}
			return fmt.Errorf("langfuse-ch: decode row: %w", err)
		}
	}
	if limited.exceeded {
		return fmt.Errorf("langfuse-ch response exceeded %d-byte limit: %w", c.maxBodyBytes, ErrResponseTooLarge)
	}
	return nil
}

type lfchHTTPError struct {
	statusCode int
	body       string
}

func (e *lfchHTTPError) Error() string {
	return fmt.Sprintf("langfuse-ch: http %d: %s", e.statusCode, e.body)
}

func lfchIsGrantDenied(err *lfchHTTPError) bool {
	if err.statusCode == http.StatusForbidden {
		return true
	}
	upper := strings.ToUpper(err.body)
	return strings.Contains(upper, "ACCESS_DENIED") || strings.Contains(upper, "NOT ENOUGH PRIVILEGES")
}

type lfchTraceRow struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Timestamp string          `json:"timestamp"`
	EventTS   string          `json:"event_ts"`
	IsDeleted json.RawMessage `json:"is_deleted"`
}

type lfchObservationRow struct {
	ID                  string                     `json:"id"`
	TraceID             string                     `json:"trace_id"`
	ParentObservationID string                     `json:"parent_observation_id"`
	Type                string                     `json:"type"`
	Name                string                     `json:"name"`
	Level               string                     `json:"level"`
	StatusMessage       string                     `json:"status_message"`
	StartTime           string                     `json:"start_time"`
	EndTime             string                     `json:"end_time"`
	CompletionStartTime string                     `json:"completion_start_time"`
	ProvidedModelName   string                     `json:"provided_model_name"`
	UsageDetails        map[string]json.RawMessage `json:"usage_details"`
	CostDetails         map[string]json.RawMessage `json:"cost_details"`
	TotalCost           json.RawMessage            `json:"total_cost"`
	EventTS             string                     `json:"event_ts"`
	IsDeleted           json.RawMessage            `json:"is_deleted"`
}

type lfchTriageRow struct {
	SpanCount    json.RawMessage `json:"span_count"`
	MinStart     string          `json:"min_start"`
	MaxEnd       string          `json:"max_end"`
	TotalCost    json.RawMessage `json:"total_cost"`
	InputTokens  json.RawMessage `json:"input_tokens"`
	OutputTokens json.RawMessage `json:"output_tokens"`
	ErrorCount   json.RawMessage `json:"error_count"`
	P95Ms        json.RawMessage `json:"p95_ms"`
}

type lfchPayloadRow struct {
	ID            string          `json:"id"`
	Input         json.RawMessage `json:"input"`
	Output        json.RawMessage `json:"output"`
	Metadata      map[string]any  `json:"metadata"`
	StatusMessage string          `json:"status_message"`
	EventTS       string          `json:"event_ts"`
}

type lfchDedupEntry struct {
	header     model.SpanHeader
	eventTS    time.Time
	eventTSRaw string
	deleted    bool
}

func lfchNormalizeRow(row lfchObservationRow, fallbackTraceID string) model.SpanHeader {
	traceID := strings.TrimSpace(row.TraceID)
	if traceID == "" {
		traceID = fallbackTraceID
	}
	start := chParseTime(row.StartTime)
	end := chParseTime(row.EndTime)
	if end.IsZero() || end.Before(start) {
		end = start
	}
	var ttftMs float64
	if compStart := chParseTime(row.CompletionStartTime); !compStart.IsZero() && !start.IsZero() && !compStart.Before(start) {
		ttftMs = float64(compStart.Sub(start)) / float64(time.Millisecond)
	}

	status := model.SpanStatusOK
	errSig := ""
	if strings.EqualFold(strings.TrimSpace(row.Level), "ERROR") {
		status = model.SpanStatusError
		errSig = strings.TrimSpace(row.StatusMessage)
		if errSig == "" {
			errSig = "error"
		}
	}

	usageMap := lfchParseFloatMap(row.UsageDetails)
	costMap := lfchParseFloatMap(row.CostDetails)
	cost := lfchResolveCost(row.TotalCost, costMap)

	return model.SpanHeader{
		SpanID:         row.ID,
		TraceID:        traceID,
		ParentSpanID:   row.ParentObservationID,
		Name:           row.Name,
		Kind:           lfClassifyKind(row.Type, row.Name, nil),
		Model:          strings.TrimSpace(row.ProvidedModelName),
		StartTime:      start,
		EndTime:        end,
		TTFTMs:         ttftMs,
		Tokens:         lfNormalizeTokens(usageMap, nil),
		CostUSD:        cost,
		Status:         status,
		ErrorSignature: errSig,
		Payload: model.PayloadRef{
			Backend: "langfuse-ch",
			TraceID: traceID,
			SpanID:  row.ID,
			Loaded:  false,
		},
	}
}

func lfchResolveCost(rawTotal json.RawMessage, details map[string]float64) float64 {
	if s := strings.Trim(strings.TrimSpace(string(rawTotal)), `"`); s != "" && s != "null" {
		if v, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) {
			return lfClampFloat(v)
		}
	}
	if len(details) == 0 {
		return 0
	}
	if total, ok := details["total"]; ok {
		return lfClampFloat(total)
	}
	var sum float64
	for _, v := range details {
		if v > 0 {
			sum += v
		}
	}
	return lfClampFloat(sum)
}

func lfchParseFloatMap(src map[string]json.RawMessage) map[string]float64 {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]float64, len(src))
	for k, raw := range src {
		out[k] = lfchParseFloat64(raw)
	}
	return out
}

func lfchParseFloat64(raw json.RawMessage) float64 {
	s := strings.Trim(strings.TrimSpace(string(raw)), `"`)
	if s == "" || s == "null" {
		return 0
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}

func lfchIsDeleted(raw json.RawMessage) bool {
	s := strings.Trim(strings.TrimSpace(string(raw)), `"`)
	if s == "" || s == "0" || s == "null" || strings.EqualFold(s, "false") {
		return false
	}
	if strings.EqualFold(s, "true") {
		return true
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return err == nil && n != 0
}

func lfchNewerEvent(cand time.Time, candRaw string, prev time.Time, prevRaw string) bool {
	if !cand.IsZero() && !prev.IsZero() {
		return cand.After(prev)
	}
	return candRaw > prevRaw
}

func lfchFormatTime(t time.Time) string {
	return t.UTC().Format("2006-01-02 15:04:05.999")
}
