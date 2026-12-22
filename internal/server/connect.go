package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/profiler"
	"github.com/Medhansh404/seismo/internal/redact"
)

const (
	maxConnectBodyBytes    = 64 << 10
	maxDisconnectBodyBytes = 8 << 10
	defaultTraceListLimit  = 25
	maxTraceListLimit      = 100
	maxUpstreamErrChars    = 240
	connectorHTTPTimeout   = 60 * time.Second
	listTracesTimeout      = 60 * time.Second
)

type connectRequest struct {
	Backend      string `json:"backend"`
	BaseURL      string `json:"base_url"`
	PublicKey    string `json:"public_key"`
	SecretKey    string `json:"secret_key"`
	APIKey       string `json:"api_key"`
	Token        string `json:"token"`
	Project      string `json:"project"`
	ProjectID    string `json:"project_id"`
	ExperimentID string `json:"experiment_id"`
	Database     string `json:"database"`
	Table        string `json:"table"`
	User         string `json:"user"`
	Password     string `json:"password"`
	Remember     bool   `json:"remember"`
}

type connectionResponse struct {
	Connected     bool                  `json:"connected"`
	Backend       string                `json:"backend,omitempty"`
	BaseURL       string                `json:"base_url,omitempty"`
	AccountHint   string                `json:"account_hint,omitempty"`
	SavedBackends []SavedBackendSummary `json:"saved_backends"`
	HasTrace      bool                  `json:"has_trace"`
	TraceID       string                `json:"trace_id,omitempty"`
	Traces        []ingest.TraceMeta    `json:"traces,omitempty"`
}

type disconnectRequest struct {
	Forget  bool   `json:"forget"`
	Backend string `json:"backend"`
}

type loadTraceRequest struct {
	TraceID        string `json:"trace_id"`
	Fast           bool   `json:"fast,omitempty"`
	TimeoutSeconds int    `json:"timeout_seconds,omitempty"`
}

type loadProgressState struct {
	Active    bool  `json:"active"`
	ElapsedMs int64 `json:"elapsed_ms"`
	ingest.FetchProgress
	startedAt time.Time
}

func (s *Server) handleConnection(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	writeJSON(w, http.StatusOK, s.connectionSnapshot(nil))
}

func (s *Server) handleConnect(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxConnectBodyBytes+1))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	if len(body) > maxConnectBodyBytes {
		writeJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	var req connectRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.Remember && s.isSharedMode() {
		writeJSONError(w, http.StatusBadRequest, "remembering credentials is disabled in shared mode")
		return
	}

	backend := strings.ToLower(strings.TrimSpace(req.Backend))
	saved := &SavedConnections{}
	if !s.isSharedMode() {
		s.configMu.Lock()
		loaded, _ := LoadSavedConnections(s.configDir)
		s.configMu.Unlock()
		if loaded != nil {
			saved = loaded
		}
	}

	httpClient := ingest.NewSafeHTTPClient(connectorHTTPTimeout, s.isSharedMode())
	ckptDir := ""
	if !s.isSharedMode() {
		ckptDir = ingest.DefaultCheckpointDir()
	}
	conn, baseURL, hint, listProject, err := buildConnectorFromRequest(backend, req, saved, httpClient, ckptDir)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), listTracesTimeout)
	defer cancel()
	traces, err := conn.ListTraces(ctx, ingest.ListOptions{
		Limit:   defaultTraceListLimit,
		Project: listProject,
	})
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, fmt.Sprintf("failed to connect to %s: %s", backend, sanitizeUpstreamError(err)))
		return
	}
	if traces == nil {
		traces = []ingest.TraceMeta{}
	}

	if req.Remember {
		s.configMu.Lock()
		fresh, loadErr := LoadSavedConnections(s.configDir)
		if loadErr != nil {
			s.configMu.Unlock()
			writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("failed to load saved credentials: %s", sanitizeUpstreamError(loadErr)))
			return
		}
		if fresh == nil {
			fresh = &SavedConnections{}
		}
		applySavedEntry(fresh, backend, req, baseURL)
		saveErr := SaveConnections(s.configDir, fresh)
		s.configMu.Unlock()
		if saveErr != nil {
			writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("failed to save credentials: %s", sanitizeUpstreamError(saveErr)))
			return
		}
	}

	if !s.isSharedMode() {
		if cached, cerr := ingest.NewCachedConnector(conn, ingest.DiskCacheConfig{
			BaseURL:    baseURL,
			AccountKey: hint,
		}); cerr == nil {
			conn = cached
		}
	}

	s.mu.Lock()
	s.connector = conn
	s.connBaseURL = baseURL
	s.connHint = hint
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, s.connectionSnapshot(traces))
}

func (s *Server) handleDisconnect(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var req disconnectRequest
	if r.Body != nil {
		body, err := io.ReadAll(io.LimitReader(r.Body, maxDisconnectBodyBytes+1))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "failed to read request body")
			return
		}
		if len(body) > maxDisconnectBodyBytes {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		if len(strings.TrimSpace(string(body))) > 0 {
			if !requireJSONContentType(w, r) {
				return
			}
			if err := json.Unmarshal(body, &req); err != nil {
				writeJSONError(w, http.StatusBadRequest, "invalid JSON body")
				return
			}
		}
	}
	if req.Forget && s.isSharedMode() {
		writeJSONError(w, http.StatusBadRequest, "forgetting credentials is disabled in shared mode")
		return
	}

	target := strings.ToLower(strings.TrimSpace(req.Backend))
	s.mu.Lock()
	activeName := ""
	if s.connector != nil {
		activeName = s.connector.Name()
	}
	if target == "" || strings.EqualFold(target, activeName) {
		s.connector = nil
		s.connBaseURL = ""
		s.connHint = ""
	}
	s.mu.Unlock()

	if req.Forget {
		forgetTarget := target
		if forgetTarget == "" {
			forgetTarget = activeName
		}
		s.configMu.Lock()
		delErr := DeleteSavedBackend(s.configDir, forgetTarget)
		s.configMu.Unlock()
		if delErr != nil {
			writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("failed to forget saved credentials: %s", sanitizeUpstreamError(delErr)))
			return
		}
	}

	writeJSON(w, http.StatusOK, s.connectionSnapshot(nil))
}

func (s *Server) handleListTraces(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	limit, err := parseIntQuery(r, "limit", defaultTraceListLimit)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if limit <= 0 {
		limit = defaultTraceListLimit
	}
	if limit > maxTraceListLimit {
		limit = maxTraceListLimit
	}
	project := strings.TrimSpace(r.URL.Query().Get("project"))

	s.mu.RLock()
	conn := s.connector
	s.mu.RUnlock()
	if conn == nil {
		writeJSONError(w, http.StatusBadRequest, "no backend connected")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), listTracesTimeout)
	defer cancel()
	traces, err := conn.ListTraces(ctx, ingest.ListOptions{
		Limit:   limit,
		Project: project,
	})
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, fmt.Sprintf("failed to list traces: %s", sanitizeUpstreamError(err)))
		return
	}
	if traces == nil {
		traces = []ingest.TraceMeta{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"backend": conn.Name(),
		"traces":  traces,
	})
}

func (s *Server) handleLoadTrace(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxConnectBodyBytes+1))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	if len(body) > maxConnectBodyBytes {
		writeJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	var req loadTraceRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	traceID := strings.TrimSpace(req.TraceID)
	if traceID == "" {
		writeJSONError(w, http.StatusBadRequest, "trace_id is required")
		return
	}

	s.mu.RLock()
	conn := s.connector
	s.mu.RUnlock()
	if conn == nil {
		writeJSONError(w, http.StatusBadRequest, "no backend connected")
		return
	}

	ctx := r.Context()
	if req.TimeoutSeconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutSeconds)*time.Second)
		defer cancel()
	}

	// Serialize trace loads so concurrent requests cannot collide on .part checkpoints or progress state.
	s.loadOpMu.Lock()
	defer s.loadOpMu.Unlock()
	if ctx.Err() != nil {
		writeJSONError(w, http.StatusRequestTimeout, "trace load canceled")
		return
	}

	s.startLoadProgress(traceID, conn.Name())
	loadDonePhase := "error"
	loadDonePct := 0
	loadDoneMsg := ""
	defer func() {
		s.finishLoadProgress(loadDonePhase, loadDonePct, loadDoneMsg)
	}()

	if req.Fast {
		if rt, ok := conn.(ingest.RemoteTriager); ok {
			s.updateLoadProgress(ingest.FetchProgress{
				Phase:   "fetching",
				TraceID: traceID,
				Backend: conn.Name(),
				Percent: 50,
				Message: "Running fast server-side triage…",
			})
			summary, ferr := rt.TriageRemote(ctx, traceID, ingest.RemoteTriageOptions{
				IdleGapThreshold: s.profilerConfig().IdleGapThreshold,
			})
			if ferr != nil {
				loadDoneMsg = sanitizeUpstreamError(ferr)
				writeJSONError(w, http.StatusBadGateway, fmt.Sprintf("failed fast triage: %s", sanitizeUpstreamError(ferr)))
				return
			}
			loadDonePhase = "done"
			loadDonePct = 100
			loadDoneMsg = fmt.Sprintf("Fast triage: %d spans", summary.SpanCount)
			writeJSON(w, http.StatusOK, summary)
			return
		}
	}

	progCtx := ingest.WithProgress(ctx, func(p ingest.FetchProgress) {
		s.updateLoadProgress(p)
	})
	headers, err := conn.FetchHeaders(progCtx, traceID)
	isPartial := false
	expectedSpans := 0
	if err != nil {
		var partial *ingest.PartialFetchError
		if errors.As(err, &partial) && len(partial.Headers) > 0 {
			headers = partial.Headers
			isPartial = true
			if partial.TotalSpans > 0 {
				expectedSpans = partial.TotalSpans
			}
		} else {
			if ctx.Err() != nil {
				loadDonePhase = "canceled"
				loadDoneMsg = "Trace load canceled"
			} else {
				loadDoneMsg = sanitizeUpstreamError(err)
			}
			writeJSONError(w, http.StatusBadGateway, fmt.Sprintf("failed to fetch trace headers: %s", sanitizeUpstreamError(err)))
			return
		}
	}
	indexTotal := len(headers)
	indexPct := 95
	indexMsg := fmt.Sprintf("Indexing %d spans…", len(headers))
	if isPartial {
		indexTotal = expectedSpans
		indexPct = partialLoadPercent(len(headers), expectedSpans)
		if expectedSpans > 0 {
			indexMsg = fmt.Sprintf("Indexing %d of %d spans (partial)…", len(headers), expectedSpans)
		} else {
			indexMsg = fmt.Sprintf("Indexing %d partial spans…", len(headers))
		}
	}
	s.updateLoadProgress(ingest.FetchProgress{
		Phase:        "indexing",
		TraceID:      traceID,
		Backend:      conn.Name(),
		SpansFetched: len(headers),
		TotalSpans:   indexTotal,
		Percent:      indexPct,
		Message:      indexMsg,
	})
	tr, err := profiler.NewTrace(traceID, conn.Name(), headers)
	if err != nil {
		loadDoneMsg = err.Error()
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	s.mu.Lock()
	s.trace = tr
	s.traceFile = ""
	s.traceID = traceID
	s.tracePartial = isPartial
	s.traceExpectedSpans = expectedSpans
	s.traceRev++
	s.cachedProfile = nil
	s.cachedProfileRev = 0
	s.cachedEpisodes = nil
	s.cachedEpisodesRev = 0
	s.cachedGraph = nil
	s.cachedGraphRev = 0
	s.cachedErrors = nil
	s.cachedErrorsRev = 0
	s.mu.Unlock()

	summary := profiler.Triage(tr, s.profilerConfig())
	if isPartial {
		summary.Partial = true
		summary.ExpectedSpans = expectedSpans
		loadDonePhase = "partial"
		loadDonePct = partialLoadPercent(len(headers), expectedSpans)
		if expectedSpans > 0 {
			loadDoneMsg = fmt.Sprintf("Loaded %d of %d spans (partial, checkpointed)", len(headers), expectedSpans)
		} else {
			loadDoneMsg = fmt.Sprintf("Loaded %d partial spans (checkpointed)", len(headers))
		}
	} else {
		loadDonePhase = "done"
		loadDonePct = 100
		loadDoneMsg = fmt.Sprintf("Loaded %d spans", len(headers))
	}
	writeJSON(w, http.StatusOK, summary)
}

func (s *Server) handleLoadProgress(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	s.loadMu.RLock()
	snap := s.loadProg
	s.loadMu.RUnlock()
	if snap.Active && !snap.startedAt.IsZero() {
		snap.ElapsedMs = time.Since(snap.startedAt).Milliseconds()
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) startLoadProgress(traceID, backend string) {
	s.loadMu.Lock()
	s.loadProg = loadProgressState{
		Active:    true,
		startedAt: time.Now(),
		FetchProgress: ingest.FetchProgress{
			Phase:   "fetching",
			TraceID: traceID,
			Backend: backend,
			Percent: -1,
			Message: "Contacting backend…",
		},
	}
	s.loadMu.Unlock()
}

func partialLoadPercent(fetched, total int) int {
	if total <= 0 {
		return -1
	}
	if fetched <= 0 {
		return 1
	}
	pct := (fetched * 100) / total
	if pct < 1 {
		return 1
	}
	if pct >= 100 {
		return 99
	}
	return pct
}

func (s *Server) updateLoadProgress(p ingest.FetchProgress) {
	s.loadMu.Lock()
	if !s.loadProg.Active {
		s.loadMu.Unlock()
		return
	}
	if p.Phase != "" {
		s.loadProg.Phase = p.Phase
	}
	fetching := s.loadProg.Phase == "fetching"
	if p.TraceID != "" {
		s.loadProg.TraceID = p.TraceID
	}
	if p.Backend != "" {
		s.loadProg.Backend = p.Backend
	}
	if p.SpansFetched > 0 {
		if !fetching || p.SpansFetched > s.loadProg.SpansFetched {
			s.loadProg.SpansFetched = p.SpansFetched
		}
	}
	if p.TotalSpans > 0 {
		if !fetching || p.TotalSpans > s.loadProg.TotalSpans {
			s.loadProg.TotalSpans = p.TotalSpans
		}
	}
	if p.PagesFetched > 0 {
		if !fetching || p.PagesFetched > s.loadProg.PagesFetched {
			s.loadProg.PagesFetched = p.PagesFetched
		}
	}
	if p.TotalPages > 0 {
		if !fetching || p.TotalPages > s.loadProg.TotalPages {
			s.loadProg.TotalPages = p.TotalPages
		}
	}
	if p.Percent >= 0 {
		if !fetching || p.Percent > s.loadProg.Percent {
			s.loadProg.Percent = p.Percent
		}
	} else if !fetching && p.Phase == "indexing" {
		s.loadProg.Percent = -1
	}
	if p.PageSize > 0 {
		s.loadProg.PageSize = p.PageSize
	}
	if p.ETASeconds > 0 {
		s.loadProg.ETASeconds = p.ETASeconds
	}
	if p.Message != "" {
		s.loadProg.Message = p.Message
	}
	if p.CacheHit {
		s.loadProg.CacheHit = true
	}
	if !s.loadProg.startedAt.IsZero() {
		s.loadProg.ElapsedMs = time.Since(s.loadProg.startedAt).Milliseconds()
	}
	s.loadMu.Unlock()
}

func (s *Server) finishLoadProgress(phase string, pct int, msg string) {
	s.loadMu.Lock()
	s.loadProg.Active = false
	s.loadProg.Phase = phase
	s.loadProg.Percent = pct
	if msg != "" {
		s.loadProg.Message = msg
	}
	if !s.loadProg.startedAt.IsZero() {
		s.loadProg.ElapsedMs = time.Since(s.loadProg.startedAt).Milliseconds()
	}
	s.loadMu.Unlock()
}

func (s *Server) connectionSnapshot(traces []ingest.TraceMeta) connectionResponse {
	s.mu.RLock()
	conn := s.connector
	baseURL := s.connBaseURL
	hint := s.connHint
	tr := s.trace
	traceID := s.traceID
	s.mu.RUnlock()

	summaries := []SavedBackendSummary{}
	if !s.isSharedMode() {
		s.configMu.Lock()
		saved, _ := LoadSavedConnections(s.configDir)
		s.configMu.Unlock()
		if sList := saved.Summaries(); sList != nil {
			summaries = sList
		}
	}

	resp := connectionResponse{
		Connected:     conn != nil,
		BaseURL:       baseURL,
		AccountHint:   hint,
		SavedBackends: summaries,
		HasTrace:      tr != nil && len(tr.Spans) > 0,
		TraceID:       traceID,
		Traces:        traces,
	}
	if conn != nil {
		resp.Backend = conn.Name()
	}
	if resp.TraceID == "" && tr != nil {
		resp.TraceID = tr.TraceID
	}
	return resp
}

func buildConnectorFromRequest(backend string, req connectRequest, saved *SavedConnections, httpClient *http.Client, checkpointDir string) (ingest.Connector, string, string, string, error) {
	switch backend {
	case "langfuse":
		var sv SavedLangfuseConfig
		if saved != nil && saved.Langfuse != nil {
			sv = *saved.Langfuse
		}
		base, reuse, err := resolveBaseURLAndReuse(req.BaseURL, sv.BaseURL, "https://cloud.langfuse.com")
		if err != nil {
			return nil, "", "", "", err
		}
		if !reuse {
			sv = SavedLangfuseConfig{}
		}
		pub := firstNonEmpty(req.PublicKey, sv.PublicKey)
		sec := firstNonEmpty(req.SecretKey, sv.SecretKey)
		conn, err := ingest.NewLangfuseConnector(ingest.LangfuseConfig{
			BaseURL:       base,
			PublicKey:     pub,
			SecretKey:     sec,
			HTTPClient:    httpClient,
			CheckpointDir: checkpointDir,
		})
		return conn, base, MaskKeyHint(pub), "", err

	case "langsmith":
		var sv SavedLangSmithConfig
		if saved != nil && saved.LangSmith != nil {
			sv = *saved.LangSmith
		}
		base, reuse, err := resolveBaseURLAndReuse(req.BaseURL, sv.BaseURL, "https://api.smith.langchain.com")
		if err != nil {
			return nil, "", "", "", err
		}
		if !reuse {
			sv = SavedLangSmithConfig{}
		}
		key := firstNonEmpty(req.APIKey, sv.APIKey)
		proj := firstNonEmpty(req.Project, sv.Project)
		conn, err := ingest.NewLangSmithConnector(ingest.LangSmithConfig{
			BaseURL:    base,
			APIKey:     key,
			Project:    proj,
			HTTPClient: httpClient,
		})
		return conn, base, MaskKeyHint(key), proj, err

	case "mlflow":
		var sv SavedMLflowConfig
		if saved != nil && saved.MLflow != nil {
			sv = *saved.MLflow
		}
		base, reuse, err := resolveBaseURLAndReuse(req.BaseURL, sv.BaseURL, "")
		if err != nil {
			return nil, "", "", "", err
		}
		if !reuse {
			sv = SavedMLflowConfig{}
		}
		tok := firstNonEmpty(req.Token, sv.Token)
		exp := firstNonEmpty(req.ExperimentID, sv.ExperimentID)
		conn, err := ingest.NewMLflowConnector(ingest.MLflowConfig{
			BaseURL:      base,
			Token:        tok,
			ExperimentID: exp,
			HTTPClient:   httpClient,
		})
		return conn, base, MaskKeyHint(tok), exp, err

	case "tempo":
		var sv SavedTempoConfig
		if saved != nil && saved.Tempo != nil {
			sv = *saved.Tempo
		}
		base, reuse, err := resolveBaseURLAndReuse(req.BaseURL, sv.BaseURL, "")
		if err != nil {
			return nil, "", "", "", err
		}
		if !reuse {
			sv = SavedTempoConfig{}
		}
		tok := firstNonEmpty(req.Token, sv.Token)
		conn, err := ingest.NewTempoConnector(ingest.TempoConfig{
			BaseURL:    base,
			Token:      tok,
			HTTPClient: httpClient,
		})
		return conn, base, MaskKeyHint(tok), "", err

	case "clickhouse":
		var sv SavedClickHouseConfig
		if saved != nil && saved.ClickHouse != nil {
			sv = *saved.ClickHouse
		}
		base, reuse, err := resolveBaseURLAndReuse(req.BaseURL, sv.BaseURL, "")
		if err != nil {
			return nil, "", "", "", err
		}
		if !reuse {
			sv = SavedClickHouseConfig{}
		}
		db := firstNonEmpty(req.Database, sv.Database, "default")
		tbl := firstNonEmpty(req.Table, sv.Table, "otel_traces")
		user := firstNonEmpty(req.User, sv.User)
		pass := firstNonEmpty(req.Password, sv.Password)
		conn, err := ingest.NewClickHouseConnector(ingest.ClickHouseConfig{
			BaseURL:    base,
			Database:   db,
			Table:      tbl,
			User:       user,
			Password:   pass,
			HTTPClient: httpClient,
		})
		hint := user
		if hint == "" {
			hint = MaskKeyHint(pass)
		}
		return conn, base, hint, "", err

	case "langfuse-ch":
		var sv SavedLangfuseCHConfig
		if saved != nil && saved.LangfuseCH != nil {
			sv = *saved.LangfuseCH
		}
		base, reuse, err := resolveBaseURLAndReuse(req.BaseURL, sv.BaseURL, "")
		if err != nil {
			return nil, "", "", "", err
		}
		if !reuse {
			sv = SavedLangfuseCHConfig{}
		}
		db := firstNonEmpty(req.Database, sv.Database, "default")
		projectID := firstNonEmpty(req.ProjectID, sv.ProjectID)
		user := firstNonEmpty(req.User, sv.User)
		pass := firstNonEmpty(req.Password, sv.Password)
		conn, err := ingest.NewLangfuseCHConnector(ingest.LangfuseCHConfig{
			BaseURL:    base,
			Database:   db,
			ProjectID:  projectID,
			User:       user,
			Password:   pass,
			HTTPClient: httpClient,
		})
		hint := user
		if hint == "" {
			hint = MaskKeyHint(pass)
		}
		return conn, base, hint, "", err

	default:
		return nil, "", "", "", fmt.Errorf("unsupported backend %q (expected langfuse|langfuse-ch|langsmith|mlflow|tempo|clickhouse)", backend)
	}
}

func applySavedEntry(saved *SavedConnections, backend string, req connectRequest, baseURL string) {
	saved.ActiveBackend = backend
	switch backend {
	case "langfuse":
		var prev SavedLangfuseConfig
		if saved.Langfuse != nil && canReuseSavedForBase(req.BaseURL, saved.Langfuse.BaseURL, baseURL, "https://cloud.langfuse.com") {
			prev = *saved.Langfuse
		}
		saved.Langfuse = &SavedLangfuseConfig{
			BaseURL:   baseURL,
			PublicKey: firstNonEmpty(req.PublicKey, prev.PublicKey),
			SecretKey: firstNonEmpty(req.SecretKey, prev.SecretKey),
		}
	case "langsmith":
		var prev SavedLangSmithConfig
		if saved.LangSmith != nil && canReuseSavedForBase(req.BaseURL, saved.LangSmith.BaseURL, baseURL, "https://api.smith.langchain.com") {
			prev = *saved.LangSmith
		}
		saved.LangSmith = &SavedLangSmithConfig{
			BaseURL: baseURL,
			APIKey:  firstNonEmpty(req.APIKey, prev.APIKey),
			Project: firstNonEmpty(req.Project, prev.Project),
		}
	case "mlflow":
		var prev SavedMLflowConfig
		if saved.MLflow != nil && canReuseSavedForBase(req.BaseURL, saved.MLflow.BaseURL, baseURL, "") {
			prev = *saved.MLflow
		}
		saved.MLflow = &SavedMLflowConfig{
			BaseURL:      baseURL,
			Token:        firstNonEmpty(req.Token, prev.Token),
			ExperimentID: firstNonEmpty(req.ExperimentID, prev.ExperimentID),
		}
	case "tempo":
		var prev SavedTempoConfig
		if saved.Tempo != nil && canReuseSavedForBase(req.BaseURL, saved.Tempo.BaseURL, baseURL, "") {
			prev = *saved.Tempo
		}
		saved.Tempo = &SavedTempoConfig{
			BaseURL: baseURL,
			Token:   firstNonEmpty(req.Token, prev.Token),
		}
	case "clickhouse":
		var prev SavedClickHouseConfig
		if saved.ClickHouse != nil && canReuseSavedForBase(req.BaseURL, saved.ClickHouse.BaseURL, baseURL, "") {
			prev = *saved.ClickHouse
		}
		saved.ClickHouse = &SavedClickHouseConfig{
			BaseURL:  baseURL,
			Database: firstNonEmpty(req.Database, prev.Database, "default"),
			Table:    firstNonEmpty(req.Table, prev.Table, "otel_traces"),
			User:     firstNonEmpty(req.User, prev.User),
			Password: firstNonEmpty(req.Password, prev.Password),
		}
	case "langfuse-ch":
		var prev SavedLangfuseCHConfig
		if saved.LangfuseCH != nil && canReuseSavedForBase(req.BaseURL, saved.LangfuseCH.BaseURL, baseURL, "") {
			prev = *saved.LangfuseCH
		}
		saved.LangfuseCH = &SavedLangfuseCHConfig{
			BaseURL:   baseURL,
			Database:  firstNonEmpty(req.Database, prev.Database, "default"),
			ProjectID: firstNonEmpty(req.ProjectID, prev.ProjectID),
			User:      firstNonEmpty(req.User, prev.User),
			Password:  firstNonEmpty(req.Password, prev.Password),
		}
	}
}

func resolveBaseURLAndReuse(reqBaseURL, savedBaseURL, defaultBaseURL string) (string, bool, error) {
	reqTrim := strings.TrimSpace(reqBaseURL)
	if reqTrim == "" {
		base, err := ingest.ValidateBaseURL(firstNonEmpty(savedBaseURL, defaultBaseURL))
		if err != nil {
			return "", false, err
		}
		return base, true, nil
	}
	normReq, err := ingest.ValidateBaseURL(reqTrim)
	if err != nil {
		return "", false, err
	}
	savedCandidate := firstNonEmpty(savedBaseURL, defaultBaseURL)
	if savedCandidate == "" {
		return normReq, false, nil
	}
	normSaved, err := ingest.ValidateBaseURL(savedCandidate)
	if err != nil {
		return normReq, false, nil
	}
	return normReq, normReq == normSaved, nil
}

func canReuseSavedForBase(reqBaseURL, savedBaseURL, resolvedBaseURL, defaultBaseURL string) bool {
	if strings.TrimSpace(reqBaseURL) == "" {
		return true
	}
	savedCandidate := firstNonEmpty(savedBaseURL, defaultBaseURL)
	if savedCandidate == "" {
		return false
	}
	normSaved, err := ingest.ValidateBaseURL(savedCandidate)
	if err != nil {
		return false
	}
	return normSaved == resolvedBaseURL
}

func sanitizeUpstreamError(err error) string {
	if err == nil {
		return ""
	}
	msg, _ := redact.Default().Redact(err.Error())
	msg = strings.TrimSpace(msg)
	runes := []rune(msg)
	if len(runes) > maxUpstreamErrChars {
		return string(runes[:maxUpstreamErrChars-3]) + "..."
	}
	return msg
}
