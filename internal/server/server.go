package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Medhansh404/seismo/internal/analytics"
	"github.com/Medhansh404/seismo/internal/diagnostics"
	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/profiler"
)

const (
	defaultAddr           = "127.0.0.1:8787"
	sessionCookieName     = "seismo_session"
	defaultHotspotLimit   = 15
	defaultFlowLimit      = 300
	defaultFlameMaxNodes  = 4000
	defaultSliceMaxBytes  = 4096
	defaultSliceMaxLines  = 80
	defaultDescentLimit   = 5
	defaultLookaheadCount = 5
	maxUploadBytes        = 25 << 20
	maxSQLBodyBytes       = 1 << 20
)

// Config configures the loopback-guarded HTTP UI server and JSON API.
type Config struct {
	Addr             string
	Trace            *profiler.Trace
	TraceFile        string
	Connector        ingest.Connector
	ConnectorBaseURL string
	ConnectorHint    string
	ConfigDir        string
	TraceID          string
	AuthToken        string
	BehindProxy      bool
	AllowedHost      string
	IdleThreshold    time.Duration
	OnReady          func(launchURL string)
}

// Server serves the embedded web UI and read-only profiling API.
type Server struct {
	addr          string
	token         string
	behindProxy   bool
	allowedHost   string
	idleThreshold time.Duration
	configDir     string
	onReady       func(launchURL string)

	configMu           sync.Mutex
	loadOpMu           sync.Mutex
	loadMu             sync.RWMutex
	loadProg           loadProgressState
	mu                 sync.RWMutex
	trace              *profiler.Trace
	traceFile          string
	connector          ingest.Connector
	payloadCache       *ingest.PayloadCache
	fileIndex          *ingest.PayloadFileIndex
	connBaseURL        string
	connHint           string
	traceID            string
	tracePartial       bool
	traceExpectedSpans int
	traceRev           uint64

	cachedProfile     *profiler.ProfileReport
	cachedProfileRev  uint64
	cachedEpisodes    []model.Episode
	cachedEpisodesRev uint64
	cachedGraph       []model.StateEdge
	cachedGraphRev    uint64
	cachedErrors      []profiler.ErrorGroup
	cachedErrorsRev   uint64

	diagRing       *diagnostics.RingBuffer
	analyticsStore *analytics.Store

	handler http.Handler
}

type triageResponse struct {
	Summary model.TraceSummary `json:"summary"`
	Compact string             `json:"compact"`
	Tokens  int                `json:"tokens"`
}

type sqlRequest struct {
	Query string `json:"query"`
	Limit int    `json:"limit"`
}

// New validates security settings, loads any configured trace, and constructs a Server.
func New(cfg Config) (*Server, error) {
	addr := strings.TrimSpace(cfg.Addr)
	if addr == "" {
		addr = defaultAddr
	}

	token := strings.TrimSpace(cfg.AuthToken)
	if !ingest.IsLoopbackAddr(addr) && token == "" && !cfg.BehindProxy {
		return nil, fmt.Errorf("refusing to bind non-loopback address %q without --auth-token or --behind-proxy", addr)
	}
	if token == "" && !cfg.BehindProxy {
		gen, err := generateToken()
		if err != nil {
			return nil, fmt.Errorf("generate session token: %w", err)
		}
		token = gen
	}

	tr := cfg.Trace
	traceFile := strings.TrimSpace(cfg.TraceFile)
	traceID := strings.TrimSpace(cfg.TraceID)
	if tr == nil && traceFile != "" {
		loaded, err := profiler.LoadFile(traceFile)
		if err != nil {
			return nil, fmt.Errorf("load trace file: %w", err)
		}
		tr = loaded
	} else if tr == nil && cfg.Connector != nil && traceID != "" {
		headers, err := cfg.Connector.FetchHeaders(context.Background(), traceID)
		if err != nil {
			return nil, fmt.Errorf("fetch trace headers: %w", err)
		}
		loaded, err := profiler.NewTrace(traceID, cfg.Connector.Name(), headers)
		if err != nil {
			return nil, fmt.Errorf("build trace: %w", err)
		}
		tr = loaded
	}

	sub, err := fs.Sub(webFS, "web")
	if err != nil {
		return nil, fmt.Errorf("load embedded web assets: %w", err)
	}

	configDir := strings.TrimSpace(cfg.ConfigDir)
	s := &Server{
		addr:           addr,
		token:          token,
		behindProxy:    cfg.BehindProxy,
		allowedHost:    strings.TrimSpace(cfg.AllowedHost),
		idleThreshold:  cfg.IdleThreshold,
		configDir:      configDir,
		onReady:        cfg.OnReady,
		trace:          tr,
		traceFile:      traceFile,
		connector:      cfg.Connector,
		payloadCache:   ingest.NewPayloadCache(0, 0),
		fileIndex:      ingest.NewPayloadFileIndex(),
		connBaseURL:    strings.TrimSpace(cfg.ConnectorBaseURL),
		connHint:       strings.TrimSpace(cfg.ConnectorHint),
		traceID:        traceID,
		traceRev:       1,
		diagRing:       diagnostics.NewRingBuffer(diagnostics.DefaultRingCapacity),
		analyticsStore: analytics.NewStore(configDir),
	}
	s.handler = s.buildHandler(http.FileServer(http.FS(sub)))
	return s, nil
}

// Handler returns the root HTTP handler with security middleware applied.
func (s *Server) Handler() http.Handler { return s.handler }

// Token returns the active session token, or empty when running unauthenticated behind a proxy.
func (s *Server) Token() string { return s.token }

// Addr returns the configured listen address.
func (s *Server) Addr() string { return s.addr }

// LaunchURL returns the browser URL including the bootstrap token query parameter when enabled.
func (s *Server) LaunchURL() string {
	if s.token != "" {
		return "http://" + s.addr + "/?token=" + url.QueryEscape(s.token)
	}
	return "http://" + s.addr + "/"
}

// Start listens on the configured address and shuts down cleanly when ctx is canceled.
func (s *Server) Start(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.addr, err)
	}
	if s.onReady != nil {
		s.onReady(s.LaunchURL())
	}
	httpSrv := &http.Server{
		Handler:           s.handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		s.payloadCache.Close()
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
		s.payloadCache.Close()
		return <-errCh
	}
}

func (s *Server) buildHandler(staticHandler http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/health", s.handleHealth)
	mux.HandleFunc("/api/triage", s.handleTriage)
	mux.HandleFunc("/api/profile", s.handleProfile)
	mux.HandleFunc("/api/hotspots", s.handleHotspots)
	mux.HandleFunc("/api/errors", s.handleErrors)
	mux.HandleFunc("/api/episodes", s.handleEpisodes)
	mux.HandleFunc("/api/graph", s.handleGraph)
	mux.HandleFunc("/api/flow", s.handleFlow)
	mux.HandleFunc("/api/flamegraph", s.handleFlamegraph)
	mux.HandleFunc("/api/span", s.handleSpan)
	mux.HandleFunc("/api/slice", s.handleSlice)
	mux.HandleFunc("/api/sql", s.handleSQL)
	mux.HandleFunc("/api/upload", s.handleUpload)
	mux.HandleFunc("/api/connection", s.handleConnection)
	mux.HandleFunc("/api/connect", s.handleConnect)
	mux.HandleFunc("/api/disconnect", s.handleDisconnect)
	mux.HandleFunc("/api/traces", s.handleListTraces)
	mux.HandleFunc("/api/traces/load", s.handleLoadTrace)
	mux.HandleFunc("/api/traces/progress", s.handleLoadProgress)
	mux.HandleFunc("/api/diagnostics/bundle", s.handleDiagnosticsBundle)
	mux.HandleFunc("/api/diagnostics/event", s.handleDiagnosticsEvent)
	mux.HandleFunc("/api/diagnostics/clear", s.handleDiagnosticsClear)
	mux.HandleFunc("/api/analytics/summary", s.handleAnalyticsSummary)
	mux.HandleFunc("/api/analytics/settings", s.handleAnalyticsSettings)
	mux.HandleFunc("/api/analytics/clear", s.handleAnalyticsClear)
	mux.HandleFunc("/api/", s.handleAPINotFound)
	mux.Handle("/", staticHandler)

	return s.securityMiddleware(s.recoveryMiddleware(s.gzipMiddleware(s.diagStatusMiddleware(mux))))
}

func (s *Server) isSharedMode() bool {
	return s.behindProxy || !ingest.IsLoopbackAddr(s.addr)
}

func (s *Server) securityMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		setSecurityHeaders(w)

		if !s.isAllowedHost(r.Host) {
			writeJSONError(w, http.StatusForbidden, "forbidden host")
			return
		}

		isAPI := strings.HasPrefix(r.URL.Path, "/api/")
		if isAPI {
			if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" && !s.isAllowedOrigin(origin, r.Host) {
				writeJSONError(w, http.StatusForbidden, "forbidden origin")
				return
			}
			if fetchSite := strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")); fetchSite != "" && !isAllowedFetchSite(fetchSite) {
				writeJSONError(w, http.StatusForbidden, "forbidden fetch site")
				return
			}
		}

		if r.URL.Path == "/" && r.Method == http.MethodGet && s.token != "" {
			if qtok := r.URL.Query().Get("token"); qtok != "" && tokensEqual(qtok, s.token) {
				w.Header().Set("Cache-Control", "no-store")
				http.SetCookie(w, &http.Cookie{
					Name:     sessionCookieName,
					Value:    s.token,
					Path:     "/",
					HttpOnly: true,
					SameSite: http.SameSiteStrictMode,
				})
				http.Redirect(w, r, "/", http.StatusFound)
				return
			}
		}

		if isAPI && r.URL.Path != "/api/health" && !s.isAuthorized(r) {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}

		next.ServeHTTP(w, r)
	})
}

func setSecurityHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Security-Policy", "default-src 'self'")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Referrer-Policy", "no-referrer")
}

func (s *Server) isAllowedHost(rawHost string) bool {
	host := strings.TrimSpace(rawHost)
	if host == "" {
		return false
	}
	if ingest.IsLoopbackAddr(host) {
		return true
	}
	if s.allowedHost == "" {
		return false
	}
	if strings.EqualFold(host, s.allowedHost) {
		return true
	}
	if !strings.Contains(s.allowedHost, ":") {
		if h, _, err := net.SplitHostPort(host); err == nil && strings.EqualFold(h, s.allowedHost) {
			return true
		}
	}
	return false
}

func (s *Server) isAllowedOrigin(rawOrigin, reqHost string) bool {
	u, err := url.Parse(rawOrigin)
	if err != nil || u.Host == "" {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return false
	}
	if !strings.EqualFold(u.Host, strings.TrimSpace(reqHost)) {
		return false
	}
	return s.isAllowedHost(u.Host)
}

func isAllowedFetchSite(val string) bool {
	return strings.EqualFold(val, "same-origin") || strings.EqualFold(val, "none")
}

func (s *Server) isAuthorized(r *http.Request) bool {
	if s.behindProxy && s.token == "" {
		return true
	}
	if s.token == "" {
		return false
	}
	if c, err := r.Cookie(sessionCookieName); err == nil && tokensEqual(c.Value, s.token) {
		return true
	}
	if auth := strings.TrimSpace(r.Header.Get("Authorization")); len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		if tokensEqual(strings.TrimSpace(auth[7:]), s.token) {
			return true
		}
	}
	if tok := strings.TrimSpace(r.Header.Get("X-Seismo-Token")); tok != "" && tokensEqual(tok, s.token) {
		return true
	}
	return false
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleTriage(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	tr, _, partial, expectedSpans := s.activeTraceState()
	summary := profiler.Triage(tr, s.profilerConfig())
	if partial {
		summary.Partial = true
		summary.ExpectedSpans = expectedSpans
	}
	compact := profiler.FormatTriageCompact(summary)
	writeJSON(w, http.StatusOK, triageResponse{
		Summary: summary,
		Compact: compact,
		Tokens:  profiler.EstimateTokens(compact),
	})
}

func (s *Server) handleProfile(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	report := s.cachedProfileReport()
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) handleHotspots(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	by := strings.TrimSpace(r.URL.Query().Get("by"))
	if by == "" {
		by = "tokens"
	}
	limit, err := parseIntQuery(r, "limit", defaultHotspotLimit)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	hs, err := profiler.Hotspots(s.activeTrace(), by, limit)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if hs == nil {
		hs = []profiler.Hotspot{}
	}
	writeJSON(w, http.StatusOK, hs)
}

func (s *Server) handleErrors(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	errs := s.cachedErrorGroups()
	if errs == nil {
		errs = []profiler.ErrorGroup{}
	}
	writeJSON(w, http.StatusOK, errs)
}

func (s *Server) handleEpisodes(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	eps := s.cachedEpisodeList()
	if eps == nil {
		eps = []model.Episode{}
	}
	writeJSON(w, http.StatusOK, eps)
}

func (s *Server) handleGraph(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	edges := s.cachedStateGraph()
	if edges == nil {
		edges = []model.StateEdge{}
	}
	writeJSON(w, http.StatusOK, edges)
}

func (s *Server) handleFlow(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	episodeID := strings.TrimSpace(r.URL.Query().Get("episode_id"))
	fold, err := parseBoolQuery(r, "fold", true)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	limit, err := parseIntQuery(r, "limit", defaultFlowLimit)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	flow := profiler.BuildContextFlow(s.activeTrace(), episodeID, s.cachedEpisodeList(), fold, limit)
	writeJSON(w, http.StatusOK, flow)
}

func (s *Server) handleFlamegraph(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	maxNodes, err := parseIntQuery(r, "max_nodes", defaultFlameMaxNodes)
	if err != nil || maxNodes < 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid max_nodes parameter")
		return
	}
	tr := s.activeTrace()
	eps := s.cachedEpisodeList()
	episodeID := strings.TrimSpace(r.URL.Query().Get("episode_id"))
	nodes := profiler.BuildFlamegraph(tr, episodeID, eps)
	totalSpans := len(nodes)
	truncated := false
	if maxNodes > 0 && len(nodes) > maxNodes {
		nodes = decimateFlameNodes(nodes, maxNodes)
		truncated = true
	}
	if nodes == nil {
		nodes = []profiler.FlameNode{}
	}
	w.Header().Set("X-Seismo-Total-Spans", strconv.Itoa(totalSpans))
	w.Header().Set("X-Seismo-Truncated", strconv.FormatBool(truncated))
	writeJSON(w, http.StatusOK, nodes)
}

func (s *Server) handleSpan(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	if id == "" {
		writeJSONError(w, http.StatusBadRequest, "id query parameter is required")
		return
	}
	detail, err := profiler.InspectSpan(s.activeTrace(), id, s.cachedEpisodeList())
	if err != nil {
		writeJSONError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleSlice(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	if id == "" {
		writeJSONError(w, http.StatusBadRequest, "id query parameter is required")
		return
	}
	toID := strings.TrimSpace(r.URL.Query().Get("to_id"))
	before, err := parseNonNegIntQuery(r, "before", 0)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	after, err := parseNonNegIntQuery(r, "after", 0)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	maxSpans, err := parseNonNegIntQuery(r, "max_spans", 0)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	maxTotalBytes, err := parseNonNegIntQuery(r, "max_total_bytes", 0)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	depth, err := parseNonNegIntQuery(r, "depth", profiler.DefaultDescentDepth)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	maxBytes, err := parseNonNegIntQuery(r, "max_bytes", defaultSliceMaxBytes)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	maxLines, err := parseNonNegIntQuery(r, "max_lines", defaultSliceMaxLines)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	offset, err := parseNonNegIntQuery(r, "offset", 0)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	noRedact, err := parseBoolQuery(r, "no_redact", false)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	s.mu.RLock()
	tr := s.trace
	traceFile := s.traceFile
	conn := s.connector
	traceID := s.traceID
	s.mu.RUnlock()

	if tr == nil {
		tr = &profiler.Trace{}
	}
	sliceOpts := ingest.SliceOptions{
		MaxBytes:      maxBytes,
		MaxLines:      maxLines,
		OffsetBytes:   offset,
		MaxTotalBytes: maxTotalBytes,
		NoRedact:      noRedact,
	}

	if toID != "" || before > 0 || after > 0 {
		s.handleSliceWindow(w, r, tr, traceFile, conn, traceID, profiler.WindowOptions{
			SpanID:   id,
			ToSpanID: toID,
			Before:   before,
			After:    after,
			MaxSpans: maxSpans,
		}, depth, sliceOpts)
		return
	}

	totalStart := time.Now()
	sp, ok := tr.SpanByID(id)
	if !ok {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("span %q not found", id))
		return
	}

	raw := ingest.RawPayload{SpanID: id}
	var fetchMs int64
	var cacheHits, cacheMisses, spansFetched int
	if traceFile != "" {
		fetchStart := time.Now()
		loaded, loadErr := s.fileIndex.LoadPayloads(traceFile, []string{id})
		fetchMs = time.Since(fetchStart).Milliseconds()
		if loadErr != nil {
			writeJSONError(w, http.StatusBadGateway, loadErr.Error())
			return
		}
		if p, found := loaded[id]; found {
			raw = p
			spansFetched = 1
		}
	} else if canFetchFromConnector(conn, sp) {
		ref := buildPayloadRef(sp, traceID, tr.TraceID)
		fetchStart := time.Now()
		payloads, fetchErrs, hits, misses := ingest.FetchPayloadWindow(r.Context(), conn, s.payloadCache, []model.PayloadRef{ref}, 1)
		fetchMs = time.Since(fetchStart).Milliseconds()
		cacheHits = hits
		cacheMisses = misses
		if fetchErr := fetchErrs[id]; fetchErr != nil {
			writeJSONError(w, http.StatusBadGateway, fetchErr.Error())
			return
		}
		if p, found := payloads[id]; found {
			raw = p
			spansFetched = 1
		}
	}

	sliced := ingest.SlicePayload(raw, sliceOpts)
	sliced.SpanName = sp.Name
	sliced.SpanKind = string(sp.Kind)
	sliced.Status = string(sp.Status)
	sliced.ErrorSignature = sp.ErrorSignature
	sliced.DurationMs = float64(sp.Duration().Microseconds()) / 1000.0
	sliced.Tokens = sp.Tokens.Total()

	if !sliced.HasContent() && depth > 0 {
		desc, extraRedacted, dHits, dMisses, dFetched, dFetchMs := s.fetchDescendants(
			r.Context(), tr, traceFile, conn, traceID, sp.SpanID, depth, nil, sliceOpts,
		)
		sliced.Descendants = desc
		sliced.RedactedCount += extraRedacted
		cacheHits += dHits
		cacheMisses += dMisses
		spansFetched += dFetched
		fetchMs += dFetchMs
	}

	if sliced.Timing == nil {
		sliced.Timing = &ingest.SliceTiming{}
	}
	sliced.Timing.FetchMs = fetchMs
	sliced.Timing.CacheHits = cacheHits
	sliced.Timing.CacheMisses = cacheMisses
	sliced.Timing.SpansFetched = spansFetched
	sliced.Timing.TotalMs = time.Since(totalStart).Milliseconds()
	writeJSON(w, http.StatusOK, sliced)
}

func (s *Server) handleSliceWindow(
	w http.ResponseWriter,
	r *http.Request,
	tr *profiler.Trace,
	traceFile string,
	conn ingest.Connector,
	traceID string,
	winOpts profiler.WindowOptions,
	depth int,
	sliceOpts ingest.SliceOptions,
) {
	totalStart := time.Now()
	winStart := time.Now()
	winSpec, err := profiler.SelectSpanWindow(tr, winOpts)
	winSelectUs := time.Since(winStart).Microseconds()
	if err != nil {
		writeJSONError(w, http.StatusNotFound, err.Error())
		return
	}

	var payloads map[string]ingest.RawPayload
	var fetchErrs map[string]error
	var fetchMs int64
	var cacheHits, cacheMisses int

	if traceFile != "" {
		ids := make([]string, 0, len(winSpec.Spans))
		for _, sp := range winSpec.Spans {
			ids = append(ids, sp.SpanID)
		}
		fetchStart := time.Now()
		loaded, loadErr := s.fileIndex.LoadPayloads(traceFile, ids)
		fetchMs = time.Since(fetchStart).Milliseconds()
		if loadErr != nil {
			writeJSONError(w, http.StatusBadGateway, loadErr.Error())
			return
		}
		payloads = loaded
	} else if conn != nil {
		refs := make([]model.PayloadRef, 0, len(winSpec.Spans))
		for _, sp := range winSpec.Spans {
			if canFetchFromConnector(conn, sp) {
				refs = append(refs, buildPayloadRef(sp, traceID, tr.TraceID))
			}
		}
		fetchStart := time.Now()
		payloads, fetchErrs, cacheHits, cacheMisses = ingest.FetchPayloadWindow(r.Context(), conn, s.payloadCache, refs, 0)
		fetchMs = time.Since(fetchStart).Milliseconds()
	}

	win := ingest.SliceWindow(winSpec.Spans, payloads, fetchErrs, sliceOpts)
	win.AnchorSpanID = winSpec.AnchorSpanID
	win.ToSpanID = winSpec.ToSpanID
	win.TotalMatched = winSpec.TotalMatched
	win.Truncated = win.Truncated || winSpec.Truncated
	win.NextSpanID = winSpec.NextSpanID
	win.PrevSpanID = winSpec.PrevSpanID

	if depth > 0 {
		inWindow := make(map[string]struct{}, len(winSpec.Spans))
		for _, sp := range winSpec.Spans {
			inWindow[sp.SpanID] = struct{}{}
		}
		for i := range win.Spans {
			if win.Spans[i].HasContent() || win.Spans[i].FetchError != "" {
				continue
			}
			desc, extraRedacted, dHits, dMisses, dFetched, dFetchMs := s.fetchDescendants(
				r.Context(), tr, traceFile, conn, traceID, win.Spans[i].SpanID, depth, inWindow, sliceOpts,
			)
			win.Spans[i].Descendants = desc
			win.RedactedCount += extraRedacted
			cacheHits += dHits
			cacheMisses += dMisses
			win.Timing.SpansFetched += dFetched
			fetchMs += dFetchMs
		}
	}

	if conn != nil {
		lookahead := profiler.SelectLookaheadSpans(tr, winSpec, defaultLookaheadCount)
		if len(lookahead) > 0 {
			refs := make([]model.PayloadRef, 0, len(lookahead))
			for _, sp := range lookahead {
				if canFetchFromConnector(conn, sp) {
					refs = append(refs, buildPayloadRef(sp, traceID, tr.TraceID))
				}
			}
			ingest.PrefetchAsync(conn, s.payloadCache, refs)
		}
	}

	win.Timing.WindowSelectUs = winSelectUs
	win.Timing.FetchMs = fetchMs
	win.Timing.CacheHits = cacheHits
	win.Timing.CacheMisses = cacheMisses
	win.Timing.TotalMs = time.Since(totalStart).Milliseconds()
	writeJSON(w, http.StatusOK, win)
}

func (s *Server) fetchDescendants(
	ctx context.Context,
	tr *profiler.Trace,
	traceFile string,
	conn ingest.Connector,
	traceID string,
	spanID string,
	depth int,
	exclude map[string]struct{},
	sliceOpts ingest.SliceOptions,
) ([]ingest.PayloadSlice, int, int, int, int, int64) {
	cands := profiler.SelectDescendants(tr, spanID, depth, defaultDescentLimit, exclude)
	if len(cands) == 0 {
		return nil, 0, 0, 0, 0, 0
	}

	var payloads map[string]ingest.RawPayload
	var fetchMs int64
	var cacheHits, cacheMisses int

	if traceFile != "" {
		ids := make([]string, 0, len(cands))
		for _, c := range cands {
			ids = append(ids, c.Span.SpanID)
		}
		fetchStart := time.Now()
		loaded, err := s.fileIndex.LoadPayloads(traceFile, ids)
		fetchMs = time.Since(fetchStart).Milliseconds()
		if err != nil {
			return nil, 0, 0, 0, 0, fetchMs
		}
		payloads = loaded
	} else if conn != nil {
		refs := make([]model.PayloadRef, 0, len(cands))
		for _, c := range cands {
			if canFetchFromConnector(conn, c.Span) {
				refs = append(refs, buildPayloadRef(c.Span, traceID, tr.TraceID))
			}
		}
		fetchStart := time.Now()
		payloads, _, cacheHits, cacheMisses = ingest.FetchPayloadWindow(ctx, conn, s.payloadCache, refs, 0)
		fetchMs = time.Since(fetchStart).Milliseconds()
	}

	var out []ingest.PayloadSlice
	var redactedCount int
	for _, c := range cands {
		raw, ok := payloads[c.Span.SpanID]
		if !ok {
			continue
		}
		child := ingest.SlicePayload(raw, sliceOpts)
		if !child.HasContent() {
			continue
		}
		child.SpanName = c.Span.Name
		child.SpanKind = string(c.Span.Kind)
		child.Status = string(c.Span.Status)
		child.ErrorSignature = c.Span.ErrorSignature
		child.DurationMs = float64(c.Span.Duration().Microseconds()) / 1000.0
		child.Tokens = c.Span.Tokens.Total()
		child.Depth = c.Depth
		redactedCount += child.RedactedCount
		out = append(out, child)
	}
	return out, redactedCount, cacheHits, cacheMisses, len(payloads), fetchMs
}

func canFetchFromConnector(conn ingest.Connector, sp model.SpanHeader) bool {
	return conn != nil && (sp.Payload.Backend == "" || strings.EqualFold(sp.Payload.Backend, conn.Name()))
}

func buildPayloadRef(sp model.SpanHeader, serverTraceID, traceID string) model.PayloadRef {
	ref := sp.Payload
	if ref.SpanID == "" {
		ref.SpanID = sp.SpanID
	}
	if ref.TraceID == "" {
		ref.TraceID = firstNonEmpty(sp.TraceID, serverTraceID, traceID)
	}
	return ref
}

func (s *Server) handleSQL(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxSQLBodyBytes+1))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	if len(body) > maxSQLBodyBytes {
		writeJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	var req sqlRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if strings.TrimSpace(req.Query) == "" {
		writeJSONError(w, http.StatusBadRequest, "query is required")
		return
	}
	res, err := profiler.QuerySpans(s.activeTrace(), req.Query, req.Limit)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleUpload(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxUploadBytes+1))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "failed to read upload body")
		return
	}
	if len(data) > maxUploadBytes {
		writeJSONError(w, http.StatusRequestEntityTooLarge, "upload exceeds 25MB limit")
		return
	}
	tr, err := profiler.LoadJSONL(bytes.NewReader(data), "upload")
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	s.mu.Lock()
	s.trace = tr
	s.traceFile = ""
	s.traceID = tr.TraceID
	s.tracePartial = false
	s.traceExpectedSpans = 0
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
	writeJSON(w, http.StatusOK, summary)
}

func (s *Server) handleAPINotFound(w http.ResponseWriter, _ *http.Request) {
	writeJSONError(w, http.StatusNotFound, "endpoint not found")
}

func (s *Server) activeTrace() *profiler.Trace {
	s.mu.RLock()
	tr := s.trace
	s.mu.RUnlock()
	if tr == nil {
		return &profiler.Trace{}
	}
	return tr
}

func (s *Server) activeTraceState() (*profiler.Trace, uint64, bool, int) {
	s.mu.RLock()
	tr := s.trace
	rev := s.traceRev
	partial := s.tracePartial
	expectedSpans := s.traceExpectedSpans
	s.mu.RUnlock()
	if tr == nil {
		return &profiler.Trace{}, rev, partial, expectedSpans
	}
	return tr, rev, partial, expectedSpans
}

func (s *Server) activeTraceWithRev() (*profiler.Trace, uint64) {
	tr, rev, _, _ := s.activeTraceState()
	return tr, rev
}

func (s *Server) cachedProfileReport() profiler.ProfileReport {
	s.mu.RLock()
	if s.cachedProfile != nil && s.cachedProfileRev == s.traceRev {
		rep := *s.cachedProfile
		s.mu.RUnlock()
		return rep
	}
	s.mu.RUnlock()

	tr, rev, partial, expectedSpans := s.activeTraceState()
	rep := profiler.Profile(tr, s.profilerConfig())
	if partial {
		rep.Summary.Partial = true
		rep.Summary.ExpectedSpans = expectedSpans
	}

	s.mu.Lock()
	if s.traceRev == rev {
		cp := rep
		s.cachedProfile = &cp
		s.cachedProfileRev = rev
	}
	s.mu.Unlock()
	return rep
}

func (s *Server) cachedEpisodeList() []model.Episode {
	s.mu.RLock()
	if s.cachedEpisodesRev == s.traceRev {
		eps := s.cachedEpisodes
		s.mu.RUnlock()
		return eps
	}
	s.mu.RUnlock()

	tr, rev := s.activeTraceWithRev()
	pcfg := s.profilerConfig()
	gaps, _, _ := profiler.DetectIdleGaps(tr.Spans, pcfg.IdleGapThreshold)
	eps := profiler.SegmentEpisodes(tr.Spans, gaps, pcfg)

	s.mu.Lock()
	if s.traceRev == rev {
		s.cachedEpisodes = eps
		s.cachedEpisodesRev = rev
	}
	s.mu.Unlock()
	return eps
}

func (s *Server) cachedStateGraph() []model.StateEdge {
	s.mu.RLock()
	if s.cachedGraphRev == s.traceRev {
		edges := s.cachedGraph
		s.mu.RUnlock()
		return edges
	}
	s.mu.RUnlock()

	tr, rev := s.activeTraceWithRev()
	edges := profiler.BuildStateGraph(tr.Spans)

	s.mu.Lock()
	if s.traceRev == rev {
		s.cachedGraph = edges
		s.cachedGraphRev = rev
	}
	s.mu.Unlock()
	return edges
}

func (s *Server) cachedErrorGroups() []profiler.ErrorGroup {
	s.mu.RLock()
	if s.cachedErrorsRev == s.traceRev {
		errs := s.cachedErrors
		s.mu.RUnlock()
		return errs
	}
	s.mu.RUnlock()

	tr, rev := s.activeTraceWithRev()
	errs := profiler.Errors(tr)

	s.mu.Lock()
	if s.traceRev == rev {
		s.cachedErrors = errs
		s.cachedErrorsRev = rev
	}
	s.mu.Unlock()
	return errs
}

var gzipWriterPool = sync.Pool{
	New: func() any {
		w, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		return w
	},
}

type gzipResponseWriter struct {
	http.ResponseWriter
	gz          *gzip.Writer
	wroteHeader bool
	skip        bool
}

func (g *gzipResponseWriter) WriteHeader(code int) {
	if g.wroteHeader {
		return
	}
	g.wroteHeader = true
	if code == http.StatusNoContent || code == http.StatusNotModified || code < 200 {
		g.skip = true
		g.ResponseWriter.WriteHeader(code)
		return
	}
	h := g.ResponseWriter.Header()
	h.Del("Content-Length")
	h.Set("Content-Encoding", "gzip")
	g.ResponseWriter.WriteHeader(code)
	gz := gzipWriterPool.Get().(*gzip.Writer)
	gz.Reset(g.ResponseWriter)
	g.gz = gz
}

func (g *gzipResponseWriter) Write(p []byte) (int, error) {
	if !g.wroteHeader {
		g.WriteHeader(http.StatusOK)
	}
	if g.skip {
		return g.ResponseWriter.Write(p)
	}
	return g.gz.Write(p)
}

func (g *gzipResponseWriter) close() {
	if g.gz != nil {
		_ = g.gz.Close()
		g.gz.Reset(io.Discard)
		gzipWriterPool.Put(g.gz)
		g.gz = nil
	}
}

func (s *Server) gzipMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead || !acceptsGzip(r.Header.Get("Accept-Encoding")) {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Add("Vary", "Accept-Encoding")
		grw := &gzipResponseWriter{ResponseWriter: w}
		defer grw.close()
		next.ServeHTTP(grw, r)
	})
}

func acceptsGzip(header string) bool {
	return strings.Contains(strings.ToLower(header), "gzip")
}

// decimateFlameNodes deterministically reduces flamegraph nodes while preserving roots, errors, and top spans.
func decimateFlameNodes(nodes []profiler.FlameNode, maxNodes int) []profiler.FlameNode {
	if maxNodes <= 0 || len(nodes) <= maxNodes {
		return nodes
	}

	byID := make(map[string]int, len(nodes))
	for i := range nodes {
		byID[nodes[i].SpanID] = i
	}

	selected := make([]bool, len(nodes))
	count := 0

	selectIdx := func(idx int) bool {
		if selected[idx] {
			return true
		}
		if count >= maxNodes {
			return false
		}
		selected[idx] = true
		count++
		return true
	}

	selectWithAncestors := func(idx int) {
		if selected[idx] || count >= maxNodes {
			return
		}
		chain := make([]int, 0, 8)
		seen := make(map[int]bool, 8)
		cur := idx
		for !selected[cur] && !seen[cur] {
			seen[cur] = true
			chain = append(chain, cur)
			pID := nodes[cur].ParentSpanID
			if pID == "" {
				break
			}
			pIdx, ok := byID[pID]
			if !ok {
				break
			}
			cur = pIdx
		}
		if count+len(chain) <= maxNodes {
			for i := len(chain) - 1; i >= 0; i-- {
				selectIdx(chain[i])
			}
			return
		}
		selectIdx(idx)
	}

	var depth0, depth1, errIdxs, rest []int
	for i := range nodes {
		switch {
		case nodes[i].Depth == 0:
			depth0 = append(depth0, i)
		case nodes[i].Depth == 1:
			depth1 = append(depth1, i)
		case nodes[i].Status == model.SpanStatusError:
			errIdxs = append(errIdxs, i)
		default:
			rest = append(rest, i)
		}
	}

	sortByImpact := func(idxs []int) {
		sort.Slice(idxs, func(i, j int) bool {
			a, b := nodes[idxs[i]], nodes[idxs[j]]
			if a.TotalTokens != b.TotalTokens {
				return a.TotalTokens > b.TotalTokens
			}
			if a.DurationMs != b.DurationMs {
				return a.DurationMs > b.DurationMs
			}
			return a.SpanID < b.SpanID
		})
	}

	sortByImpact(depth0)
	sortByImpact(depth1)
	sortByImpact(rest)

	for _, idx := range depth0 {
		if !selectIdx(idx) {
			break
		}
	}
	for _, idx := range depth1 {
		if !selectIdx(idx) {
			break
		}
	}
	for _, idx := range errIdxs {
		if count >= maxNodes {
			break
		}
		selectWithAncestors(idx)
	}
	for _, idx := range rest {
		if count >= maxNodes {
			break
		}
		selectWithAncestors(idx)
	}

	out := make([]profiler.FlameNode, 0, count)
	for i := range nodes {
		if selected[i] {
			out = append(out, nodes[i])
		}
	}
	return out
}

func (s *Server) profilerConfig() profiler.Config {
	cfg := profiler.DefaultConfig()
	if s.idleThreshold > 0 {
		cfg.IdleGapThreshold = s.idleThreshold
	}
	return cfg
}

func generateToken() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func tokensEqual(a, b string) bool {
	if len(a) != len(b) || len(a) == 0 {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func requireMethod(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method != method {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return false
	}
	return true
}

func requireJSONContentType(w http.ResponseWriter, r *http.Request) bool {
	ct := strings.TrimSpace(r.Header.Get("Content-Type"))
	if ct == "" {
		writeJSONError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return false
	}
	mediaType, _, err := mime.ParseMediaType(ct)
	if err != nil || !strings.EqualFold(mediaType, "application/json") {
		writeJSONError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return false
	}
	return true
}

func parseIntQuery(r *http.Request, key string, fallback int) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid integer for %q", key)
	}
	return v, nil
}

func parseNonNegIntQuery(r *http.Request, key string, fallback int) (int, error) {
	v, err := parseIntQuery(r, key, fallback)
	if err != nil {
		return 0, err
	}
	if v < 0 {
		return 0, fmt.Errorf("%q must be non-negative", key)
	}
	return v, nil
}

func parseBoolQuery(r *http.Request, key string, fallback bool) (bool, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid boolean for %q", key)
	}
	return v, nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
