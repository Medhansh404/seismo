package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"runtime/debug"
	"strings"

	"github.com/Medhansh404/seismo/internal/analytics"
	"github.com/Medhansh404/seismo/internal/diagnostics"
)

const maxDiagEventBodyBytes = 32 << 10

var allowedClientDiagKinds = map[string]struct{}{
	"js_error":            {},
	"unhandled_rejection": {},
	"api_error":           {},
	"partial_load":        {},
	"canvas_error":        {},
	"manual":              {},
}

type diagEventRequest struct {
	Kind       string                   `json:"kind"`
	RouteOrCmd string                   `json:"route_or_cmd"`
	Message    string                   `json:"message"`
	Stack      string                   `json:"stack"`
	Context    diagnostics.EventContext `json:"context"`
}

type responseTracker struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (rt *responseTracker) WriteHeader(code int) {
	if rt.wroteHeader {
		return
	}
	rt.wroteHeader = true
	rt.status = code
	rt.ResponseWriter.WriteHeader(code)
}

func (rt *responseTracker) Write(p []byte) (int, error) {
	if !rt.wroteHeader {
		rt.WriteHeader(http.StatusOK)
	}
	return rt.ResponseWriter.Write(p)
}

func (rt *responseTracker) Unwrap() http.ResponseWriter {
	return rt.ResponseWriter
}

func (s *Server) recoveryMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tracker := &responseTracker{ResponseWriter: w}
		defer func() {
			rec := recover()
			if rec == nil {
				return
			}
			if rec == http.ErrAbortHandler {
				panic(rec)
			}
			stack := debug.Stack()
			route := normalizeDiagRoute(r.URL.Path)
			if s.diagRing != nil {
				s.diagRing.Add(diagnostics.Event{
					Surface:    "ui-server",
					Kind:       "panic",
					RouteOrCmd: route,
					Message:    fmt.Sprint(rec),
					Stack:      string(stack),
					Context:    s.currentDiagContext(http.StatusInternalServerError),
				})
			}
			if !s.isSharedMode() {
				_, _, _ = diagnostics.SaveCrash(s.configDir, "ui-server", route, rec, stack)
			}
			if !tracker.wroteHeader {
				w.Header().Del("Content-Encoding")
				w.Header().Set("Cache-Control", "no-store")
				writeJSON(w, http.StatusInternalServerError, map[string]any{
					"error":            "internal server error",
					"report_available": true,
				})
			}
		}()
		next.ServeHTTP(tracker, r)
	})
}

func (s *Server) diagStatusMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/") {
			next.ServeHTTP(w, r)
			return
		}
		route := normalizeDiagRoute(r.URL.Path)
		isLoadTrace := r.Method == http.MethodPost && route == "/api/traces/load"
		var prevRev uint64
		if isLoadTrace {
			_, prevRev = s.activeTraceWithRev()
		}

		tracker := &responseTracker{ResponseWriter: w}
		next.ServeHTTP(tracker, r)

		status := tracker.status
		if status == 0 && tracker.wroteHeader {
			status = http.StatusOK
		}
		if status >= 500 && !strings.HasPrefix(route, "/api/diagnostics/") && s.diagRing != nil {
			s.diagRing.Add(diagnostics.Event{
				Surface:    "ui-server",
				Kind:       "api_error",
				RouteOrCmd: route,
				Message:    fmt.Sprintf("HTTP %d on %s", status, route),
				Context:    s.currentDiagContext(status),
			})
			return
		}
		if isLoadTrace && status >= 200 && status < 300 && s.diagRing != nil {
			tr, rev, partial, _ := s.activeTraceState()
			if partial && rev != prevRev {
				s.diagRing.Add(diagnostics.Event{
					Surface:    "ui-server",
					Kind:       "partial_load",
					RouteOrCmd: route,
					Message:    fmt.Sprintf("partial trace loaded (%s spans)", diagnostics.SpanCountBucket(len(tr.Spans))),
					Context:    s.currentDiagContext(status),
				})
			}
		}
	})
}

func (s *Server) currentDiagContext(httpStatus int) diagnostics.EventContext {
	s.mu.RLock()
	conn := s.connector
	tr := s.trace
	traceFile := s.traceFile
	partial := s.tracePartial
	s.mu.RUnlock()

	backendKind := ""
	switch {
	case conn != nil:
		backendKind = analytics.NormalizeSourceKind(conn.Name(), false)
	case traceFile != "":
		backendKind = "file"
	case tr != nil && strings.EqualFold(tr.Source, "upload"):
		backendKind = "upload"
	case tr != nil && tr.Source != "":
		backendKind = analytics.NormalizeSourceKind(tr.Source, false)
	}

	spanCount := 0
	if tr != nil {
		spanCount = len(tr.Spans)
	}
	return diagnostics.EventContext{
		BackendKind:     backendKind,
		SpanCountBucket: diagnostics.SpanCountBucket(spanCount),
		Partial:         partial,
		HTTPStatus:      httpStatus,
	}
}

func (s *Server) handleDiagnosticsBundle(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	var events []diagnostics.Event
	if s.diagRing != nil {
		events = s.diagRing.List()
	}
	var latestCrash *diagnostics.CrashReport
	crashCount := 0
	if !s.isSharedMode() {
		if crash, count, err := diagnostics.LatestCrash(s.configDir); err == nil {
			latestCrash = crash
			crashCount = count
		}
	}
	bundle := diagnostics.BuildBundle(diagnostics.CurrentEnv(), events, latestCrash, crashCount, "")
	writeJSON(w, http.StatusOK, bundle)
}

func (s *Server) handleDiagnosticsEvent(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxDiagEventBodyBytes+1))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	if len(body) > maxDiagEventBodyBytes {
		writeJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	var req diagEventRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	ctx := req.Context
	if ctx.HTTPStatus < 0 || ctx.HTTPStatus > 599 {
		ctx.HTTPStatus = 0
	}

	eventCount := 0
	if s.diagRing != nil {
		s.diagRing.Add(diagnostics.Event{
			Surface:    "ui-client",
			Kind:       normalizeClientDiagKind(req.Kind),
			RouteOrCmd: normalizeDiagRoute(req.RouteOrCmd),
			Message:    req.Message,
			Stack:      req.Stack,
			Context:    ctx,
		})
		eventCount = len(s.diagRing.List())
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":          true,
		"event_count": eventCount,
	})
}

func (s *Server) handleDiagnosticsClear(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if s.diagRing != nil {
		s.diagRing.Clear()
	}
	if !s.isSharedMode() {
		_, _ = diagnostics.ClearCrashes(s.configDir)
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func normalizeClientDiagKind(raw string) string {
	k := strings.ToLower(strings.TrimSpace(raw))
	if _, ok := allowedClientDiagKinds[k]; ok {
		return k
	}
	return "manual"
}

func normalizeDiagRoute(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.Contains(s, "://") {
		if u, err := url.Parse(s); err == nil {
			s = u.Path
		}
	}
	if idx := strings.IndexAny(s, "?#"); idx >= 0 {
		s = s[:idx]
	}
	return diagnostics.ScrubText(strings.TrimSpace(s), 128)
}
