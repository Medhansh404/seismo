package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/Medhansh404/seismo/internal/analytics"
)

func seedLocalAnalytics(t *testing.T, cfgDir string) {
	t.Helper()
	store := analytics.NewStore(cfgDir)
	if err := store.RecordCLI(analytics.CallInput{
		Tool:       "triage",
		TargetKey:  "file:/tmp/sample.jsonl",
		DurationMs: 12,
		OK:         true,
		SourceKind: "file",
	}); err != nil {
		t.Fatalf("seed CLI analytics: %v", err)
	}
	rec := analytics.NewMCPRecorder(store)
	if err := rec.Record(analytics.CallInput{
		Tool:       "triage",
		TargetKey:  "langfuse:tr-1",
		DurationMs: 20,
		OK:         true,
		SourceKind: "langfuse",
	}); err != nil {
		t.Fatalf("seed MCP analytics 1: %v", err)
	}
	if err := rec.Record(analytics.CallInput{
		Tool:       "hotspots",
		TargetKey:  "langfuse:tr-1",
		DurationMs: 15,
		OK:         true,
		SourceKind: "langfuse",
	}); err != nil {
		t.Fatalf("seed MCP analytics 2: %v", err)
	}
}

func TestAnalyticsEndpoints_SecurityAndMethods(t *testing.T) {
	t.Setenv("DO_NOT_TRACK", "")
	t.Setenv("SEISMO_NO_ANALYTICS", "")

	tok := testToken()
	srv := newFixtureServer(t, Config{
		AuthToken: tok,
		ConfigDir: t.TempDir(),
	})

	endpoints := []struct {
		method    string
		wrongMeth string
		path      string
		body      []byte
	}{
		{http.MethodGet, http.MethodPost, "/api/analytics/summary", nil},
		{http.MethodPost, http.MethodGet, "/api/analytics/settings", []byte(`{"enabled":true}`)},
		{http.MethodPost, http.MethodGet, "/api/analytics/clear", nil},
	}

	for _, ep := range endpoints {
		rec := doReq(srv, ep.method, ep.path, "", "", "", ep.body)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s without token = %d, want 401", ep.method, ep.path, rec.Code)
		}
		if got := rec.Header().Get("Content-Security-Policy"); got != "default-src 'self'" {
			t.Fatalf("%s %s CSP = %q, want default-src 'self'", ep.method, ep.path, got)
		}

		rec = doReq(srv, ep.method, ep.path, "evil.example.com:8787", "", tok, ep.body)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s %s evil host = %d, want 403", ep.method, ep.path, rec.Code)
		}

		rec = doReq(srv, ep.method, ep.path, "", "https://evil.example.com", tok, ep.body)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s %s evil origin = %d, want 403", ep.method, ep.path, rec.Code)
		}

		req := httptest.NewRequest(ep.method, ep.path, strings.NewReader(string(ep.body)))
		req.Host = "127.0.0.1:8787"
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Sec-Fetch-Site", "cross-site")
		if len(ep.body) > 0 {
			req.Header.Set("Content-Type", "application/json")
		}
		fsRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(fsRec, req)
		if fsRec.Code != http.StatusForbidden {
			t.Fatalf("%s %s cross-site fetch = %d, want 403", ep.method, ep.path, fsRec.Code)
		}

		rec = doReq(srv, ep.wrongMeth, ep.path, "", "", tok, nil)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s %s wrong method = %d, want 405", ep.wrongMeth, ep.path, rec.Code)
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("%s %s Cache-Control = %q, want no-store", ep.wrongMeth, ep.path, got)
		}

		rec = doReq(srv, ep.method, ep.path, "", "", tok, ep.body)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s %s authorized = %d, want 200 (body=%s)", ep.method, ep.path, rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("%s %s Cache-Control = %q, want no-store", ep.method, ep.path, got)
		}
		if got := rec.Header().Get("Content-Security-Policy"); got != "default-src 'self'" {
			t.Fatalf("%s %s CSP = %q, want default-src 'self'", ep.method, ep.path, got)
		}
	}
}

func TestAnalyticsLocalMode_SummaryToggleClearAndValidation(t *testing.T) {
	t.Setenv("DO_NOT_TRACK", "")
	t.Setenv("SEISMO_NO_ANALYTICS", "")

	cfgDir := t.TempDir()
	seedLocalAnalytics(t, cfgDir)

	tok := testToken()
	srv := newFixtureServer(t, Config{
		AuthToken: tok,
		ConfigDir: cfgDir,
	})

	// Initial summary reflects seeded CLI + MCP sessions without leaking local storage path.
	rec := doReq(srv, http.MethodGet, "/api/analytics/summary", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("summary status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), cfgDir) {
		t.Fatalf("analytics summary leaked local configDir %q: %s", cfgDir, rec.Body.String())
	}
	var sumResp struct {
		SharedMode bool               `json:"shared_mode"`
		Status     analytics.Status   `json:"status"`
		Summary    *analytics.Summary `json:"summary"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &sumResp); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if sumResp.SharedMode || !sumResp.Status.Enabled || sumResp.Status.StorageDir != "" {
		t.Fatalf("unexpected local status: shared=%v status=%+v", sumResp.SharedMode, sumResp.Status)
	}
	if sumResp.Summary == nil || sumResp.Summary.TotalSessions != 2 || sumResp.Summary.TotalCalls != 3 {
		t.Fatalf("unexpected summary counts: %+v", sumResp.Summary)
	}
	if len(sumResp.Summary.ByTool) != len(analytics.KnownTools) {
		t.Fatalf("by_tool len = %d, want %d", len(sumResp.Summary.ByTool), len(analytics.KnownTools))
	}

	// Settings validation: Content-Type, invalid JSON, missing enabled, oversized body.
	reqNoCT := httptest.NewRequest(http.MethodPost, "/api/analytics/settings", strings.NewReader(`{"enabled":false}`))
	reqNoCT.Host = "127.0.0.1:8787"
	reqNoCT.Header.Set("Authorization", "Bearer "+tok)
	recNoCT := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recNoCT, reqNoCT)
	if recNoCT.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("missing Content-Type = %d, want 415", recNoCT.Code)
	}
	if rec := doReq(srv, http.MethodPost, "/api/analytics/settings", "", "", tok, []byte(`{bad`)); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid JSON = %d, want 400", rec.Code)
	}
	if rec := doReq(srv, http.MethodPost, "/api/analytics/settings", "", "", tok, []byte(`{}`)); rec.Code != http.StatusBadRequest {
		t.Fatalf("missing enabled = %d, want 400", rec.Code)
	}
	bigBody := `{"enabled":false,"pad":"` + strings.Repeat("a", maxAnalyticsSettingsBodyBytes+32) + `"}`
	if rec := doReq(srv, http.MethodPost, "/api/analytics/settings", "", "", tok, []byte(bigBody)); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized settings = %d, want 413", rec.Code)
	}

	// Toggle off.
	recOff := doReq(srv, http.MethodPost, "/api/analytics/settings", "", "", tok, []byte(`{"enabled":false}`))
	if recOff.Code != http.StatusOK {
		t.Fatalf("toggle off status = %d, want 200 (body=%s)", recOff.Code, recOff.Body.String())
	}
	var setResp struct {
		SharedMode bool             `json:"shared_mode"`
		Status     analytics.Status `json:"status"`
	}
	if err := json.Unmarshal(recOff.Body.Bytes(), &setResp); err != nil {
		t.Fatalf("decode toggle off: %v", err)
	}
	if setResp.SharedMode || setResp.Status.Enabled || setResp.Status.ConfiguredOn || setResp.Status.StorageDir != "" {
		t.Fatalf("unexpected toggle off response: %+v", setResp)
	}

	// Toggle back on.
	recOn := doReq(srv, http.MethodPost, "/api/analytics/settings", "", "", tok, []byte(`{"enabled":true}`))
	if recOn.Code != http.StatusOK {
		t.Fatalf("toggle on status = %d, want 200", recOn.Code)
	}
	if err := json.Unmarshal(recOn.Body.Bytes(), &setResp); err != nil {
		t.Fatalf("decode toggle on: %v", err)
	}
	if !setResp.Status.Enabled || !setResp.Status.ConfiguredOn {
		t.Fatalf("expected enabled after toggle on, got %+v", setResp.Status)
	}

	// Clear removes all recorded session files and updates counts.
	recClear := doReq(srv, http.MethodPost, "/api/analytics/clear", "", "", tok, nil)
	if recClear.Code != http.StatusOK {
		t.Fatalf("clear status = %d, want 200 (body=%s)", recClear.Code, recClear.Body.String())
	}
	var clearResp struct {
		OK      bool             `json:"ok"`
		Removed int              `json:"removed"`
		Status  analytics.Status `json:"status"`
	}
	if err := json.Unmarshal(recClear.Body.Bytes(), &clearResp); err != nil {
		t.Fatalf("decode clear: %v", err)
	}
	if !clearResp.OK || clearResp.Removed != 2 || clearResp.Status.SessionCount != 0 || clearResp.Status.TotalCalls != 0 || clearResp.Status.StorageDir != "" {
		t.Fatalf("unexpected clear response: %+v", clearResp)
	}

	// Summary after clear shows zero sessions and calls.
	recAfter := doReq(srv, http.MethodGet, "/api/analytics/summary", "", "", tok, nil)
	if err := json.Unmarshal(recAfter.Body.Bytes(), &sumResp); err != nil {
		t.Fatalf("decode summary after clear: %v", err)
	}
	if sumResp.Summary == nil || sumResp.Summary.TotalSessions != 0 || sumResp.Summary.TotalCalls != 0 {
		t.Fatalf("expected zeroed summary after clear, got %+v", sumResp.Summary)
	}
}

func TestAnalyticsLocalMode_EnvOptOut(t *testing.T) {
	t.Setenv("DO_NOT_TRACK", "1")
	t.Setenv("SEISMO_NO_ANALYTICS", "")

	tok := testToken()
	srv := newFixtureServer(t, Config{
		AuthToken: tok,
		ConfigDir: t.TempDir(),
	})

	rec := doReq(srv, http.MethodGet, "/api/analytics/summary", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("summary status = %d, want 200", rec.Code)
	}
	var sumResp struct {
		SharedMode bool             `json:"shared_mode"`
		Status     analytics.Status `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &sumResp); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if sumResp.SharedMode || sumResp.Status.Enabled || !sumResp.Status.EnvDisabled || sumResp.Status.EnvReason != "DO_NOT_TRACK" {
		t.Fatalf("unexpected env opt-out status: %+v", sumResp)
	}
}

func TestAnalyticsSharedModeLockout(t *testing.T) {
	t.Setenv("DO_NOT_TRACK", "")
	t.Setenv("SEISMO_NO_ANALYTICS", "")

	cases := []struct {
		name  string
		cfg   Config
		token string
	}{
		{
			name:  "behind_proxy",
			cfg:   Config{BehindProxy: true},
			token: "",
		},
		{
			name:  "non_loopback_addr",
			cfg:   Config{Addr: "0.0.0.0:8787", AuthToken: testToken()},
			token: testToken(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfgDir := t.TempDir()
			seedLocalAnalytics(t, cfgDir)
			tc.cfg.ConfigDir = cfgDir
			srv := newFixtureServer(t, tc.cfg)

			// Summary returns shared_mode: true, status.enabled: false, summary: null.
			rec := doReq(srv, http.MethodGet, "/api/analytics/summary", "", "", tc.token, nil)
			if rec.Code != http.StatusOK {
				t.Fatalf("shared summary status = %d, want 200", rec.Code)
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Fatalf("shared summary Cache-Control = %q, want no-store", got)
			}
			var sumResp struct {
				SharedMode bool            `json:"shared_mode"`
				Status     map[string]any  `json:"status"`
				Summary    json.RawMessage `json:"summary"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &sumResp); err != nil {
				t.Fatalf("decode shared summary: %v", err)
			}
			if !sumResp.SharedMode || sumResp.Status["enabled"] != false || string(sumResp.Summary) != "null" {
				t.Fatalf("unexpected shared summary payload: %s", rec.Body.String())
			}

			// Settings POST rejected with 400 and does not create settings.json.
			recSet := doReq(srv, http.MethodPost, "/api/analytics/settings", "", "", tc.token, []byte(`{"enabled":false}`))
			if recSet.Code != http.StatusBadRequest {
				t.Fatalf("shared settings status = %d, want 400 (body=%s)", recSet.Code, recSet.Body.String())
			}
			if !strings.Contains(recSet.Body.String(), "analytics settings are disabled in shared mode") {
				t.Fatalf("unexpected shared settings error: %s", recSet.Body.String())
			}
			if _, err := os.Stat(filepath.Join(cfgDir, "analytics", "settings.json")); !os.IsNotExist(err) {
				t.Fatalf("shared mode settings POST touched settings.json (err=%v)", err)
			}

			// Clear POST rejected with 400 and does not delete local sessions.
			recClear := doReq(srv, http.MethodPost, "/api/analytics/clear", "", "", tc.token, nil)
			if recClear.Code != http.StatusBadRequest {
				t.Fatalf("shared clear status = %d, want 400 (body=%s)", recClear.Code, recClear.Body.String())
			}
			if !strings.Contains(recClear.Body.String(), "clearing local analytics is disabled in shared mode") {
				t.Fatalf("unexpected shared clear error: %s", recClear.Body.String())
			}
			st, err := analytics.NewStore(cfgDir).Status()
			if err != nil || st.SessionCount != 2 {
				t.Fatalf("shared mode clear modified local sessions: count=%d err=%v", st.SessionCount, err)
			}
		})
	}
}

func TestAnalyticsConcurrency(t *testing.T) {
	t.Setenv("DO_NOT_TRACK", "")
	t.Setenv("SEISMO_NO_ANALYTICS", "")

	cfgDir := t.TempDir()
	seedLocalAnalytics(t, cfgDir)
	tok := testToken()
	srv := newFixtureServer(t, Config{
		AuthToken: tok,
		ConfigDir: cfgDir,
	})

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				_ = doReq(srv, http.MethodGet, "/api/analytics/summary", "", "", tok, nil)
				if idx%2 == 0 {
					_ = doReq(srv, http.MethodPost, "/api/analytics/settings", "", "", tok, []byte(`{"enabled":true}`))
				} else {
					_ = doReq(srv, http.MethodPost, "/api/analytics/settings", "", "", tok, []byte(`{"enabled":false}`))
				}
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 3; j++ {
			_ = doReq(srv, http.MethodPost, "/api/analytics/clear", "", "", tok, nil)
		}
	}()
	wg.Wait()
}
