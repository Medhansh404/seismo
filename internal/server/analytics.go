package server

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/Medhansh404/seismo/internal/analytics"
)

const maxAnalyticsSettingsBodyBytes = 4 << 10

type analyticsSettingsRequest struct {
	Enabled *bool `json:"enabled"`
}

func (s *Server) handleAnalyticsSummary(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	if s.isSharedMode() {
		writeJSON(w, http.StatusOK, map[string]any{
			"shared_mode": true,
			"status":      map[string]any{"enabled": false},
			"summary":     nil,
		})
		return
	}
	status, err := s.analyticsStore.Status()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to load analytics status")
		return
	}
	summary, err := s.analyticsStore.Summary()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to load analytics summary")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"shared_mode": false,
		"status":      sanitizeAnalyticsStatus(status),
		"summary":     summary,
	})
}

func (s *Server) handleAnalyticsSettings(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if s.isSharedMode() {
		writeJSONError(w, http.StatusBadRequest, "analytics settings are disabled in shared mode")
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxAnalyticsSettingsBodyBytes+1))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	if len(body) > maxAnalyticsSettingsBodyBytes {
		writeJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	var req analyticsSettingsRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.Enabled == nil {
		writeJSONError(w, http.StatusBadRequest, "enabled field is required")
		return
	}
	if err := s.analyticsStore.SetEnabled(*req.Enabled); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to update analytics settings")
		return
	}
	status, err := s.analyticsStore.Status()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to load analytics status")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"shared_mode": false,
		"status":      sanitizeAnalyticsStatus(status),
	})
}

func (s *Server) handleAnalyticsClear(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if s.isSharedMode() {
		writeJSONError(w, http.StatusBadRequest, "clearing local analytics is disabled in shared mode")
		return
	}
	removed, err := s.analyticsStore.Clear()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to clear local analytics")
		return
	}
	status, err := s.analyticsStore.Status()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to load analytics status")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"removed": removed,
		"status":  sanitizeAnalyticsStatus(status),
	})
}

// sanitizeAnalyticsStatus strips the local filesystem directory path from HTTP responses.
func sanitizeAnalyticsStatus(st analytics.Status) analytics.Status {
	st.StorageDir = ""
	return st
}
