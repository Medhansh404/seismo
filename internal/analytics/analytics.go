// Package analytics records local-only, allowlist-bounded CLI and MCP tool usage.
package analytics

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Medhansh404/seismo/internal/version"
)

const (
	SchemaVersion      = "seismo.analytics/v1"
	IdleSessionTimeout = 15 * time.Minute
	MaxStoredSessions  = 200
	MaxExportSessions  = 100
)

// KnownTools defines the closed allowlist and display order of tracked tools.
var KnownTools = []string{
	"triage", "profile", "hotspots", "errors", "episodes",
	"graph", "diff", "span", "slice", "sql",
}

var (
	knownToolSet = map[string]struct{}{
		"triage":   {},
		"profile":  {},
		"hotspots": {},
		"errors":   {},
		"episodes": {},
		"graph":    {},
		"diff":     {},
		"span":     {},
		"slice":    {},
		"sql":      {},
	}
	allowedFormats = map[string]struct{}{
		"compact": {},
		"json":    {},
		"text":    {},
	}
	allowedHotspotsBy = map[string]struct{}{
		"tokens":       {},
		"cost":         {},
		"duration":     {},
		"p95":          {},
		"cache_misses": {},
		"errors":       {},
	}
	allowedSliceModes = map[string]struct{}{
		"single": {},
		"window": {},
		"range":  {},
	}
	allowedErrorKinds = map[string]struct{}{
		"none":       {},
		"bad_args":   {},
		"load_error": {},
		"not_found":  {},
		"internal":   {},
	}
	allowedSourceKinds = map[string]string{
		"file":        "file",
		"langfuse":    "langfuse",
		"langfuse-ch": "langfuse-ch",
		"langfuse_ch": "langfuse-ch",
		"langsmith":   "langsmith",
		"mlflow":      "mlflow",
		"tempo":       "tempo",
		"clickhouse":  "clickhouse",
		"jaeger":      "jaeger",
		"phoenix":     "phoenix",
		"otlp":        "otlp",
		"otel":        "otlp",
		"memory":      "memory",
		"unknown":     "unknown",
	}
	allowedSurfaces = map[string]struct{}{
		"mcp": {},
		"cli": {},
	}
)

type Settings struct {
	Enabled bool `json:"enabled"`
}

type Status struct {
	Enabled      bool   `json:"enabled"`
	ConfiguredOn bool   `json:"configured_on"`
	EnvDisabled  bool   `json:"env_disabled"`
	EnvReason    string `json:"env_reason,omitempty"`
	SessionCount int    `json:"session_count"`
	TotalCalls   int    `json:"total_calls"`
	StorageDir   string `json:"storage_dir"`
}

type CallFlags struct {
	Format       string `json:"format,omitempty"`
	HotspotsBy   string `json:"hotspots_by,omitempty"`
	SliceMode    string `json:"slice_mode,omitempty"`
	Fast         *bool  `json:"fast,omitempty"`
	NoRedact     *bool  `json:"no_redact,omitempty"`
	HasLimit     *bool  `json:"has_limit,omitempty"`
	HasThreshold *bool  `json:"has_threshold,omitempty"`
}

type CallRecord struct {
	Seq        int       `json:"seq"`
	Tool       string    `json:"tool"`
	TargetSlot int       `json:"target_slot"`
	DeltaMs    int64     `json:"delta_ms"`
	DurationMs int64     `json:"duration_ms"`
	OK         bool      `json:"ok"`
	ErrorKind  string    `json:"error_kind,omitempty"`
	SourceKind string    `json:"source_kind,omitempty"`
	Flags      CallFlags `json:"flags,omitzero"`
}

type SessionRecord struct {
	Schema    string       `json:"schema"`
	SessionID string       `json:"session_id"`
	Surface   string       `json:"surface"`
	Date      string       `json:"date"`
	Version   string       `json:"version"`
	Calls     []CallRecord `json:"calls"`
}

// CallInput carries caller metadata; TargetKey is HMAC-hashed in RAM only and never persisted.
type CallInput struct {
	Tool       string
	TargetKey  string
	DurationMs int64
	OK         bool
	ErrorKind  string
	SourceKind string
	Flags      CallFlags
}

type ToolStat struct {
	Tool          string  `json:"tool"`
	Calls         int     `json:"calls"`
	Sessions      int     `json:"sessions"`
	SessionPct    float64 `json:"session_pct"`
	ErrorCount    int     `json:"error_count"`
	AvgDurationMs float64 `json:"avg_duration_ms"`
}

type TransitionStat struct {
	From  string `json:"from"`
	To    string `json:"to"`
	Count int    `json:"count"`
}

type SequenceStat struct {
	Sequence string `json:"sequence"`
	Count    int    `json:"count"`
}

type Summary struct {
	Schema             string           `json:"schema"`
	GeneratedAt        string           `json:"generated_at"`
	Version            string           `json:"version"`
	TotalSessions      int              `json:"total_sessions"`
	MCPSessions        int              `json:"mcp_sessions"`
	CLISessions        int              `json:"cli_sessions"`
	TotalCalls         int              `json:"total_calls"`
	AvgCallsPerSession float64          `json:"avg_calls_per_session"`
	ByTool             []ToolStat       `json:"by_tool"`
	UnusedTools        []string         `json:"unused_tools"`
	EntryPoints        map[string]int   `json:"entry_points"`
	SourceKinds        map[string]int   `json:"source_kinds"`
	TopTransitions     []TransitionStat `json:"top_transitions"`
	TopSequences       []SequenceStat   `json:"top_sequences"`
	Sessions           []SessionRecord  `json:"sessions"`
	ShareURL           string           `json:"share_url"`
}

// Store manages local analytics settings, CLI session state, and per-session files.
type Store struct {
	configDir string
	dir       string
	dirErr    error
	now       func() time.Time
	mu        sync.Mutex
}

// NewStore creates a Store rooted at <configDir>/analytics without touching disk.
func NewStore(configDir string) *Store {
	trimmed := strings.TrimSpace(configDir)
	if trimmed != "" {
		clean := filepath.Clean(trimmed)
		return &Store{
			configDir: clean,
			dir:       filepath.Join(clean, "analytics"),
			now:       time.Now,
		}
	}
	base, err := os.UserConfigDir()
	if err != nil {
		return &Store{
			dirErr: err,
			now:    time.Now,
		}
	}
	parent := filepath.Join(base, "seismo")
	return &Store{
		configDir: parent,
		dir:       filepath.Join(parent, "analytics"),
		now:       time.Now,
	}
}

// IsEnabled reports whether local analytics recording is active.
func (s *Store) IsEnabled() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	enabled, err := s.checkEnabledLocked()
	return err == nil && enabled
}

// Status returns effective configuration and aggregate storage counts without writing to disk.
func (s *Store) Status() (Status, error) {
	if s == nil {
		return Status{}, errors.New("analytics: nil store")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dirErr != nil {
		return Status{}, s.dirErr
	}
	envDisabled, envReason := envOptOut()
	configuredOn, err := s.readConfiguredEnabledLocked()
	if err != nil {
		return Status{}, err
	}
	sessions, err := s.loadSessionsLocked()
	if err != nil {
		return Status{}, err
	}
	totalCalls := 0
	for _, sess := range sessions {
		totalCalls += len(sess.record.Calls)
	}
	return Status{
		Enabled:      configuredOn && !envDisabled,
		ConfiguredOn: configuredOn,
		EnvDisabled:  envDisabled,
		EnvReason:    envReason,
		SessionCount: len(sessions),
		TotalCalls:   totalCalls,
		StorageDir:   s.dir,
	}, nil
}

// SetEnabled persists the local analytics enabled preference to settings.json.
func (s *Store) SetEnabled(enabled bool) error {
	if s == nil {
		return errors.New("analytics: nil store")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dirErr != nil {
		return s.dirErr
	}
	if err := s.ensureDirLocked(); err != nil {
		return err
	}
	data, err := json.Marshal(Settings{Enabled: enabled})
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(s.dir, settingsFileName), data, s.clockNow())
}

// Clear removes all recorded session files and CLI sliding-window state while preserving settings.json.
func (s *Store) Clear() (int, error) {
	if s == nil {
		return 0, errors.New("analytics: nil store")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dirErr != nil {
		return 0, s.dirErr
	}
	if err := s.checkConfigDirLocked(); err != nil {
		return 0, err
	}
	exists, err := checkSecureDirIfExists(s.dir)
	if err != nil {
		return 0, err
	}
	if !exists {
		return 0, nil
	}

	cliStatePath := filepath.Join(s.dir, cliStateFileName)
	if err := removeRegularFileIfExists(cliStatePath); err != nil {
		return 0, err
	}

	sessionsDir := filepath.Join(s.dir, sessionsDirName)
	sessionsExist, err := checkSecureDirIfExists(sessionsDir)
	if err != nil {
		return 0, err
	}
	if !sessionsExist {
		return 0, nil
	}
	entries, err := os.ReadDir(sessionsDir)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".json") {
			continue
		}
		path := filepath.Join(sessionsDir, name)
		if err := rejectSymlink(path); err != nil {
			return removed, err
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

// RecordCLI records one CLI tool invocation using a 15-minute sliding-window session.
func (s *Store) RecordCLI(in CallInput) error {
	if s == nil {
		return nil
	}
	tool := NormalizeTool(in.Tool)
	if tool == "" {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	enabled, err := s.checkEnabledLocked()
	if err != nil {
		return err
	}
	if !enabled {
		return nil
	}
	if err := s.ensureSessionsDirLocked(); err != nil {
		return err
	}

	now := s.clockNow().UTC()
	state, hasState, err := s.readCLIStateLocked()
	if err != nil {
		return err
	}

	var sess SessionRecord
	rotate := true
	var deltaMs int64
	if hasState && isValidSessionID(state.SessionID) {
		lastEvent := state.lastEventTime()
		if !lastEvent.IsZero() && now.Sub(lastEvent) <= IdleSessionTimeout {
			if existing, ok, err := s.readSessionFileLocked(state.SessionID); err != nil {
				return err
			} else if ok && existing.Surface == "cli" {
				if saltBytes, decErr := hex.DecodeString(state.Salt); decErr == nil && len(saltBytes) == 32 {
					sess = existing
					rotate = false
					deltaMs = max(int64(0), now.Sub(lastEvent).Milliseconds())
				}
			}
		}
	}

	if rotate {
		sid, err := randomHex(8)
		if err != nil {
			return err
		}
		salt, err := randomHex(32)
		if err != nil {
			return err
		}
		state = cliState{
			SessionID:   sid,
			Salt:        salt,
			TargetSlots: make(map[string]int),
		}
		sess = SessionRecord{
			Schema:    SchemaVersion,
			SessionID: sid,
			Surface:   "cli",
			Date:      now.Format("2006-01-02"),
			Version:   currentSanitizedVersion(),
			Calls:     make([]CallRecord, 0, 1),
		}
		deltaMs = 0
	}

	saltBytes, err := hex.DecodeString(state.Salt)
	if err != nil || len(saltBytes) != 32 {
		return errors.New("analytics: invalid cli salt")
	}
	if state.TargetSlots == nil {
		state.TargetSlots = make(map[string]int)
	}
	slot := assignTargetSlotHex(saltBytes, state.TargetSlots, in.TargetKey)
	state.Seq++
	state.LastEventUnix = now.Unix()
	state.LastEventMs = now.UnixMilli()

	rec := buildCallRecord(state.Seq, tool, slot, deltaMs, in)
	sess.Calls = append(sess.Calls, rec)

	if err := s.writeSessionLocked(sess, now); err != nil {
		return err
	}
	return s.writeCLIStateLocked(state, now)
}

// MCPRecorder tracks one thread-safe MCP session using an in-RAM-only HMAC key.
type MCPRecorder struct {
	store       *Store
	mu          sync.Mutex
	sessionID   string
	date        string
	version     string
	hmacKey     []byte
	targetSlots map[[32]byte]int
	lastEvent   time.Time
	seq         int
	calls       []CallRecord
}

// NewMCPRecorder creates a thread-safe MCPRecorder backed by store without touching disk.
func NewMCPRecorder(store *Store) *MCPRecorder {
	return &MCPRecorder{store: store}
}

// ResetSession rotates the MCP session ID and clears all in-RAM target-slot mappings.
func (r *MCPRecorder) ResetSession() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sessionID = ""
	r.date = ""
	r.version = ""
	r.hmacKey = nil
	r.targetSlots = nil
	r.lastEvent = time.Time{}
	r.seq = 0
	r.calls = nil
}

// Record appends one MCP tool call to the active session, rotating after IdleSessionTimeout.
func (r *MCPRecorder) Record(in CallInput) error {
	if r == nil || r.store == nil {
		return nil
	}
	tool := NormalizeTool(in.Tool)
	if tool == "" {
		return nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	enabled, err := r.store.checkEnabled()
	if err != nil {
		return err
	}
	if !enabled {
		return nil
	}

	now := r.store.clockNow().UTC()
	if r.sessionID == "" || (!r.lastEvent.IsZero() && now.Sub(r.lastEvent) > IdleSessionTimeout) {
		sid, err := randomHex(8)
		if err != nil {
			return err
		}
		key := make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return err
		}
		r.sessionID = sid
		r.date = now.Format("2006-01-02")
		r.version = currentSanitizedVersion()
		r.hmacKey = key
		r.targetSlots = make(map[[32]byte]int)
		r.lastEvent = time.Time{}
		r.seq = 0
		r.calls = nil
	}

	var deltaMs int64
	if !r.lastEvent.IsZero() {
		deltaMs = max(int64(0), now.Sub(r.lastEvent).Milliseconds())
	}
	r.seq++
	r.lastEvent = now

	slot := assignTargetSlotRAM(r.hmacKey, r.targetSlots, in.TargetKey)
	rec := buildCallRecord(r.seq, tool, slot, deltaMs, in)
	r.calls = append(r.calls, rec)

	callsCopy := make([]CallRecord, len(r.calls))
	copy(callsCopy, r.calls)
	sess := SessionRecord{
		Schema:    SchemaVersion,
		SessionID: r.sessionID,
		Surface:   "mcp",
		Date:      r.date,
		Version:   r.version,
		Calls:     callsCopy,
	}
	return r.store.writeSession(sess, now)
}

// NormalizeTool returns the canonical tool name if allowed, or "" otherwise.
func NormalizeTool(name string) string {
	s := strings.ToLower(strings.TrimSpace(name))
	if _, ok := knownToolSet[s]; ok {
		return s
	}
	return ""
}

// NormalizeSourceKind maps backend/file inputs onto the closed source_kind allowlist.
func NormalizeSourceKind(backend string, hasFile bool) string {
	b := strings.ToLower(strings.TrimSpace(backend))
	if b != "" {
		if canonical, ok := allowedSourceKinds[b]; ok {
			return canonical
		}
		return "unknown"
	}
	if hasFile {
		return "file"
	}
	return "unknown"
}

// ClassifyError maps an error to a closed coarse category without retaining message text.
func ClassifyError(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, os.ErrNotExist) {
		return "not_found"
	}
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &syntaxErr) || errors.As(err, &typeErr) {
		return "bad_args"
	}

	msg := strings.ToLower(err.Error())
	if containsAny(msg, "not found", "no such file", "does not exist", "404") {
		return "not_found"
	}
	if containsAny(msg,
		"invalid", "required", "missing", "unknown tool", "unknown flag",
		"unknown command", "unexpected argument", "must be", "cannot be empty",
		"syntax", "only select", "read-only", "bad arg", "unsupported",
		"no trace source configured",
	) {
		return "bad_args"
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return "load_error"
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return "load_error"
	}
	if containsAny(msg,
		"load ", "fetch", "http", "timeout", "timed out", "connection",
		"dial", "status ", "unauthorized", "forbidden", "connector",
		"backend", "open ", "read ", "401", "403", "429", "500", "502", "503", "504",
	) {
		return "load_error"
	}
	return "internal"
}

func buildCallRecord(seq int, tool string, slot int, deltaMs int64, in CallInput) CallRecord {
	dur := max(int64(0), in.DurationMs)
	return CallRecord{
		Seq:        seq,
		Tool:       tool,
		TargetSlot: max(0, slot),
		DeltaMs:    max(int64(0), deltaMs),
		DurationMs: dur,
		OK:         in.OK,
		ErrorKind:  normalizeErrorKind(in.ErrorKind, in.OK),
		SourceKind: normalizeStoredSourceKind(in.SourceKind),
		Flags:      normalizeCallFlags(in.Flags),
	}
}

func normalizeCallFlags(f CallFlags) CallFlags {
	out := CallFlags{
		Fast:         cloneBoolPtr(f.Fast),
		NoRedact:     cloneBoolPtr(f.NoRedact),
		HasLimit:     cloneBoolPtr(f.HasLimit),
		HasThreshold: cloneBoolPtr(f.HasThreshold),
	}
	if v := strings.ToLower(strings.TrimSpace(f.Format)); isAllowed(v, allowedFormats) {
		out.Format = v
	}
	if v := strings.ToLower(strings.TrimSpace(f.HotspotsBy)); isAllowed(v, allowedHotspotsBy) {
		out.HotspotsBy = v
	}
	if v := strings.ToLower(strings.TrimSpace(f.SliceMode)); isAllowed(v, allowedSliceModes) {
		out.SliceMode = v
	}
	return out
}

func normalizeErrorKind(kind string, ok bool) string {
	if ok {
		return "none"
	}
	k := strings.ToLower(strings.TrimSpace(kind))
	if isAllowed(k, allowedErrorKinds) && k != "none" {
		return k
	}
	return "internal"
}

func normalizeStoredSourceKind(kind string) string {
	k := strings.ToLower(strings.TrimSpace(kind))
	if canonical, ok := allowedSourceKinds[k]; ok {
		return canonical
	}
	return "unknown"
}

func assignTargetSlotRAM(key []byte, slots map[[32]byte]int, targetKey string) int {
	if targetKey == "" {
		return 0
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(targetKey))
	var sum [32]byte
	copy(sum[:], mac.Sum(nil))
	if slot, ok := slots[sum]; ok {
		return slot
	}
	slot := len(slots) + 1
	slots[sum] = slot
	return slot
}

func assignTargetSlotHex(key []byte, slots map[string]int, targetKey string) int {
	if targetKey == "" {
		return 0
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(targetKey))
	digest := hex.EncodeToString(mac.Sum(nil))
	if slot, ok := slots[digest]; ok {
		return slot
	}
	slot := len(slots) + 1
	slots[digest] = slot
	return slot
}

func envOptOut() (bool, string) {
	if isTruthyEnv(os.Getenv("DO_NOT_TRACK")) {
		return true, "DO_NOT_TRACK"
	}
	if isTruthyEnv(os.Getenv("SEISMO_NO_ANALYTICS")) {
		return true, "SEISMO_NO_ANALYTICS"
	}
	return false, ""
}

func isTruthyEnv(v string) bool {
	s := strings.ToLower(strings.TrimSpace(v))
	return s == "1" || s == "true"
}

func currentSanitizedVersion() string {
	return sanitizeVersion(version.Current().Version)
}

func sanitizeVersion(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "unknown"
	}
	var b strings.Builder
	for i := 0; i < len(raw) && b.Len() < 32; i++ {
		c := raw[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			c == '.' || c == '-' || c == '_' || c == '+' {
			b.WriteByte(c)
		}
	}
	if b.Len() == 0 {
		return "unknown"
	}
	return b.String()
}

func randomHex(numBytes int) (string, error) {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func isValidSessionID(id string) bool {
	if len(id) != 16 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func cloneBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func isAllowed(v string, set map[string]struct{}) bool {
	_, ok := set[v]
	return ok
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}
