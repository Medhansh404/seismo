package analytics

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	analyticsDirPerm  = 0o700
	analyticsFilePerm = 0o600
	settingsFileName  = "settings.json"
	cliStateFileName  = "cli_state.json"
	sessionsDirName   = "sessions"
)

type cliState struct {
	SessionID     string         `json:"session_id"`
	LastEventUnix int64          `json:"last_event_unix"`
	LastEventMs   int64          `json:"last_event_ms,omitempty"`
	Seq           int            `json:"seq"`
	Salt          string         `json:"salt"`
	TargetSlots   map[string]int `json:"target_slots,omitempty"`
}

func (c cliState) lastEventTime() time.Time {
	if c.LastEventMs > 0 {
		return time.UnixMilli(c.LastEventMs).UTC()
	}
	if c.LastEventUnix > 0 {
		return time.Unix(c.LastEventUnix, 0).UTC()
	}
	return time.Time{}
}

type loadedSession struct {
	record  SessionRecord
	modTime time.Time
}

func (s *Store) clockNow() time.Time {
	if s != nil && s.now != nil {
		return s.now()
	}
	return time.Now()
}

func (s *Store) checkEnabled() (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.checkEnabledLocked()
}

func (s *Store) checkEnabledLocked() (bool, error) {
	if s.dirErr != nil {
		return false, s.dirErr
	}
	if disabled, _ := envOptOut(); disabled {
		return false, nil
	}
	return s.readConfiguredEnabledLocked()
}

func (s *Store) readConfiguredEnabledLocked() (bool, error) {
	if err := s.checkConfigDirLocked(); err != nil {
		return false, err
	}
	exists, err := checkSecureDirIfExists(s.dir)
	if err != nil {
		return false, err
	}
	if !exists {
		return true, nil
	}
	path := filepath.Join(s.dir, settingsFileName)
	data, found, err := readRegularFileIfExists(path)
	if err != nil {
		return false, err
	}
	if !found {
		return true, nil
	}
	var cfg Settings
	if err := json.Unmarshal(data, &cfg); err != nil {
		return false, fmt.Errorf("analytics: parse settings: %w", err)
	}
	return cfg.Enabled, nil
}

func (s *Store) checkConfigDirLocked() error {
	if s.configDir == "" {
		return nil
	}
	_, err := checkSecureDirIfExists(s.configDir)
	return err
}

func (s *Store) ensureDirLocked() error {
	if err := s.checkConfigDirLocked(); err != nil {
		return err
	}
	return ensureSecureDir(s.dir)
}

func (s *Store) ensureSessionsDirLocked() error {
	if err := s.ensureDirLocked(); err != nil {
		return err
	}
	return ensureSecureDir(filepath.Join(s.dir, sessionsDirName))
}

func (s *Store) writeSession(sess SessionRecord, ts time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dirErr != nil {
		return s.dirErr
	}
	if err := s.ensureSessionsDirLocked(); err != nil {
		return err
	}
	return s.writeSessionLocked(sess, ts)
}

func (s *Store) writeSessionLocked(sess SessionRecord, ts time.Time) error {
	if !isValidSessionID(sess.SessionID) {
		return errors.New("analytics: invalid session_id")
	}
	data, err := json.Marshal(sess)
	if err != nil {
		return err
	}
	path := filepath.Join(s.dir, sessionsDirName, sess.SessionID+".json")
	if err := writeFileAtomic(path, data, ts); err != nil {
		return err
	}
	return s.pruneSessionsLocked(sess.SessionID)
}

func (s *Store) readSessionFileLocked(sessionID string) (SessionRecord, bool, error) {
	if !isValidSessionID(sessionID) {
		return SessionRecord{}, false, nil
	}
	path := filepath.Join(s.dir, sessionsDirName, sessionID+".json")
	data, found, err := readRegularFileIfExists(path)
	if err != nil || !found {
		return SessionRecord{}, false, err
	}
	var rec SessionRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return SessionRecord{}, false, nil
	}
	sanitized, ok := sanitizeSessionRecord(rec)
	if !ok {
		return SessionRecord{}, false, nil
	}
	return sanitized, true, nil
}

func (s *Store) readCLIStateLocked() (cliState, bool, error) {
	path := filepath.Join(s.dir, cliStateFileName)
	data, found, err := readRegularFileIfExists(path)
	if err != nil || !found {
		return cliState{}, false, err
	}
	var st cliState
	if err := json.Unmarshal(data, &st); err != nil {
		return cliState{}, false, nil
	}
	return st, true, nil
}

func (s *Store) writeCLIStateLocked(st cliState, ts time.Time) error {
	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(s.dir, cliStateFileName), data, ts)
}

func (s *Store) loadSessionsLocked() ([]loadedSession, error) {
	if err := s.checkConfigDirLocked(); err != nil {
		return nil, err
	}
	exists, err := checkSecureDirIfExists(s.dir)
	if err != nil || !exists {
		return nil, err
	}
	sessionsDir := filepath.Join(s.dir, sessionsDirName)
	sessionsExist, err := checkSecureDirIfExists(sessionsDir)
	if err != nil || !sessionsExist {
		return nil, err
	}
	entries, err := os.ReadDir(sessionsDir)
	if err != nil {
		return nil, err
	}
	out := make([]loadedSession, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".json") {
			continue
		}
		path := filepath.Join(sessionsDir, name)
		info, err := lstatRegularFile(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		var rec SessionRecord
		if err := json.Unmarshal(data, &rec); err != nil {
			continue
		}
		sanitized, ok := sanitizeSessionRecord(rec)
		if !ok {
			continue
		}
		out = append(out, loadedSession{record: sanitized, modTime: info.ModTime()})
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].modTime.Equal(out[j].modTime) {
			return out[i].modTime.After(out[j].modTime)
		}
		return out[i].record.SessionID > out[j].record.SessionID
	})
	return out, nil
}

func (s *Store) pruneSessionsLocked(keepSessionID string) error {
	sessionsDir := filepath.Join(s.dir, sessionsDirName)
	entries, err := os.ReadDir(sessionsDir)
	if err != nil {
		return err
	}
	type fileEntry struct {
		name    string
		path    string
		modTime time.Time
	}
	files := make([]fileEntry, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".json") {
			continue
		}
		path := filepath.Join(sessionsDir, name)
		info, err := lstatRegularFile(path)
		if err != nil {
			continue
		}
		files = append(files, fileEntry{name: name, path: path, modTime: info.ModTime()})
	}
	if len(files) <= MaxStoredSessions {
		return nil
	}
	sort.Slice(files, func(i, j int) bool {
		if !files[i].modTime.Equal(files[j].modTime) {
			return files[i].modTime.Before(files[j].modTime)
		}
		return files[i].name < files[j].name
	})

	keepName := keepSessionID + ".json"
	toDelete := len(files) - MaxStoredSessions
	deleted := 0
	for _, f := range files {
		if deleted >= toDelete {
			break
		}
		if f.name == keepName {
			continue
		}
		if err := os.Remove(f.path); err == nil || errors.Is(err, os.ErrNotExist) {
			deleted++
		}
	}
	return nil
}

// sanitizeSessionRecord re-enforces closed allowlists when loading sessions from disk.
func sanitizeSessionRecord(rec SessionRecord) (SessionRecord, bool) {
	if !isValidSessionID(rec.SessionID) {
		return SessionRecord{}, false
	}
	surface := strings.ToLower(strings.TrimSpace(rec.Surface))
	if !isAllowed(surface, allowedSurfaces) {
		return SessionRecord{}, false
	}
	date := rec.Date
	if _, err := time.Parse("2006-01-02", date); err != nil {
		return SessionRecord{}, false
	}
	calls := make([]CallRecord, 0, len(rec.Calls))
	for _, c := range rec.Calls {
		tool := NormalizeTool(c.Tool)
		if tool == "" {
			continue
		}
		calls = append(calls, CallRecord{
			Seq:        max(1, c.Seq),
			Tool:       tool,
			TargetSlot: max(0, c.TargetSlot),
			DeltaMs:    max(int64(0), c.DeltaMs),
			DurationMs: max(int64(0), c.DurationMs),
			OK:         c.OK,
			ErrorKind:  normalizeErrorKind(c.ErrorKind, c.OK),
			SourceKind: normalizeStoredSourceKind(c.SourceKind),
			Flags:      normalizeCallFlags(c.Flags),
		})
	}
	return SessionRecord{
		Schema:    SchemaVersion,
		SessionID: rec.SessionID,
		Surface:   surface,
		Date:      date,
		Version:   sanitizeVersion(rec.Version),
		Calls:     calls,
	}, true
}

func ensureSecureDir(dir string) error {
	info, err := os.Lstat(dir)
	if err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("analytics: dir %q must not be a symlink", dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("analytics: path %q is not a directory", dir)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("analytics: stat dir: %w", err)
	}
	if err := os.MkdirAll(dir, analyticsDirPerm); err != nil {
		return fmt.Errorf("analytics: create dir: %w", err)
	}
	if err := os.Chmod(dir, analyticsDirPerm); err != nil {
		return fmt.Errorf("analytics: chmod dir: %w", err)
	}
	return checkSecureDir(dir)
}

func checkSecureDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("analytics: stat dir: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("analytics: dir %q must not be a symlink", dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("analytics: path %q is not a directory", dir)
	}
	return nil
}

func checkSecureDirIfExists(dir string) (bool, error) {
	info, err := os.Lstat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("analytics: stat dir: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("analytics: dir %q must not be a symlink", dir)
	}
	if !info.IsDir() {
		return false, fmt.Errorf("analytics: path %q is not a directory", dir)
	}
	return true, nil
}

func rejectSymlink(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("analytics: stat file: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("analytics: file %q must not be a symlink", path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("analytics: file %q is not a regular file", path)
	}
	return nil
}

func lstatRegularFile(path string) (os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("analytics: %q must be a regular file", path)
	}
	return info, nil
}

func readRegularFileIfExists(path string) ([]byte, bool, error) {
	if _, err := lstatRegularFile(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return data, true, nil
}

func removeRegularFileIfExists(path string) error {
	if err := rejectSymlink(path); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func writeFileAtomic(dst string, data []byte, ts time.Time) error {
	dir := filepath.Dir(dst)
	if err := checkSecureDir(dir); err != nil {
		return err
	}
	if err := rejectSymlink(dst); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	if err := tmp.Chmod(analyticsFilePerm); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if !ts.IsZero() {
		_ = os.Chtimes(tmpPath, ts, ts)
	}
	if err := rejectSymlink(dst); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}
