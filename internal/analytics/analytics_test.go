package analytics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func boolPtr(v bool) *bool { return &v }

func clearOptOutEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DO_NOT_TRACK", "")
	t.Setenv("SEISMO_NO_ANALYTICS", "")
}

func newTestStore(t *testing.T, start time.Time) (*Store, *time.Time) {
	t.Helper()
	clearOptOutEnv(t)
	now := start.UTC()
	st := NewStore(t.TempDir())
	st.now = func() time.Time { return now }
	return st, &now
}

func TestMCPSessionRotationAndIdleTimeout(t *testing.T) {
	st, now := newTestStore(t, time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC))
	rec := NewMCPRecorder(st)

	if err := rec.Record(CallInput{
		Tool:       "triage",
		TargetKey:  "trace-alpha",
		DurationMs: 42,
		OK:         true,
		SourceKind: "file",
	}); err != nil {
		t.Fatalf("record 1: %v", err)
	}

	// Within 15m idle boundary stays in the same session.
	*now = now.Add(IdleSessionTimeout)
	if err := rec.Record(CallInput{
		Tool:       "hotspots",
		TargetKey:  "trace-alpha",
		DurationMs: 18,
		OK:         true,
		SourceKind: "file",
	}); err != nil {
		t.Fatalf("record 2: %v", err)
	}

	// Gap > 15m rotates session and resets sequence & delta.
	*now = now.Add(IdleSessionTimeout + time.Second)
	if err := rec.Record(CallInput{
		Tool:       "slice",
		TargetKey:  "trace-alpha",
		DurationMs: 30,
		OK:         true,
		SourceKind: "file",
	}); err != nil {
		t.Fatalf("record 3: %v", err)
	}

	// Explicit ResetSession (MCP initialize) forces rotation even with zero elapsed time.
	rec.ResetSession()
	if err := rec.Record(CallInput{
		Tool:       "sql",
		TargetKey:  "trace-beta",
		DurationMs: 12,
		OK:         true,
		SourceKind: "langfuse",
	}); err != nil {
		t.Fatalf("record 4: %v", err)
	}

	sum, err := st.Summary()
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if sum.TotalSessions != 3 || sum.MCPSessions != 3 || sum.CLISessions != 0 {
		t.Fatalf("unexpected session counts: total=%d mcp=%d cli=%d", sum.TotalSessions, sum.MCPSessions, sum.CLISessions)
	}
	if sum.TotalCalls != 4 {
		t.Fatalf("expected 4 total calls, got %d", sum.TotalCalls)
	}

	seenIDs := make(map[string]bool)
	foundTwoCall := false
	for _, sess := range sum.Sessions {
		if seenIDs[sess.SessionID] {
			t.Fatalf("duplicate session id %q", sess.SessionID)
		}
		seenIDs[sess.SessionID] = true
		if sess.Date != "2026-12-24" {
			t.Fatalf("expected coarse UTC date 2026-12-24, got %q", sess.Date)
		}
		if len(sess.Calls) == 2 {
			foundTwoCall = true
			if sess.Calls[0].Seq != 1 || sess.Calls[0].DeltaMs != 0 {
				t.Fatalf("unexpected call 1: %+v", sess.Calls[0])
			}
			if sess.Calls[1].Seq != 2 || sess.Calls[1].DeltaMs != IdleSessionTimeout.Milliseconds() {
				t.Fatalf("unexpected call 2: %+v", sess.Calls[1])
			}
			if sess.Calls[0].TargetSlot != 1 || sess.Calls[1].TargetSlot != 1 {
				t.Fatalf("expected consistent target_slot=1, got %d and %d", sess.Calls[0].TargetSlot, sess.Calls[1].TargetSlot)
			}
		}
	}
	if !foundTwoCall {
		t.Fatal("expected first MCP session to group 2 calls within 15m")
	}
}

func TestEphemeralHMACTargetSlotConsistencyAndPrivacy(t *testing.T) {
	st, now := newTestStore(t, time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC))
	rec := NewMCPRecorder(st)

	// Construct synthetic sensitive strings dynamically at runtime.
	syntheticSecret := strings.Join([]string{"sk", "live", "synthetic", "9876543210abcdef"}, "-")
	rawTraceID := "trace-priv-9f8e7d6c5b4a"
	rawFilePath := "/Users/alice/private/customer-payments.jsonl"
	rawSQL := "SELECT * FROM spans WHERE input LIKE '%" + syntheticSecret + "%'"
	rawClientInfo := "super-secret-ide-client/9.9.9"

	inputs := []CallInput{
		{
			Tool:       "triage",
			TargetKey:  rawFilePath,
			DurationMs: 15,
			OK:         true,
			SourceKind: "file",
			Flags: CallFlags{
				Format:     "compact",
				HotspotsBy: rawSQL,
				SliceMode:  rawClientInfo,
				Fast:       boolPtr(true),
			},
		},
		{
			Tool:       "hotspots",
			TargetKey:  rawTraceID + "|" + syntheticSecret,
			DurationMs: 25,
			OK:         false,
			ErrorKind:  rawClientInfo + ":" + syntheticSecret,
			SourceKind: "https://internal.corp/" + rawTraceID,
			Flags: CallFlags{
				Format:     rawFilePath,
				HotspotsBy: "tokens",
				HasLimit:   boolPtr(true),
			},
		},
		{
			Tool:       "slice",
			TargetKey:  rawFilePath,
			DurationMs: 10,
			OK:         true,
			SourceKind: "file",
			Flags: CallFlags{
				SliceMode: "window",
				NoRedact:  boolPtr(false),
			},
		},
	}
	for _, in := range inputs {
		*now = now.Add(5 * time.Second)
		if err := rec.Record(in); err != nil {
			t.Fatalf("MCP Record: %v", err)
		}
	}

	// Also record CLI calls with sensitive target keys.
	if err := st.RecordCLI(CallInput{
		Tool:       "sql",
		TargetKey:  rawSQL,
		DurationMs: 20,
		OK:         true,
		SourceKind: "file",
	}); err != nil {
		t.Fatalf("RecordCLI 1: %v", err)
	}
	*now = now.Add(10 * time.Second)
	if err := st.RecordCLI(CallInput{
		Tool:       "span",
		TargetKey:  rawSQL,
		DurationMs: 5,
		OK:         true,
		SourceKind: "file",
	}); err != nil {
		t.Fatalf("RecordCLI 2: %v", err)
	}

	sum, err := st.Summary()
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}

	// Verify target_slot consistency: MCP calls had targets A, B, A -> slots 1, 2, 1.
	var mcpSess *SessionRecord
	var cliSess *SessionRecord
	for i := range sum.Sessions {
		switch sum.Sessions[i].Surface {
		case "mcp":
			mcpSess = &sum.Sessions[i]
		case "cli":
			cliSess = &sum.Sessions[i]
		}
	}
	if mcpSess == nil || len(mcpSess.Calls) != 3 {
		t.Fatalf("expected 3 MCP calls, got %+v", mcpSess)
	}
	if mcpSess.Calls[0].TargetSlot != 1 || mcpSess.Calls[1].TargetSlot != 2 || mcpSess.Calls[2].TargetSlot != 1 {
		t.Fatalf("unexpected MCP target slots: %d, %d, %d",
			mcpSess.Calls[0].TargetSlot, mcpSess.Calls[1].TargetSlot, mcpSess.Calls[2].TargetSlot)
	}
	if mcpSess.Calls[0].Flags.HotspotsBy != "" || mcpSess.Calls[0].Flags.SliceMode != "" {
		t.Fatalf("unknown flag strings must be dropped: %+v", mcpSess.Calls[0].Flags)
	}
	if mcpSess.Calls[1].ErrorKind != "internal" || mcpSess.Calls[1].SourceKind != "unknown" || mcpSess.Calls[1].Flags.Format != "" {
		t.Fatalf("non-allowlisted fields leaked: %+v", mcpSess.Calls[1])
	}
	if cliSess == nil || len(cliSess.Calls) != 2 {
		t.Fatalf("expected 2 CLI calls, got %+v", cliSess)
	}
	if cliSess.Calls[0].TargetSlot != 1 || cliSess.Calls[1].TargetSlot != 1 {
		t.Fatalf("expected consistent CLI target slots 1,1 got %d,%d", cliSess.Calls[0].TargetSlot, cliSess.Calls[1].TargetSlot)
	}

	// Verify NONE of the sensitive raw strings exist anywhere on disk or in Summary JSON/ShareURL.
	forbidden := []string{syntheticSecret, rawTraceID, rawFilePath, rawSQL, rawClientInfo, "alice", "payments"}
	summaryBytes, err := json.Marshal(sum)
	if err != nil {
		t.Fatalf("marshal summary: %v", err)
	}
	summaryStr := string(summaryBytes) + "\n" + sum.ShareURL
	for _, needle := range forbidden {
		if strings.Contains(summaryStr, needle) {
			t.Fatalf("sensitive string %q leaked into Summary/ShareURL", needle)
		}
	}

	err = filepath.Walk(st.dir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if info.IsDir() {
			return nil
		}
		raw, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		text := string(raw)
		for _, needle := range forbidden {
			if strings.Contains(text, needle) {
				t.Errorf("sensitive string %q leaked into file %s", needle, path)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk analytics dir: %v", err)
	}
}

func TestCLISlidingWindowGroupingAndRotation(t *testing.T) {
	st, now := newTestStore(t, time.Date(2026, 12, 24, 14, 0, 0, 0, time.UTC))

	if err := st.RecordCLI(CallInput{Tool: "triage", TargetKey: "file-a", DurationMs: 100, OK: true, SourceKind: "file"}); err != nil {
		t.Fatalf("cli 1: %v", err)
	}
	*now = now.Add(10 * time.Minute)
	if err := st.RecordCLI(CallInput{Tool: "profile", TargetKey: "file-b", DurationMs: 200, OK: true, SourceKind: "file"}); err != nil {
		t.Fatalf("cli 2: %v", err)
	}
	*now = now.Add(10 * time.Minute)
	if err := st.RecordCLI(CallInput{Tool: "slice", TargetKey: "file-a", DurationMs: 50, OK: true, SourceKind: "file"}); err != nil {
		t.Fatalf("cli 3: %v", err)
	}

	// Read first CLI state salt before rotation.
	stateBefore, found, err := st.readCLIStateLocked()
	if err != nil || !found {
		t.Fatalf("expected cli_state.json, found=%v err=%v", found, err)
	}

	// Advance >15m to force session rotation and salt/slot-map reset.
	*now = now.Add(IdleSessionTimeout + 2*time.Second)
	if err := st.RecordCLI(CallInput{Tool: "errors", TargetKey: "file-b", DurationMs: 30, OK: true, SourceKind: "langfuse"}); err != nil {
		t.Fatalf("cli 4: %v", err)
	}

	stateAfter, found, err := st.readCLIStateLocked()
	if err != nil || !found {
		t.Fatalf("expected rotated cli_state.json, found=%v err=%v", found, err)
	}
	if stateAfter.SessionID == stateBefore.SessionID {
		t.Fatalf("expected CLI session rotation, got same session id %q", stateAfter.SessionID)
	}
	if stateAfter.Salt == stateBefore.Salt {
		t.Fatal("expected ephemeral CLI salt to rotate on new session")
	}
	if len(stateAfter.TargetSlots) != 1 {
		t.Fatalf("expected rotated target slot map to have 1 entry, got %d", len(stateAfter.TargetSlots))
	}

	sum, err := st.Summary()
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if sum.TotalSessions != 2 || sum.CLISessions != 2 {
		t.Fatalf("expected 2 CLI sessions, got total=%d cli=%d", sum.TotalSessions, sum.CLISessions)
	}
	// Newest session has 1 call (file-b -> slot 1); older session has 3 calls (slots 1, 2, 1).
	if len(sum.Sessions[0].Calls) != 1 || sum.Sessions[0].Calls[0].TargetSlot != 1 {
		t.Fatalf("unexpected rotated CLI session: %+v", sum.Sessions[0])
	}
	older := sum.Sessions[1]
	if len(older.Calls) != 3 {
		t.Fatalf("expected 3 grouped CLI calls, got %d", len(older.Calls))
	}
	if older.Calls[0].TargetSlot != 1 || older.Calls[1].TargetSlot != 2 || older.Calls[2].TargetSlot != 1 {
		t.Fatalf("unexpected grouped CLI slots: %+v", older.Calls)
	}
	if older.Calls[1].DeltaMs != (10 * time.Minute).Milliseconds() {
		t.Fatalf("expected 10m delta_ms, got %d", older.Calls[1].DeltaMs)
	}
}

func TestConcurrentWrites(t *testing.T) {
	clearOptOutEnv(t)
	st := NewStore(t.TempDir())
	rec := NewMCPRecorder(st)

	const workers = 8
	const callsPerWorker = 10

	var wg sync.WaitGroup
	errCh := make(chan error, workers*callsPerWorker*2)

	for w := 0; w < workers; w++ {
		wg.Add(2)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < callsPerWorker; i++ {
				err := rec.Record(CallInput{
					Tool:       KnownTools[(id+i)%len(KnownTools)],
					TargetKey:  fmt.Sprintf("mcp-target-%d", i%3),
					DurationMs: int64(5 + i),
					OK:         true,
					SourceKind: "file",
				})
				if err != nil {
					errCh <- err
				}
			}
		}(w)

		go func(id int) {
			defer wg.Done()
			for i := 0; i < callsPerWorker; i++ {
				err := st.RecordCLI(CallInput{
					Tool:       KnownTools[(id+i)%len(KnownTools)],
					TargetKey:  fmt.Sprintf("cli-target-%d", i%3),
					DurationMs: int64(3 + i),
					OK:         true,
					SourceKind: "langfuse",
				})
				if err != nil {
					errCh <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent write error: %v", err)
	}

	sum, err := st.Summary()
	if err != nil {
		t.Fatalf("Summary after concurrent writes: %v", err)
	}
	wantCalls := workers * callsPerWorker * 2
	if sum.TotalCalls != wantCalls {
		t.Fatalf("expected %d total calls, got %d", wantCalls, sum.TotalCalls)
	}
	if sum.MCPSessions != 1 || sum.CLISessions != 1 {
		t.Fatalf("expected 1 MCP and 1 CLI session, got mcp=%d cli=%d", sum.MCPSessions, sum.CLISessions)
	}
}

func TestOptOutZeroWriteGuarantee(t *testing.T) {
	envCases := []struct {
		name   string
		key    string
		val    string
		reason string
	}{
		{"DO_NOT_TRACK=1", "DO_NOT_TRACK", "1", "DO_NOT_TRACK"},
		{"DO_NOT_TRACK=TRUE", "DO_NOT_TRACK", "TRUE", "DO_NOT_TRACK"},
		{"SEISMO_NO_ANALYTICS=1", "SEISMO_NO_ANALYTICS", "1", "SEISMO_NO_ANALYTICS"},
		{"SEISMO_NO_ANALYTICS=true", "SEISMO_NO_ANALYTICS", "true", "SEISMO_NO_ANALYTICS"},
	}

	for _, tc := range envCases {
		t.Run(tc.name, func(t *testing.T) {
			clearOptOutEnv(t)
			t.Setenv(tc.key, tc.val)

			cfgDir := t.TempDir()
			st := NewStore(cfgDir)
			rec := NewMCPRecorder(st)

			if st.IsEnabled() {
				t.Fatal("expected IsEnabled() == false")
			}
			status, err := st.Status()
			if err != nil {
				t.Fatalf("Status: %v", err)
			}
			if status.Enabled || !status.EnvDisabled || status.EnvReason != tc.reason {
				t.Fatalf("unexpected status: %+v", status)
			}
			if err := st.RecordCLI(CallInput{Tool: "triage", TargetKey: "a", OK: true}); err != nil {
				t.Fatalf("RecordCLI: %v", err)
			}
			if err := rec.Record(CallInput{Tool: "triage", TargetKey: "a", OK: true}); err != nil {
				t.Fatalf("MCPRecorder.Record: %v", err)
			}
			if _, err := st.Summary(); err != nil {
				t.Fatalf("Summary: %v", err)
			}
			if n, err := st.Clear(); err != nil || n != 0 {
				t.Fatalf("Clear: n=%d err=%v", n, err)
			}

			analyticsDir := filepath.Join(cfgDir, "analytics")
			if _, err := os.Lstat(analyticsDir); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("analytics dir must NOT be created when disabled by env, stat err=%v", err)
			}
		})
	}

	t.Run("SetEnabled(false)", func(t *testing.T) {
		clearOptOutEnv(t)
		cfgDir := t.TempDir()
		st := NewStore(cfgDir)
		rec := NewMCPRecorder(st)

		if err := st.SetEnabled(false); err != nil {
			t.Fatalf("SetEnabled(false): %v", err)
		}
		if st.IsEnabled() {
			t.Fatal("expected IsEnabled() == false after SetEnabled(false)")
		}
		status, err := st.Status()
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		if status.Enabled || status.ConfiguredOn || status.EnvDisabled {
			t.Fatalf("unexpected status: %+v", status)
		}
		if err := st.RecordCLI(CallInput{Tool: "triage", TargetKey: "a", OK: true}); err != nil {
			t.Fatalf("RecordCLI: %v", err)
		}
		if err := rec.Record(CallInput{Tool: "triage", TargetKey: "a", OK: true}); err != nil {
			t.Fatalf("MCPRecorder.Record: %v", err)
		}

		if _, err := os.Lstat(filepath.Join(cfgDir, "analytics", sessionsDirName)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("sessions dir must NOT be created when disabled, err=%v", err)
		}
		if _, err := os.Lstat(filepath.Join(cfgDir, "analytics", cliStateFileName)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("cli_state.json must NOT be created when disabled, err=%v", err)
		}
	})
}

func TestClearDeletesSessionsAndCLIStatePreservingSettings(t *testing.T) {
	st, _ := newTestStore(t, time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC))
	rec := NewMCPRecorder(st)

	if err := st.SetEnabled(true); err != nil {
		t.Fatalf("SetEnabled: %v", err)
	}
	if err := st.RecordCLI(CallInput{Tool: "triage", TargetKey: "a", OK: true}); err != nil {
		t.Fatalf("RecordCLI: %v", err)
	}
	if err := rec.Record(CallInput{Tool: "profile", TargetKey: "b", OK: true}); err != nil {
		t.Fatalf("MCPRecorder.Record: %v", err)
	}

	deleted, err := st.Clear()
	if err != nil {
		t.Fatalf("Clear: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("expected 2 deleted sessions, got %d", deleted)
	}
	if _, err := os.Lstat(filepath.Join(st.dir, cliStateFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected cli_state.json removed, err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(st.dir, settingsFileName)); err != nil {
		t.Fatalf("expected settings.json preserved, err=%v", err)
	}
	status, err := st.Status()
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if status.SessionCount != 0 || status.TotalCalls != 0 || !status.Enabled {
		t.Fatalf("unexpected status after Clear: %+v", status)
	}
}

func TestPermissionsAndSymlinkRejection(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mode bits and symlinks")
	}

	t.Run("permissions 0700 dirs and 0600 files", func(t *testing.T) {
		st, _ := newTestStore(t, time.Date(2026, 12, 24, 16, 0, 0, 0, time.UTC))
		if err := st.SetEnabled(true); err != nil {
			t.Fatalf("SetEnabled: %v", err)
		}
		if err := st.RecordCLI(CallInput{Tool: "triage", TargetKey: "x", OK: true}); err != nil {
			t.Fatalf("RecordCLI: %v", err)
		}

		for _, dir := range []string{st.dir, filepath.Join(st.dir, sessionsDirName)} {
			info, err := os.Lstat(dir)
			if err != nil {
				t.Fatalf("stat %s: %v", dir, err)
			}
			if perm := info.Mode().Perm(); perm != 0o700 {
				t.Fatalf("dir %s perm = %04o, want 0700", dir, perm)
			}
		}

		for _, file := range []string{
			filepath.Join(st.dir, settingsFileName),
			filepath.Join(st.dir, cliStateFileName),
		} {
			info, err := os.Lstat(file)
			if err != nil {
				t.Fatalf("stat %s: %v", file, err)
			}
			if perm := info.Mode().Perm(); perm != 0o600 {
				t.Fatalf("file %s perm = %04o, want 0600", file, perm)
			}
		}

		entries, err := os.ReadDir(filepath.Join(st.dir, sessionsDirName))
		if err != nil || len(entries) != 1 {
			t.Fatalf("expected 1 session file, got %d err=%v", len(entries), err)
		}
		info, err := os.Lstat(filepath.Join(st.dir, sessionsDirName, entries[0].Name()))
		if err != nil {
			t.Fatalf("stat session file: %v", err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("session file perm = %04o, want 0600", perm)
		}
	})

	t.Run("reject symlink analytics dir", func(t *testing.T) {
		clearOptOutEnv(t)
		base := t.TempDir()
		target := filepath.Join(base, "real")
		if err := os.MkdirAll(target, 0o700); err != nil {
			t.Fatal(err)
		}
		cfgDir := filepath.Join(base, "cfg")
		if err := os.MkdirAll(cfgDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(cfgDir, "analytics")); err != nil {
			t.Fatal(err)
		}

		st := NewStore(cfgDir)
		rec := NewMCPRecorder(st)
		if err := st.SetEnabled(true); err == nil {
			t.Fatal("SetEnabled must reject symlink analytics dir")
		}
		if err := st.RecordCLI(CallInput{Tool: "triage", OK: true}); err == nil {
			t.Fatal("RecordCLI must reject symlink analytics dir")
		}
		if err := rec.Record(CallInput{Tool: "triage", OK: true}); err == nil {
			t.Fatal("MCPRecorder.Record must reject symlink analytics dir")
		}
		if _, err := st.Status(); err == nil {
			t.Fatal("Status must reject symlink analytics dir")
		}
		if _, err := st.Summary(); err == nil {
			t.Fatal("Summary must reject symlink analytics dir")
		}
		if _, err := st.Clear(); err == nil {
			t.Fatal("Clear must reject symlink analytics dir")
		}
	})

	t.Run("reject symlink default parent seismo dir", func(t *testing.T) {
		clearOptOutEnv(t)
		base := t.TempDir()
		home := filepath.Join(base, "home")
		t.Setenv("HOME", home)
		t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))

		cfgBase, err := os.UserConfigDir()
		if err != nil {
			t.Fatalf("UserConfigDir: %v", err)
		}
		if err := os.MkdirAll(cfgBase, 0o700); err != nil {
			t.Fatal(err)
		}
		realTarget := filepath.Join(base, "real-target")
		if err := os.MkdirAll(realTarget, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(realTarget, filepath.Join(cfgBase, "seismo")); err != nil {
			t.Fatal(err)
		}

		st := NewStore("")
		rec := NewMCPRecorder(st)
		if err := st.SetEnabled(true); err == nil {
			t.Fatal("SetEnabled must reject symlink default parent seismo dir")
		}
		if err := st.RecordCLI(CallInput{Tool: "triage", OK: true}); err == nil {
			t.Fatal("RecordCLI must reject symlink default parent seismo dir")
		}
		if err := rec.Record(CallInput{Tool: "triage", OK: true}); err == nil {
			t.Fatal("MCPRecorder.Record must reject symlink default parent seismo dir")
		}
		if _, err := st.Status(); err == nil {
			t.Fatal("Status must reject symlink default parent seismo dir")
		}
		if _, err := st.Summary(); err == nil {
			t.Fatal("Summary must reject symlink default parent seismo dir")
		}
		if _, err := st.Clear(); err == nil {
			t.Fatal("Clear must reject symlink default parent seismo dir")
		}
		entries, err := os.ReadDir(realTarget)
		if err != nil || len(entries) != 0 {
			t.Fatalf("symlink target was modified: entries=%d err=%v", len(entries), err)
		}
	})

	t.Run("reject symlink settings and session file", func(t *testing.T) {
		clearOptOutEnv(t)
		base := t.TempDir()
		decoy := filepath.Join(base, "decoy.txt")
		if err := os.WriteFile(decoy, []byte("untouched"), 0o600); err != nil {
			t.Fatal(err)
		}
		cfgDir := filepath.Join(base, "cfg")
		aDir := filepath.Join(cfgDir, "analytics")
		sDir := filepath.Join(aDir, sessionsDirName)
		if err := os.MkdirAll(sDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(decoy, filepath.Join(aDir, settingsFileName)); err != nil {
			t.Fatal(err)
		}

		st := NewStore(cfgDir)
		if err := st.SetEnabled(false); err == nil {
			t.Fatal("SetEnabled must reject symlink settings.json")
		}
		if err := st.RecordCLI(CallInput{Tool: "triage", OK: true}); err == nil {
			t.Fatal("RecordCLI must reject symlink settings.json")
		}
		got, err := os.ReadFile(decoy)
		if err != nil || string(got) != "untouched" {
			t.Fatalf("symlink target was modified: %q err=%v", string(got), err)
		}

		// Replace settings.json symlink with normal file, add symlink inside sessions/.
		if err := os.Remove(filepath.Join(aDir, settingsFileName)); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(decoy, filepath.Join(sDir, "0123456789abcdef.json")); err != nil {
			t.Fatal(err)
		}
		if _, err := st.Summary(); err == nil {
			t.Fatal("Summary must reject symlink session file")
		}
		if _, err := st.Clear(); err == nil {
			t.Fatal("Clear must reject symlink session file")
		}
		got, err = os.ReadFile(decoy)
		if err != nil || string(got) != "untouched" {
			t.Fatalf("symlink target in sessions/ was modified: %q err=%v", string(got), err)
		}
	})
}

func TestPruningBeyondMaxStoredSessionsAndExportCap(t *testing.T) {
	st, now := newTestStore(t, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	rec := NewMCPRecorder(st)

	const total = MaxStoredSessions + 15
	for i := 0; i < total; i++ {
		*now = now.Add(time.Hour)
		rec.ResetSession()
		if err := rec.Record(CallInput{
			Tool:       KnownTools[i%len(KnownTools)],
			TargetKey:  fmt.Sprintf("trace-%d", i),
			DurationMs: int64(i + 1),
			OK:         true,
			SourceKind: "file",
		}); err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
	}

	entries, err := os.ReadDir(filepath.Join(st.dir, sessionsDirName))
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != MaxStoredSessions {
		t.Fatalf("expected %d stored sessions after pruning, got %d", MaxStoredSessions, len(entries))
	}

	sum, err := st.Summary()
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if sum.TotalSessions != MaxStoredSessions {
		t.Fatalf("expected TotalSessions=%d, got %d", MaxStoredSessions, sum.TotalSessions)
	}
	if len(sum.Sessions) != MaxExportSessions {
		t.Fatalf("expected exported Sessions capped at %d, got %d", MaxExportSessions, len(sum.Sessions))
	}
	if len(sum.ShareURL) > maxShareURLLen {
		t.Fatalf("ShareURL len=%d exceeds %d", len(sum.ShareURL), maxShareURLLen)
	}
}

func TestSummaryAggregationAllToolsAndShareURLCap(t *testing.T) {
	st, now := newTestStore(t, time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC))
	rec := NewMCPRecorder(st)

	// Session 1: triage -> hotspots -> slice (with one error on slice)
	if err := rec.Record(CallInput{Tool: "triage", TargetKey: "t1", DurationMs: 100, OK: true, SourceKind: "file"}); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(5 * time.Second)
	if err := rec.Record(CallInput{Tool: "hotspots", TargetKey: "t1", DurationMs: 200, OK: true, SourceKind: "file"}); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(5 * time.Second)
	if err := rec.Record(CallInput{Tool: "slice", TargetKey: "t1", DurationMs: 300, OK: false, ErrorKind: "not_found", SourceKind: "file"}); err != nil {
		t.Fatal(err)
	}

	// Session 2 (CLI): triage -> hotspots
	*now = now.Add(time.Minute)
	if err := st.RecordCLI(CallInput{Tool: "triage", TargetKey: "t2", DurationMs: 50, OK: true, SourceKind: "langfuse"}); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(5 * time.Second)
	if err := st.RecordCLI(CallInput{Tool: "hotspots", TargetKey: "t2", DurationMs: 100, OK: true, SourceKind: "langfuse"}); err != nil {
		t.Fatal(err)
	}

	sum, err := st.Summary()
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if sum.Schema != SchemaVersion {
		t.Fatalf("schema = %q, want %q", sum.Schema, SchemaVersion)
	}
	if sum.TotalSessions != 2 || sum.MCPSessions != 1 || sum.CLISessions != 1 {
		t.Fatalf("unexpected session breakdown: %+v", sum)
	}
	if sum.TotalCalls != 5 || sum.AvgCallsPerSession != 2.5 {
		t.Fatalf("unexpected call totals: calls=%d avg=%v", sum.TotalCalls, sum.AvgCallsPerSession)
	}
	if len(sum.ByTool) != len(KnownTools) {
		t.Fatalf("ByTool len=%d, want %d", len(sum.ByTool), len(KnownTools))
	}
	for i, want := range KnownTools {
		if sum.ByTool[i].Tool != want {
			t.Fatalf("ByTool[%d].Tool = %q, want %q", i, sum.ByTool[i].Tool, want)
		}
	}
	if sum.ByTool[0].Calls != 2 || sum.ByTool[0].Sessions != 2 || sum.ByTool[0].SessionPct != 100 || sum.ByTool[0].AvgDurationMs != 75 {
		t.Fatalf("unexpected triage ToolStat: %+v", sum.ByTool[0])
	}
	// slice is index 8
	if sum.ByTool[8].Tool != "slice" || sum.ByTool[8].ErrorCount != 1 || sum.ByTool[8].SessionPct != 50 {
		t.Fatalf("unexpected slice ToolStat: %+v", sum.ByTool[8])
	}
	if len(sum.UnusedTools) != 7 {
		t.Fatalf("expected 7 unused tools, got %v", sum.UnusedTools)
	}
	if sum.EntryPoints["triage"] != 2 {
		t.Fatalf("expected triage entry_points=2, got %v", sum.EntryPoints)
	}
	if sum.SourceKinds["file"] != 3 || sum.SourceKinds["langfuse"] != 2 {
		t.Fatalf("unexpected source_kinds: %v", sum.SourceKinds)
	}
	if len(sum.TopTransitions) < 2 || sum.TopTransitions[0] != (TransitionStat{From: "triage", To: "hotspots", Count: 2}) {
		t.Fatalf("unexpected top transitions: %+v", sum.TopTransitions)
	}
	if len(sum.TopSequences) != 2 {
		t.Fatalf("unexpected top sequences: %+v", sum.TopSequences)
	}

	const wantPrefix = "https://github.com/Medhansh404/seismo/discussions/new?category=ideas&title="
	if !strings.HasPrefix(sum.ShareURL, wantPrefix) {
		t.Fatalf("ShareURL prefix mismatch: %s", sum.ShareURL)
	}
	if len(sum.ShareURL) > maxShareURLLen {
		t.Fatalf("ShareURL exceeds 6000 chars: %d", len(sum.ShareURL))
	}
	parsed, err := url.Parse(sum.ShareURL)
	if err != nil {
		t.Fatalf("invalid ShareURL: %v", err)
	}
	if parsed.Query().Get("category") != "ideas" || parsed.Query().Get("body") == "" {
		t.Fatalf("unexpected ShareURL query params: %v", parsed.Query())
	}

	// Verify truncation cap helper strictly enforces <= 6000 chars even on huge inputs.
	huge := strings.Repeat("a -> b | 日本語\n", 1000)
	fitted := fitQueryEscaped(huge, 200)
	if len(fitted) > 200 {
		t.Fatalf("fitQueryEscaped exceeded budget: %d > 200", len(fitted))
	}
	if _, err := url.QueryUnescape(fitted); err != nil {
		t.Fatalf("fitQueryEscaped produced invalid escaping: %v", err)
	}
}

func TestHelpersAllowlistsAndClassifyError(t *testing.T) {
	if got := NormalizeTool("  TRIAGE "); got != "triage" {
		t.Fatalf("NormalizeTool(TRIAGE) = %q", got)
	}
	if got := NormalizeTool("not_a_tool"); got != "" {
		t.Fatalf("NormalizeTool(not_a_tool) = %q, want empty", got)
	}

	sourceCases := []struct {
		backend string
		hasFile bool
		want    string
	}{
		{"", true, "file"},
		{"", false, "unknown"},
		{"LangFuse", false, "langfuse"},
		{"langfuse_ch", false, "langfuse-ch"},
		{"OTEL", false, "otlp"},
		{"https://evil.example/secret", true, "unknown"},
	}
	for _, tc := range sourceCases {
		if got := NormalizeSourceKind(tc.backend, tc.hasFile); got != tc.want {
			t.Errorf("NormalizeSourceKind(%q, %v) = %q, want %q", tc.backend, tc.hasFile, got, tc.want)
		}
	}

	errCases := []struct {
		err  error
		want string
	}{
		{nil, "none"},
		{os.ErrNotExist, "not_found"},
		{errors.New("span abc not found in trace"), "not_found"},
		{errors.New("span_id is required"), "bad_args"},
		{errors.New("invalid arguments: unexpected field"), "bad_args"},
		{context.DeadlineExceeded, "load_error"},
		{io.ErrUnexpectedEOF, "load_error"},
		{errors.New("fetch trace: HTTP status 502"), "load_error"},
		{errors.New("unexpected nil state"), "internal"},
	}
	for _, tc := range errCases {
		if got := ClassifyError(tc.err); got != tc.want {
			t.Errorf("ClassifyError(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}
