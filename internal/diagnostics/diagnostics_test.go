package diagnostics

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"
)

func TestScrubTextRedactsSecretsPathsAndURLs(t *testing.T) {
	openaiKey := "sk-" + "proj-" + strings.Repeat("a", 24)
	googleKey := "AI" + "za" + strings.Repeat("b", 35)
	awsKey := "AK" + "IA" + strings.Repeat("C", 16)
	jwtPart := "ey" + "J" + strings.Repeat("d", 10)
	jwtToken := jwtPart + "." + jwtPart + "." + strings.Repeat("e", 12)
	bearerTok := "tok_" + strings.Repeat("f", 16)
	urlUser := "svcuser"
	urlPass := "p4ss_" + strings.Repeat("z", 8)
	queryTok := "q_" + strings.Repeat("q", 12)

	tests := []struct {
		name        string
		input       string
		maxChars    int
		wantContain []string
		mustNotHave []string
	}{
		{
			name:        "api keys and bearer and jwt",
			input:       "key=" + openaiKey + " g=" + googleKey + " aws=" + awsKey + " Authorization: " + "Bearer " + bearerTok + " jwt=" + jwtToken,
			wantContain: []string{"[REDACTED_API_KEY]", "[REDACTED_GOOGLE_KEY]", "[REDACTED_AWS_KEY]", "Bearer [REDACTED_TOKEN]", "[REDACTED_JWT]"},
			mustNotHave: []string{openaiKey, googleKey, awsKey, bearerTok, jwtPart},
		},
		{
			name:        "email ssn credit card",
			input:       "owner=alice.ops@example.com ssn=123-45-6789 card=4111-1111-1111-1111",
			wantContain: []string{"[REDACTED_EMAIL]", "[REDACTED_SSN]", "[REDACTED_CARD]"},
			mustNotHave: []string{"alice.ops@example.com", "123-45-6789", "4111-1111-1111-1111"},
		},
		{
			name:        "macos linux windows home paths",
			input:       `open /Users/alice/Projects/app.go /home/bob/.config/seismo C:\Users\carol\AppData\seismo`,
			wantContain: []string{"~/Projects/app.go", "~/.config/seismo", `~\AppData\seismo`},
			mustNotHave: []string{"/Users/alice/", "/home/bob/", `C:\Users\carol\`, "alice", "bob", "carol"},
		},
		{
			name:        "url credentials and query strings",
			input:       "GET https://" + urlUser + ":" + urlPass + "@api.langfuse.internal:3000/api/traces?token=" + queryTok + "&limit=50 failed for /api/v1/span?secret=" + queryTok,
			wantContain: []string{"https://api.langfuse.internal:3000/api/traces", "/api/v1/span"},
			mustNotHave: []string{urlUser, urlPass, queryTok, "token=", "secret="},
		},
		{
			name: "url credentials with at-sign in username and password",
			input: "failed https://alice@corp.example:" + urlPass + "@api.example.com/v1 " +
				"postgres://admin:p@" + urlPass + "!@db.internal:5432/seismo " +
				"https://alice@corp.example:" + urlPass + "@10.0.0.5:8123/query?user=bob@example.com " +
				"notify carol@example.com",
			wantContain: []string{
				"https://api.example.com/v1",
				"postgres://db.internal:5432/seismo",
				"https://10.0.0.5:8123/query",
				"[REDACTED_EMAIL]",
			},
			mustNotHave: []string{"alice", "corp.example", urlPass, "admin", "bob@example.com", "carol@example.com"},
		},
		{
			name:        "default truncation at 512 chars",
			input:       strings.Repeat("x", 700),
			maxChars:    0,
			wantContain: []string{"..."},
		},
		{
			name:        "utf8 safe truncation",
			input:       strings.Repeat("é", 40),
			maxChars:    10,
			wantContain: []string{"..."},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ScrubText(tc.input, tc.maxChars)
			if !utf8.ValidString(got) {
				t.Fatalf("ScrubText produced invalid UTF-8: %q", got)
			}
			limit := tc.maxChars
			if limit <= 0 {
				limit = 512
			}
			if utf8.RuneCountInString(got) > limit {
				t.Fatalf("ScrubText rune count = %d, want <= %d", utf8.RuneCountInString(got), limit)
			}
			for _, want := range tc.wantContain {
				if !strings.Contains(got, want) {
					t.Fatalf("ScrubText(%q) = %q, missing %q", tc.input, got, want)
				}
			}
			for _, bad := range tc.mustNotHave {
				if strings.Contains(got, bad) {
					t.Fatalf("ScrubText(%q) = %q, still contains %q", tc.input, got, bad)
				}
			}
			// Verify scrubbing is idempotent.
			again := ScrubText(got, tc.maxChars)
			if again != got {
				t.Fatalf("ScrubText not idempotent:\nfirst:  %q\nsecond: %q", got, again)
			}
		})
	}
}

func TestScrubStackPreservesProjectAndStdlibAndCapsSize(t *testing.T) {
	secretTok := "sk-" + "proj-" + strings.Repeat("k", 24)
	var sb strings.Builder
	sb.WriteString("goroutine 1 [running]:\n")
	sb.WriteString("runtime/debug.Stack()\n")
	sb.WriteString("\t/usr/local/go/src/runtime/debug/stack.go:26 +0x5e\n")
	sb.WriteString("github.com/Medhansh404/seismo/internal/cli.run(0x140001)\n")
	sb.WriteString("\t/Users/alice/Projects/Telemetry/internal/cli/cli.go:142 +0x120\n")
	sb.WriteString("github.com/Medhansh404/seismo/cmd/seismo.main()\n")
	sb.WriteString("\t/home/bob/go/src/github.com/Medhansh404/seismo/cmd/seismo/main.go:24 +0x34\n")
	sb.WriteString("main.helper(" + secretTok + ")\n")
	sb.WriteString("\t/Users/alice/private-work/secret_helper.go:9 +0x10\n")
	for i := 0; i < 30; i++ {
		sb.WriteString("github.com/Medhansh404/seismo/internal/profiler.frame()\n")
		sb.WriteString("\t/Users/alice/Projects/Telemetry/internal/profiler/p.go:10 +0x10\n")
	}

	got := ScrubStack([]byte(sb.String()))
	if len(got) > maxStackBytes {
		t.Fatalf("ScrubStack byte len = %d, want <= %d", len(got), maxStackBytes)
	}
	for _, mustContain := range []string{
		"runtime/debug.Stack()",
		"runtime/debug/stack.go:26",
		"github.com/Medhansh404/seismo/internal/cli.run",
		"github.com/Medhansh404/seismo/internal/cli/cli.go:142",
		"github.com/Medhansh404/seismo/cmd/seismo/main.go:24",
		"[REDACTED_API_KEY]",
		"secret_helper.go:9",
		"... (truncated)",
	} {
		if !strings.Contains(got, mustContain) {
			t.Fatalf("ScrubStack output missing %q:\n%s", mustContain, got)
		}
	}
	for _, mustNotHave := range []string{
		"/Users/alice",
		"/home/bob",
		"/usr/local/go/src/",
		"private-work",
		secretTok,
	} {
		if strings.Contains(got, mustNotHave) {
			t.Fatalf("ScrubStack output leaked %q:\n%s", mustNotHave, got)
		}
	}

	// Count Go file lines to confirm frame limit (<= 20).
	fileLines := 0
	for _, line := range strings.Split(got, "\n") {
		if strings.HasPrefix(line, "\t") {
			fileLines++
		}
	}
	if fileLines > maxStackFrames {
		t.Fatalf("ScrubStack kept %d frames, want <= %d", fileLines, maxStackFrames)
	}

	// Verify byte cap on very long lines.
	huge := "Error: " + strings.Repeat("a", 6000) + "\n    at render (http://127.0.0.1:4319/app.js?token=secret:10:2)"
	capped := ScrubStack([]byte(huge))
	if len(capped) > maxStackBytes {
		t.Fatalf("ScrubStack huge byte len = %d, want <= %d", len(capped), maxStackBytes)
	}
	if !utf8.ValidString(capped) {
		t.Fatalf("ScrubStack produced invalid UTF-8")
	}
	if strings.Contains(capped, "token=secret") {
		t.Fatalf("ScrubStack leaked query token")
	}
}

func TestSpanCountBucketAndCurrentEnv(t *testing.T) {
	cases := []struct {
		n    int
		want string
	}{
		{-5, "0"},
		{0, "0"},
		{1, "1-100"},
		{100, "1-100"},
		{101, "101-1k"},
		{1000, "101-1k"},
		{1001, "1k-10k"},
		{10000, "1k-10k"},
		{10001, "10k-50k"},
		{50000, "10k-50k"},
		{50001, "50k+"},
	}
	for _, tc := range cases {
		if got := SpanCountBucket(tc.n); got != tc.want {
			t.Fatalf("SpanCountBucket(%d) = %q, want %q", tc.n, got, tc.want)
		}
	}

	env := CurrentEnv()
	if env.OS != runtime.GOOS || env.Arch != runtime.GOARCH {
		t.Fatalf("CurrentEnv OS/Arch = %s/%s, want %s/%s", env.OS, env.Arch, runtime.GOOS, runtime.GOARCH)
	}
	if env.GoVersion == "" || env.Version == "" {
		t.Fatalf("CurrentEnv missing GoVersion or Version: %+v", env)
	}
}

func TestRingBufferBoundsScrubbingAndConcurrency(t *testing.T) {
	rb := NewRingBuffer(3)
	secret := "sk-" + "proj-" + strings.Repeat("m", 24)

	for i := 0; i < 5; i++ {
		added := rb.Add(Event{
			Surface:    "ui-server",
			Kind:       "http_5xx",
			RouteOrCmd: "/api/traces?token=secret_" + string(rune('a'+i)),
			Message:    "boom /Users/alice/file.go " + secret + " idx=" + string(rune('0'+i)),
			Stack:      "goroutine 1 [running]:\nmain.fn()\n\t/Users/alice/Projects/Telemetry/internal/server/s.go:10",
		})
		if added.ID == "" || added.Timestamp == "" {
			t.Fatalf("expected auto-assigned ID and Timestamp, got %+v", added)
		}
		if strings.Contains(added.Message, secret) || strings.Contains(added.Message, "/Users/alice") {
			t.Fatalf("RingBuffer.Add did not scrub message: %q", added.Message)
		}
		if strings.Contains(added.RouteOrCmd, "token=") {
			t.Fatalf("RingBuffer.Add did not scrub route query: %q", added.RouteOrCmd)
		}
		if strings.Contains(added.Stack, "/Users/alice") {
			t.Fatalf("RingBuffer.Add did not scrub stack: %q", added.Stack)
		}
	}

	got := rb.List()
	if len(got) != 3 {
		t.Fatalf("List() len = %d, want 3", len(got))
	}
	for i, wantIdx := range []string{"idx=2", "idx=3", "idx=4"} {
		if !strings.Contains(got[i].Message, wantIdx) {
			t.Fatalf("List()[%d].Message = %q, want %q", i, got[i].Message, wantIdx)
		}
	}

	rb.Clear()
	if len(rb.List()) != 0 {
		t.Fatalf("expected empty ring after Clear(), got %d", len(rb.List()))
	}

	// Concurrency test under -race.
	rbRace := NewRingBuffer(0)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				rbRace.Add(Event{
					Surface: "mcp",
					Kind:    "api_error",
					Message: "concurrent /home/bob/data " + secret,
				})
				_ = rbRace.List()
			}
		}()
	}
	wg.Wait()
	if list := rbRace.List(); len(list) != DefaultRingCapacity {
		t.Fatalf("concurrent ring len = %d, want %d", len(list), DefaultRingCapacity)
	}
}

func TestCrashPersistencePermissionsPruningAndClear(t *testing.T) {
	cfgDir := t.TempDir()
	secret := "AK" + "IA" + strings.Repeat("Z", 16)

	var lastRep *CrashReport
	var lastPath string
	for i := 0; i < MaxCrashFiles+5; i++ {
		rep, path, err := SaveCrash(
			cfgDir,
			"cli",
			"seismo triage /Users/alice/trace.json?token=abc",
			"panic with "+secret+" #"+string(rune('A'+i)),
			[]byte("goroutine 1 [running]:\nmain.run()\n\t/Users/alice/Projects/Telemetry/cmd/seismo/main.go:12 +0x10"),
		)
		if err != nil {
			t.Fatalf("SaveCrash #%d: %v", i, err)
		}
		lastRep = rep
		lastPath = path
	}

	crashDir, err := ResolveCrashDir(cfgDir)
	if err != nil {
		t.Fatalf("ResolveCrashDir: %v", err)
	}
	dirInfo, err := os.Lstat(crashDir)
	if err != nil {
		t.Fatalf("Lstat crashDir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("crash dir perm = %o, want 0700", perm)
	}
	fileInfo, err := os.Lstat(lastPath)
	if err != nil {
		t.Fatalf("Lstat crash file: %v", err)
	}
	if perm := fileInfo.Mode().Perm(); perm != 0o600 {
		t.Fatalf("crash file perm = %o, want 0600", perm)
	}

	raw, err := os.ReadFile(lastPath)
	if err != nil {
		t.Fatalf("ReadFile crash: %v", err)
	}
	if strings.Contains(string(raw), secret) || strings.Contains(string(raw), "/Users/alice") || strings.Contains(string(raw), "token=abc") {
		t.Fatalf("crash file leaked sensitive data:\n%s", string(raw))
	}

	latest, count, err := LatestCrash(cfgDir)
	if err != nil {
		t.Fatalf("LatestCrash: %v", err)
	}
	if count != MaxCrashFiles {
		t.Fatalf("LatestCrash count = %d, want %d (pruned)", count, MaxCrashFiles)
	}
	if latest == nil || latest.ID != lastRep.ID {
		t.Fatalf("LatestCrash ID = %v, want %s", latest, lastRep.ID)
	}

	// Write a corrupt newer crash file and confirm LatestCrash falls back to newest valid crash.
	corruptPath := filepath.Join(crashDir, "crash-9999999999999999999-corrupt.json")
	if err := os.WriteFile(corruptPath, []byte("{not-json"), 0o600); err != nil {
		t.Fatalf("write corrupt file: %v", err)
	}
	latestValid, countWithCorrupt, err := LatestCrash(cfgDir)
	if err != nil {
		t.Fatalf("LatestCrash with corrupt: %v", err)
	}
	if latestValid == nil || latestValid.ID != lastRep.ID {
		t.Fatalf("LatestCrash skipped corrupt failed: got %+v, want %s", latestValid, lastRep.ID)
	}
	if countWithCorrupt != MaxCrashFiles+1 {
		t.Fatalf("count with corrupt = %d, want %d", countWithCorrupt, MaxCrashFiles+1)
	}

	removed, err := ClearCrashes(cfgDir)
	if err != nil {
		t.Fatalf("ClearCrashes: %v", err)
	}
	if removed != MaxCrashFiles+1 {
		t.Fatalf("ClearCrashes removed = %d, want %d", removed, MaxCrashFiles+1)
	}
	afterClear, afterCount, err := LatestCrash(cfgDir)
	if err != nil {
		t.Fatalf("LatestCrash after clear: %v", err)
	}
	if afterClear != nil || afterCount != 0 {
		t.Fatalf("expected no crashes after clear, got %+v count=%d", afterClear, afterCount)
	}
}

func TestSymlinkRejection(t *testing.T) {
	// 1. Symlink crashes directory.
	base := t.TempDir()
	realTarget := t.TempDir()
	if err := os.Symlink(realTarget, filepath.Join(base, "crashes")); err != nil {
		t.Skipf("symlinks unsupported: %v", err)
	}
	if _, _, err := SaveCrash(base, "cli", "triage", "boom", nil); err == nil {
		t.Fatalf("SaveCrash succeeded on symlinked crashes dir")
	}
	if _, _, err := LatestCrash(base); err == nil {
		t.Fatalf("LatestCrash succeeded on symlinked crashes dir")
	}
	if _, err := ClearCrashes(base); err == nil {
		t.Fatalf("ClearCrashes succeeded on symlinked crashes dir")
	}

	// 2. Symlink parent configDir.
	parentLink := filepath.Join(t.TempDir(), "cfg-link")
	if err := os.Symlink(realTarget, parentLink); err != nil {
		t.Fatalf("symlink parent: %v", err)
	}
	if _, _, err := SaveCrash(parentLink, "cli", "triage", "boom", nil); err == nil {
		t.Fatalf("SaveCrash succeeded on symlinked parent configDir")
	}

	// 3. Symlink file inside crashes dir is rejected by writeFileAtomic and ignored by LatestCrash/ClearCrashes.
	cfgDir := t.TempDir()
	crashDir, err := ResolveCrashDir(cfgDir)
	if err != nil {
		t.Fatalf("ResolveCrashDir: %v", err)
	}
	if err := os.MkdirAll(crashDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	outsideFile := filepath.Join(t.TempDir(), "outside.json")
	outsideReport := CrashReport{
		Schema:    SchemaVersion,
		ID:        "outside-id",
		Timestamp: "2026-12-24T00:00:00Z",
		Surface:   "cli",
		Message:   "outside secret",
	}
	outsideBytes, _ := json.Marshal(outsideReport)
	if err := os.WriteFile(outsideFile, outsideBytes, 0o600); err != nil {
		t.Fatalf("write outside file: %v", err)
	}
	symlinkCrash := filepath.Join(crashDir, "crash-9999999999999999999-evil.json")
	if err := os.Symlink(outsideFile, symlinkCrash); err != nil {
		t.Fatalf("symlink file: %v", err)
	}

	if err := writeFileAtomic(crashDir, symlinkCrash, []byte("{}")); err == nil {
		t.Fatalf("writeFileAtomic succeeded on symlink target")
	}
	rep, cnt, err := LatestCrash(cfgDir)
	if err != nil {
		t.Fatalf("LatestCrash with symlink file: %v", err)
	}
	if rep != nil || cnt != 0 {
		t.Fatalf("LatestCrash followed symlink file: rep=%+v cnt=%d", rep, cnt)
	}
	removed, err := ClearCrashes(cfgDir)
	if err != nil {
		t.Fatalf("ClearCrashes with symlink file: %v", err)
	}
	if removed != 0 {
		t.Fatalf("ClearCrashes removed symlink file: removed=%d", removed)
	}
	if _, err := os.Stat(outsideFile); err != nil {
		t.Fatalf("outside target file was modified or removed: %v", err)
	}
}

func TestBuildBundleMarkdownAndGitHubIssueURLCap(t *testing.T) {
	email := "dev.user@example.com"
	env := BuildEnv{
		Version:   "0.2.0",
		Commit:    "abc1234",
		BuildDate: "2026-12-24",
		GoVersion: "go1.25.0",
		OS:        "darwin",
		Arch:      "arm64",
	}

	// Empty events slice must serialize as [] (non-nil).
	emptyBundle := BuildBundle(env, nil, nil, 0, "Contact "+email+" at /Users/alice/app")
	if emptyBundle.Events == nil {
		t.Fatalf("expected non-nil empty Events slice")
	}
	if strings.Contains(emptyBundle.UserNote, email) || strings.Contains(emptyBundle.UserNote, "/Users/alice") {
		t.Fatalf("UserNote was not scrubbed: %q", emptyBundle.UserNote)
	}

	// Huge bundle to verify <= 6000 char GitHub issue URL cap.
	events := make([]Event, 0, 30)
	for i := 0; i < 30; i++ {
		events = append(events, Event{
			ID:         "ev",
			Timestamp:  "2026-12-24T12:00:00Z",
			Surface:    "ui-client",
			Kind:       "js_error",
			RouteOrCmd: "/api/traces?token=secret",
			Message:    strings.Repeat("crash detail with unicode 🚀 and spaces ", 12),
			Stack:      "TypeError: bad\n    at fn (/Users/alice/Projects/Telemetry/internal/server/web/app.js:10:5)",
			Context: EventContext{
				BackendKind:     "langfuse",
				SpanCountBucket: "1k-10k",
				Partial:         true,
				ActiveTab:       "timeline",
				HTTPStatus:      500,
			},
		})
	}
	crash := &CrashReport{
		Schema:    SchemaVersion,
		ID:        "c1",
		Timestamp: "2026-12-24T12:01:00Z",
		Surface:   "cli",
		Command:   "seismo profile /Users/alice/trace.json",
		Message:   "nil pointer dereference",
		Stack:     "goroutine 1 [running]:\nmain.run()\n\t/Users/alice/Projects/Telemetry/cmd/seismo/main.go:22 +0x10",
		Env:       env,
	}

	bundle := BuildBundle(env, events, crash, 3, "Reproduced after switching tabs")
	if len(bundle.GitHubIssueURL) > maxGitHubIssueURLLen {
		t.Fatalf("GitHubIssueURL length = %d, want <= %d", len(bundle.GitHubIssueURL), maxGitHubIssueURLLen)
	}
	if !strings.HasPrefix(bundle.GitHubIssueURL, RepoURL+"/issues/new?template=bug_report.md&labels=bug&title=") {
		t.Fatalf("GitHubIssueURL has unexpected prefix: %s", bundle.GitHubIssueURL[:min(len(bundle.GitHubIssueURL), 120)])
	}
	parsed, err := url.Parse(bundle.GitHubIssueURL)
	if err != nil {
		t.Fatalf("url.Parse(GitHubIssueURL): %v", err)
	}
	q := parsed.Query()
	if q.Get("template") != "bug_report.md" || q.Get("labels") != "bug" {
		t.Fatalf("unexpected query params: template=%q labels=%q", q.Get("template"), q.Get("labels"))
	}
	if !strings.HasPrefix(q.Get("title"), "bug: ") {
		t.Fatalf("unexpected issue title: %q", q.Get("title"))
	}
	if !strings.Contains(q.Get("body"), "## Environment") || !strings.Contains(q.Get("body"), "Truncated to fit GitHub URL limit") {
		t.Fatalf("unexpected truncated issue body: %q", q.Get("body"))
	}
	if strings.Contains(bundle.GitHubIssueURL, "alice") || strings.Contains(bundle.GitHubIssueURL, "token=secret") {
		t.Fatalf("GitHubIssueURL leaked sensitive data")
	}

	md := FormatMarkdown(bundle)
	for _, section := range []string{"## Summary", "## Environment", "## Latest Crash", "## Recent Diagnostics Events", "backend=langfuse", "spans=1k-10k", "partial=true", "tab=timeline", "http=500"} {
		if !strings.Contains(md, section) {
			t.Fatalf("FormatMarkdown missing %q", section)
		}
	}

	// Mutating caller slice must not mutate bundle.Events.
	events[0].Message = "mutated"
	if bundle.Events[0].Message == "mutated" {
		t.Fatalf("BuildBundle did not defensively copy events slice")
	}
}

func TestResolveCrashDirDefault(t *testing.T) {
	dir, err := ResolveCrashDir("")
	if err != nil {
		t.Fatalf("ResolveCrashDir empty: %v", err)
	}
	wantSuffix := filepath.Join("seismo", "crashes")
	if !strings.HasSuffix(dir, wantSuffix) {
		t.Fatalf("ResolveCrashDir(\"\") = %q, want suffix %q", dir, wantSuffix)
	}
}
