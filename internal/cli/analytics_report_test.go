package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Medhansh404/seismo/internal/analytics"
	"github.com/Medhansh404/seismo/internal/diagnostics"
)

func withTempCLIAnalytics(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	prev := cliAnalyticsStore
	cliAnalyticsStore = func() *analytics.Store {
		return analytics.NewStore(dir)
	}
	t.Cleanup(func() { cliAnalyticsStore = prev })
	return dir
}

func withTempCLIDiag(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	prev := cliDiagConfigDir
	cliDiagConfigDir = func() string {
		return dir
	}
	t.Cleanup(func() { cliDiagConfigDir = prev })
	return dir
}

func TestAnalyticsLifecycleAndEndToEndRecording(t *testing.T) {
	cfgDir := withTempCLIAnalytics(t)
	t.Setenv("DO_NOT_TRACK", "")
	t.Setenv("SEISMO_NO_ANALYTICS", "")

	// Help variants.
	for _, args := range [][]string{{"analytics", "help"}, {"analytics", "-h"}, {"analytics", "--help"}} {
		var stdout, stderr bytes.Buffer
		if code := Run(args, &stdout, &stderr); code != 0 {
			t.Fatalf("args=%v exit=%d stderr=%q", args, code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "seismo analytics") {
			t.Fatalf("args=%v missing usage in %q", args, stdout.String())
		}
	}

	// Default status is enabled with zero sessions.
	var stdout, stderr bytes.Buffer
	if code := Run([]string{"analytics", "status", "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("status --json exit=%d stderr=%q", code, stderr.String())
	}
	var st analytics.Status
	if err := json.Unmarshal(stdout.Bytes(), &st); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if !st.Enabled || st.SessionCount != 0 || st.TotalCalls != 0 {
		t.Fatalf("unexpected initial status: %+v", st)
	}

	// Human status output.
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"analytics", "status"}, &stdout, &stderr); code != 0 {
		t.Fatalf("status exit=%d stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "Analytics: enabled") {
		t.Fatalf("unexpected status output: %q", stdout.String())
	}

	// Disable blocks recording.
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"analytics", "disable"}, &stdout, &stderr); code != 0 {
		t.Fatalf("disable exit=%d stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "disabled") {
		t.Fatalf("unexpected disable output: %q", stdout.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"triage", "--file", filepath.Clean(multidayFixture)}, &stdout, &stderr); code != 0 {
		t.Fatalf("triage while disabled exit=%d stderr=%q", code, stderr.String())
	}
	if _, err := os.Stat(filepath.Join(cfgDir, "analytics", "sessions")); !os.IsNotExist(err) {
		t.Fatalf("expected no sessions dir when disabled, got err=%v", err)
	}

	// Re-enable and record analytical verbs end-to-end.
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"analytics", "enable", "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("enable exit=%d stderr=%q", code, stderr.String())
	}
	if err := json.Unmarshal(stdout.Bytes(), &st); err != nil || !st.Enabled {
		t.Fatalf("expected enabled status after enable, got st=%+v err=%v", st, err)
	}

	tracePath := filepath.Clean(multidayFixture)
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"triage", "--file", tracePath}, &stdout, &stderr); code != 0 {
		t.Fatalf("triage exit=%d stderr=%q", code, stderr.String())
	}

	// Verify triage=1 and zero trace path leakage.
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"analytics", "show", "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("show --json exit=%d stderr=%q", code, stderr.String())
	}
	rawSummary := stdout.String()
	if strings.Contains(rawSummary, "multiday_agent.jsonl") || strings.Contains(rawSummary, "testdata") {
		t.Fatalf("analytics summary leaked trace path: %s", rawSummary)
	}
	var sum analytics.Summary
	if err := json.Unmarshal(stdout.Bytes(), &sum); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if sum.TotalSessions != 1 || sum.CLISessions != 1 || sum.TotalCalls != 1 {
		t.Fatalf("unexpected summary counts: %+v", sum)
	}
	var triageCalls int
	for _, ts := range sum.ByTool {
		if ts.Tool == "triage" {
			triageCalls = ts.Calls
		}
	}
	if triageCalls != 1 {
		t.Fatalf("triage calls = %d, want 1", triageCalls)
	}

	// Run a second verb to populate transitions/sequences for human show output.
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"hotspots", "--file", tracePath, "--by", "tokens"}, &stdout, &stderr); code != 0 {
		t.Fatalf("hotspots exit=%d stderr=%q", code, stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"analytics", "show"}, &stdout, &stderr); code != 0 {
		t.Fatalf("show human exit=%d stderr=%q", code, stderr.String())
	}
	humanShow := stdout.String()
	for _, want := range []string{"Sessions: 1", "TOOL", "triage", "hotspots", "Unused tools:", "triage -> hotspots"} {
		if !strings.Contains(humanShow, want) {
			t.Fatalf("human show missing %q:\n%s", want, humanShow)
		}
	}

	// Export to stdout is pure JSON.
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"analytics", "export"}, &stdout, &stderr); code != 0 {
		t.Fatalf("export stdout exit=%d stderr=%q", code, stderr.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("expected empty stderr on export to stdout, got %q", stderr.String())
	}
	var exported analytics.Summary
	if err := json.Unmarshal(stdout.Bytes(), &exported); err != nil {
		t.Fatalf("export stdout was not pure JSON: %v\nraw=%s", err, stdout.String())
	}
	if exported.TotalCalls != 2 || exported.ShareURL == "" {
		t.Fatalf("unexpected exported summary: calls=%d share_url=%q", exported.TotalCalls, exported.ShareURL)
	}

	// Export to file writes 0600 JSON and prints Share URL to stderr.
	exportPath := filepath.Join(t.TempDir(), "analytics.json")
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"analytics", "export", "--out", exportPath}, &stdout, &stderr); code != 0 {
		t.Fatalf("export --out exit=%d stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "Share URL:") {
		t.Fatalf("expected Share URL on stderr, got %q", stderr.String())
	}
	info, err := os.Stat(exportPath)
	if err != nil {
		t.Fatalf("stat export file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("export file perm = %o, want 0600", perm)
	}
	fileData, err := os.ReadFile(exportPath)
	if err != nil {
		t.Fatalf("read export file: %v", err)
	}
	if err := json.Unmarshal(fileData, &exported); err != nil {
		t.Fatalf("decode exported file: %v", err)
	}

	// Export refuses symlink target.
	realTarget := filepath.Join(t.TempDir(), "real.json")
	if err := os.WriteFile(realTarget, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write real target: %v", err)
	}
	linkPath := filepath.Join(t.TempDir(), "link.json")
	if err := os.Symlink(realTarget, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"analytics", "export", "--out", linkPath}, &stdout, &stderr); code == 0 {
		t.Fatalf("expected export to reject symlink target")
	}

	// Clear removes recorded sessions.
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"analytics", "clear", "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("clear --json exit=%d stderr=%q", code, stderr.String())
	}
	var clearRes map[string]int
	if err := json.Unmarshal(stdout.Bytes(), &clearRes); err != nil || clearRes["removed"] != 1 {
		t.Fatalf("unexpected clear result: %v err=%v", clearRes, err)
	}
}

func TestAnalyticsDoNotTrackZeroWrite(t *testing.T) {
	cfgDir := withTempCLIAnalytics(t)
	t.Setenv("DO_NOT_TRACK", "1")
	t.Setenv("SEISMO_NO_ANALYTICS", "")

	var stdout, stderr bytes.Buffer
	if code := Run([]string{"analytics", "status", "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("status exit=%d stderr=%q", code, stderr.String())
	}
	var st analytics.Status
	if err := json.Unmarshal(stdout.Bytes(), &st); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if st.Enabled || !st.EnvDisabled || st.EnvReason != "DO_NOT_TRACK" {
		t.Fatalf("unexpected status under DO_NOT_TRACK: %+v", st)
	}

	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"triage", "--file", filepath.Clean(multidayFixture)}, &stdout, &stderr); code != 0 {
		t.Fatalf("triage exit=%d stderr=%q", code, stderr.String())
	}
	if _, err := os.Stat(filepath.Join(cfgDir, "analytics")); !os.IsNotExist(err) {
		t.Fatalf("DO_NOT_TRACK=1 must not create analytics dir, got err=%v", err)
	}
}

func TestReportSubcommandLifecycleAndScrubbing(t *testing.T) {
	cfgDir := withTempCLIDiag(t)

	// Help variants.
	for _, args := range [][]string{{"report", "help"}, {"report", "-h"}, {"report", "--help"}} {
		var stdout, stderr bytes.Buffer
		if code := Run(args, &stdout, &stderr); code != 0 {
			t.Fatalf("args=%v exit=%d stderr=%q", args, code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "seismo report") {
			t.Fatalf("args=%v missing usage in %q", args, stdout.String())
		}
	}

	// --last-crash with no crashes exits 0 cleanly.
	var stdout, stderr bytes.Buffer
	if code := Run([]string{"report", "--last-crash"}, &stdout, &stderr); code != 0 {
		t.Fatalf("report --last-crash exit=%d stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "No crash reports found.") {
		t.Fatalf("unexpected output: %q", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"report", "--last-crash", "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("report --last-crash --json exit=%d stderr=%q", code, stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != "null" {
		t.Fatalf("expected null JSON, got %q", stdout.String())
	}

	// Construct synthetic secret dynamically at runtime.
	synthSecret := "sk" + "-proj-" + "SyntheticTestToken1234567890"
	homePath := "/Users/alice/workspace/seismo/internal/cli/cli.go:42"
	stack := []byte("goroutine 1 [running]:\ngithub.com/Medhansh404/seismo/internal/cli.runTriage()\n\t" + homePath + " +0x1a\n")
	if _, _, err := diagnostics.SaveCrash(cfgDir, "cli", "triage", "boom "+synthSecret+" at "+homePath, stack); err != nil {
		t.Fatalf("SaveCrash: %v", err)
	}

	// Default human output includes markdown + GitHub URL and scrubs secrets/paths.
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"report"}, &stdout, &stderr); code != 0 {
		t.Fatalf("report exit=%d stderr=%q", code, stderr.String())
	}
	human := stdout.String()
	if !strings.Contains(human, "## Latest Crash") || !strings.Contains(human, "GitHub Issue URL: https://github.com/Medhansh404/seismo/issues/new") {
		t.Fatalf("human report missing expected sections:\n%s", human)
	}
	if strings.Contains(human, synthSecret) || strings.Contains(human, "/Users/alice/") {
		t.Fatalf("human report leaked secret or home path:\n%s", human)
	}

	// --json --last-crash --note scrubs note and populates LatestCrash + URL.
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"report", "--last-crash", "--json", "--note", "repro " + synthSecret}, &stdout, &stderr); code != 0 {
		t.Fatalf("report --json exit=%d stderr=%q", code, stderr.String())
	}
	rawJSON := stdout.String()
	if strings.Contains(rawJSON, synthSecret) || strings.Contains(rawJSON, "/Users/alice/") {
		t.Fatalf("json report leaked secret or home path:\n%s", rawJSON)
	}
	var bundle diagnostics.ReportBundle
	if err := json.Unmarshal(stdout.Bytes(), &bundle); err != nil {
		t.Fatalf("decode report bundle: %v", err)
	}
	if bundle.LatestCrash == nil || bundle.CrashCount != 1 || bundle.GitHubIssueURL == "" {
		t.Fatalf("unexpected bundle: %+v", bundle)
	}

	// --out writes 0600 JSON and prints confirmation + GitHub Issue URL.
	outPath := filepath.Join(t.TempDir(), "report.json")
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"report", "--out", outPath}, &stdout, &stderr); code != 0 {
		t.Fatalf("report --out exit=%d stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "GitHub Issue URL:") {
		t.Fatalf("expected GitHub Issue URL on stdout, got %q", stdout.String())
	}
	info, err := os.Stat(outPath)
	if err != nil {
		t.Fatalf("stat report file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("report file perm = %o, want 0600", perm)
	}

	// clear removes crash files.
	stdout.Reset()
	stderr.Reset()
	if code := Run([]string{"report", "clear", "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("report clear exit=%d stderr=%q", code, stderr.String())
	}
	var clearRes map[string]int
	if err := json.Unmarshal(stdout.Bytes(), &clearRes); err != nil || clearRes["removed"] != 1 {
		t.Fatalf("unexpected report clear result: %v err=%v", clearRes, err)
	}
}
