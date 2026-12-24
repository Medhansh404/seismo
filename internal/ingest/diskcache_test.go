package ingest

import (
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

type stubDiskCacheConnector struct {
	name         string
	headers      map[string][]model.SpanHeader
	fetchCalls   atomic.Int32
	listCalls    atomic.Int32
	payloadCalls atomic.Int32
	fetchErr     error
}

func (s *stubDiskCacheConnector) Name() string { return s.name }

func (s *stubDiskCacheConnector) ListTraces(_ context.Context, _ ListOptions) ([]TraceMeta, error) {
	s.listCalls.Add(1)
	return []TraceMeta{{TraceID: "tr-1", Source: s.name}}, nil
}

func (s *stubDiskCacheConnector) FetchHeaders(_ context.Context, traceID string) ([]model.SpanHeader, error) {
	s.fetchCalls.Add(1)
	if s.fetchErr != nil {
		return nil, s.fetchErr
	}
	return s.headers[traceID], nil
}

func (s *stubDiskCacheConnector) FetchPayload(_ context.Context, ref model.PayloadRef) (RawPayload, error) {
	s.payloadCalls.Add(1)
	return RawPayload{SpanID: ref.SpanID, Input: "raw-in"}, nil
}

type stubFullConnector struct {
	stubDiskCacheConnector
	triageCalls atomic.Int32
	windowCalls atomic.Int32
}

func (s *stubFullConnector) TriageRemote(_ context.Context, traceID string, _ RemoteTriageOptions) (model.TraceSummary, error) {
	s.triageCalls.Add(1)
	return model.TraceSummary{TraceID: traceID, Source: s.name, SpanCount: 42}, nil
}

func (s *stubFullConnector) FetchHeadersWindow(_ context.Context, traceID string, _, _ time.Time) ([]model.SpanHeader, error) {
	s.windowCalls.Add(1)
	return s.headers[traceID], nil
}

func makeTestSpans(traceID string, count int, base time.Time) []model.SpanHeader {
	spans := make([]model.SpanHeader, count)
	for i := 0; i < count; i++ {
		start := base.Add(time.Duration(i) * time.Second)
		spans[i] = model.SpanHeader{
			SpanID:    fmt.Sprintf("sp-%05d", i),
			TraceID:   traceID,
			Name:      fmt.Sprintf("op-%d", i),
			Kind:      model.SpanKindLLM,
			Model:     "test-model",
			StartTime: start,
			EndTime:   start.Add(500 * time.Millisecond),
			Tokens:    model.TokenUsage{Input: 100, Output: 50},
			CostUSD:   0.001,
			Status:    model.SpanStatusOK,
		}
	}
	return spans
}

func TestDiskCache_MissHitAndNoSecretsInFilenames(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	secretKey := strings.Join([]string{"acct", "secret", strings.Repeat("9", 16)}, "-")
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	inner := &stubDiskCacheConnector{
		name: "langfuse",
		headers: map[string][]model.SpanHeader{
			"trace-alpha": makeTestSpans("trace-alpha", 3, base),
		},
	}

	cc, err := NewCachedConnector(inner, DiskCacheConfig{
		Dir:        dir,
		TTL:        time.Hour,
		AccountKey: secretKey,
		BaseURL:    "HTTPS://Cloud.Langfuse.com/",
	})
	if err != nil {
		t.Fatalf("NewCachedConnector: %v", err)
	}

	ctx := context.Background()
	got1, err := cc.FetchHeaders(ctx, "trace-alpha")
	if err != nil {
		t.Fatalf("first FetchHeaders: %v", err)
	}
	if len(got1) != 3 {
		t.Fatalf("got %d spans, want 3", len(got1))
	}
	if inner.fetchCalls.Load() != 1 {
		t.Fatalf("inner calls after miss = %d, want 1", inner.fetchCalls.Load())
	}

	got2, err := cc.FetchHeaders(ctx, "trace-alpha")
	if err != nil {
		t.Fatalf("second FetchHeaders: %v", err)
	}
	if len(got2) != 3 {
		t.Fatalf("got %d spans on hit, want 3", len(got2))
	}
	if inner.fetchCalls.Load() != 1 {
		t.Fatalf("inner calls after hit = %d, want 1 (0 new calls)", inner.fetchCalls.Load())
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), secretKey) || strings.Contains(e.Name(), "trace-alpha") {
			t.Fatalf("cache filename leaked sensitive/raw identifier: %s", e.Name())
		}
	}
}

func TestDiskCache_TTLExpiry(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	now := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	inner := &stubDiskCacheConnector{
		name: "langsmith",
		headers: map[string][]model.SpanHeader{
			"tr-ttl": makeTestSpans("tr-ttl", 2, now),
		},
	}

	cc, err := NewCachedConnector(inner, DiskCacheConfig{
		Dir: dir,
		TTL: 10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("NewCachedConnector: %v", err)
	}
	cc.now = func() time.Time { return now }

	ctx := context.Background()
	if _, err := cc.FetchHeaders(ctx, "tr-ttl"); err != nil {
		t.Fatalf("miss fetch: %v", err)
	}
	if inner.fetchCalls.Load() != 1 {
		t.Fatalf("calls = %d, want 1", inner.fetchCalls.Load())
	}

	now = now.Add(5 * time.Minute)
	if _, err := cc.FetchHeaders(ctx, "tr-ttl"); err != nil {
		t.Fatalf("hit fetch: %v", err)
	}
	if inner.fetchCalls.Load() != 1 {
		t.Fatalf("calls within TTL = %d, want 1", inner.fetchCalls.Load())
	}

	now = now.Add(6 * time.Minute)
	if _, err := cc.FetchHeaders(ctx, "tr-ttl"); err != nil {
		t.Fatalf("expired fetch: %v", err)
	}
	if inner.fetchCalls.Load() != 2 {
		t.Fatalf("calls after TTL expiry = %d, want 2", inner.fetchCalls.Load())
	}
}

func TestDiskCache_BypassReadRefresh(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	base := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	inner := &stubDiskCacheConnector{
		name: "mlflow",
		headers: map[string][]model.SpanHeader{
			"tr-bypass": makeTestSpans("tr-bypass", 2, base),
		},
	}

	cc, err := NewCachedConnector(inner, DiskCacheConfig{
		Dir: dir,
		TTL: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewCachedConnector: %v", err)
	}

	ctx := context.Background()
	if _, err := cc.FetchHeaders(ctx, "tr-bypass"); err != nil {
		t.Fatalf("initial fetch: %v", err)
	}

	inner.headers["tr-bypass"] = makeTestSpans("tr-bypass", 5, base)
	bypassCC, err := NewCachedConnector(inner, DiskCacheConfig{
		Dir:        dir,
		TTL:        time.Hour,
		BypassRead: true,
	})
	if err != nil {
		t.Fatalf("NewCachedConnector(BypassRead): %v", err)
	}
	got, err := bypassCC.FetchHeaders(ctx, "tr-bypass")
	if err != nil {
		t.Fatalf("bypass fetch: %v", err)
	}
	if len(got) != 5 {
		t.Fatalf("got %d spans on bypass refresh, want 5", len(got))
	}
	if inner.fetchCalls.Load() != 2 {
		t.Fatalf("calls = %d, want 2", inner.fetchCalls.Load())
	}

	gotCached, err := cc.FetchHeaders(ctx, "tr-bypass")
	if err != nil {
		t.Fatalf("subsequent cached read: %v", err)
	}
	if len(gotCached) != 5 || inner.fetchCalls.Load() != 2 {
		t.Fatalf("expected 5 refreshed cached spans with 2 total calls, got %d spans and %d calls", len(gotCached), inner.fetchCalls.Load())
	}
}

func TestDiskCache_Permissions0700And0600(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "secure-cache")
	base := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	inner := &stubDiskCacheConnector{
		name: "otel",
		headers: map[string][]model.SpanHeader{
			"tr-perm": makeTestSpans("tr-perm", 2, base),
		},
	}

	cc, err := NewCachedConnector(inner, DiskCacheConfig{Dir: dir})
	if err != nil {
		t.Fatalf("NewCachedConnector: %v", err)
	}
	if _, err := cc.FetchHeaders(context.Background(), "tr-perm"); err != nil {
		t.Fatalf("FetchHeaders: %v", err)
	}

	dirInfo, err := os.Lstat(dir)
	if err != nil {
		t.Fatalf("Lstat dir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("dir perm = %o, want 0700", perm)
	}

	key := cc.cacheKey("tr-perm")
	for _, suffix := range []string{metaFileSuffix, dataFileSuffix} {
		fi, err := os.Lstat(filepath.Join(dir, key+suffix))
		if err != nil {
			t.Fatalf("Lstat %s: %v", suffix, err)
		}
		if perm := fi.Mode().Perm(); perm != 0o600 {
			t.Fatalf("file %s perm = %o, want 0600", suffix, perm)
		}
	}
}

func TestDiskCache_SymlinkRejection(t *testing.T) {
	root := t.TempDir()
	realDir := filepath.Join(root, "real")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	symDir := filepath.Join(root, "sym")
	if err := os.Symlink(realDir, symDir); err != nil {
		t.Fatalf("Symlink dir: %v", err)
	}

	inner := &stubDiskCacheConnector{
		name:    "langfuse",
		headers: map[string][]model.SpanHeader{"tr-sym": makeTestSpans("tr-sym", 1, time.Now().UTC())},
	}

	if _, err := NewCachedConnector(inner, DiskCacheConfig{Dir: symDir}); err == nil {
		t.Fatal("expected error when cache dir is a symlink")
	}
	if _, err := ListCacheEntries(symDir); err == nil {
		t.Fatal("expected ListCacheEntries error on symlinked dir")
	}
	if _, err := ClearCache(symDir); err == nil {
		t.Fatal("expected ClearCache error on symlinked dir")
	}

	cc, err := NewCachedConnector(inner, DiskCacheConfig{Dir: realDir})
	if err != nil {
		t.Fatalf("NewCachedConnector(realDir): %v", err)
	}
	decoy := filepath.Join(root, "decoy.txt")
	if err := os.WriteFile(decoy, []byte("decoy"), 0o600); err != nil {
		t.Fatalf("write decoy: %v", err)
	}
	key := cc.cacheKey("tr-sym")
	if err := os.Symlink(decoy, filepath.Join(realDir, key+metaFileSuffix)); err != nil {
		t.Fatalf("Symlink meta: %v", err)
	}
	if _, err := cc.FetchHeaders(context.Background(), "tr-sym"); err == nil {
		t.Fatal("expected error when cache meta file is a symlink")
	}
}

func TestDiskCache_RedactsErrorSignature(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	base := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)

	syntheticKey := strings.Join([]string{"sk", "proj", strings.Repeat("a", 24)}, "-")
	syntheticEmail := "user" + "@" + "example.com"
	spans := makeTestSpans("tr-redact", 1, base)
	spans[0].Status = model.SpanStatusError
	spans[0].ErrorSignature = "auth failed for " + syntheticEmail + " with key " + syntheticKey

	inner := &stubDiskCacheConnector{
		name:    "langfuse",
		headers: map[string][]model.SpanHeader{"tr-redact": spans},
	}

	cc, err := NewCachedConnector(inner, DiskCacheConfig{Dir: dir})
	if err != nil {
		t.Fatalf("NewCachedConnector: %v", err)
	}
	if _, err := cc.FetchHeaders(context.Background(), "tr-redact"); err != nil {
		t.Fatalf("FetchHeaders miss: %v", err)
	}

	cached, err := cc.FetchHeaders(context.Background(), "tr-redact")
	if err != nil {
		t.Fatalf("FetchHeaders hit: %v", err)
	}
	sig := cached[0].ErrorSignature
	if strings.Contains(sig, syntheticKey) || strings.Contains(sig, syntheticEmail) {
		t.Fatalf("unredacted secret/PII found in cached ErrorSignature: %q", sig)
	}
	if !strings.Contains(sig, "[REDACTED_API_KEY]") || !strings.Contains(sig, "[REDACTED_EMAIL]") {
		t.Fatalf("expected redaction markers in ErrorSignature, got: %q", sig)
	}

	dataPath := filepath.Join(dir, cc.cacheKey("tr-redact")+dataFileSuffix)
	f, err := os.Open(dataPath)
	if err != nil {
		t.Fatalf("open data file: %v", err)
	}
	defer f.Close()
	gr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	defer gr.Close()
	rawBytes, err := io.ReadAll(gr)
	if err != nil {
		t.Fatalf("read decompressed data: %v", err)
	}
	rawStr := string(rawBytes)
	if strings.Contains(rawStr, syntheticKey) || strings.Contains(rawStr, syntheticEmail) {
		t.Fatalf("raw disk cache contains unredacted secret/PII")
	}
}

func TestDiskCache_LRUEviction(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	now := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)

	inner := &stubDiskCacheConnector{
		name: "langsmith",
		headers: map[string][]model.SpanHeader{
			"tr-1": makeTestSpans("tr-1", 20, now),
			"tr-2": makeTestSpans("tr-2", 20, now),
			"tr-3": makeTestSpans("tr-3", 20, now),
		},
	}

	cc, err := NewCachedConnector(inner, DiskCacheConfig{
		Dir:      dir,
		TTL:      time.Hour,
		MaxBytes: 10 << 20,
	})
	if err != nil {
		t.Fatalf("NewCachedConnector: %v", err)
	}
	cc.now = func() time.Time { return now }

	ctx := context.Background()
	if _, err := cc.FetchHeaders(ctx, "tr-1"); err != nil {
		t.Fatalf("fetch tr-1: %v", err)
	}
	entries, err := ListCacheEntries(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("ListCacheEntries after tr-1: %v, len=%d", err, len(entries))
	}
	singleSize := entries[0].SizeBytes

	// Set MaxBytes to fit ~2 entries, then write tr-2 and tr-3 with distinct mtimes.
	cc.cfg.MaxBytes = singleSize*2 + 64
	k1 := cc.cacheKey("tr-1")
	tOld := now.Add(-3 * time.Minute)
	_ = os.Chtimes(filepath.Join(dir, k1+metaFileSuffix), tOld, tOld)
	_ = os.Chtimes(filepath.Join(dir, k1+dataFileSuffix), tOld, tOld)

	now = now.Add(-2 * time.Minute)
	if _, err := cc.FetchHeaders(ctx, "tr-2"); err != nil {
		t.Fatalf("fetch tr-2: %v", err)
	}
	k2 := cc.cacheKey("tr-2")
	tMid := now
	_ = os.Chtimes(filepath.Join(dir, k2+metaFileSuffix), tMid, tMid)
	_ = os.Chtimes(filepath.Join(dir, k2+dataFileSuffix), tMid, tMid)

	now = now.Add(2 * time.Minute)
	if _, err := cc.FetchHeaders(ctx, "tr-3"); err != nil {
		t.Fatalf("fetch tr-3: %v", err)
	}

	remaining, err := ListCacheEntries(dir)
	if err != nil {
		t.Fatalf("ListCacheEntries after eviction: %v", err)
	}
	if len(remaining) != 2 {
		t.Fatalf("remaining entries = %d, want 2", len(remaining))
	}
	for _, e := range remaining {
		if e.TraceID == "tr-1" {
			t.Fatalf("expected oldest entry tr-1 to be evicted, still present")
		}
	}
}

func TestDiskCache_ListAndClear(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	base := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	inner := &stubDiskCacheConnector{
		name: "otel",
		headers: map[string][]model.SpanHeader{
			"tr-a": makeTestSpans("tr-a", 4, base),
			"tr-b": makeTestSpans("tr-b", 7, base),
		},
	}

	cc, err := NewCachedConnector(inner, DiskCacheConfig{Dir: dir})
	if err != nil {
		t.Fatalf("NewCachedConnector: %v", err)
	}
	ctx := context.Background()
	if _, err := cc.FetchHeaders(ctx, "tr-a"); err != nil {
		t.Fatalf("fetch tr-a: %v", err)
	}
	if _, err := cc.FetchHeaders(ctx, "tr-b"); err != nil {
		t.Fatalf("fetch tr-b: %v", err)
	}

	entries, err := ListCacheEntries(dir)
	if err != nil {
		t.Fatalf("ListCacheEntries: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("len(entries) = %d, want 2", len(entries))
	}
	seen := map[string]int{}
	for _, e := range entries {
		seen[e.TraceID] = e.SpanCount
		if e.Backend != "otel" || e.SizeBytes <= 0 || e.Key == "" || e.FetchedAt.IsZero() {
			t.Fatalf("unexpected CacheEntryInfo: %+v", e)
		}
	}
	if seen["tr-a"] != 4 || seen["tr-b"] != 7 {
		t.Fatalf("unexpected span counts: %+v", seen)
	}

	cleared, err := ClearCache(dir)
	if err != nil {
		t.Fatalf("ClearCache: %v", err)
	}
	if cleared != 2 {
		t.Fatalf("cleared = %d, want 2", cleared)
	}
	after, err := ListCacheEntries(dir)
	if err != nil {
		t.Fatalf("ListCacheEntries after clear: %v", err)
	}
	if len(after) != 0 {
		t.Fatalf("expected 0 entries after clear, got %d", len(after))
	}
}

func TestDiskCache_TenThousandSpanRoundTrip(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	base := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	const totalSpans = 10000
	inner := &stubDiskCacheConnector{
		name: "langfuse",
		headers: map[string][]model.SpanHeader{
			"tr-10k": makeTestSpans("tr-10k", totalSpans, base),
		},
	}

	cc, err := NewCachedConnector(inner, DiskCacheConfig{Dir: dir})
	if err != nil {
		t.Fatalf("NewCachedConnector: %v", err)
	}
	ctx := context.Background()
	if _, err := cc.FetchHeaders(ctx, "tr-10k"); err != nil {
		t.Fatalf("FetchHeaders miss: %v", err)
	}
	got, err := cc.FetchHeaders(ctx, "tr-10k")
	if err != nil {
		t.Fatalf("FetchHeaders hit: %v", err)
	}
	if inner.fetchCalls.Load() != 1 {
		t.Fatalf("inner calls = %d, want 1", inner.fetchCalls.Load())
	}
	if len(got) != totalSpans {
		t.Fatalf("round-tripped %d spans, want %d", len(got), totalSpans)
	}
	if got[0].SpanID != "sp-00000" || got[totalSpans-1].SpanID != "sp-09999" {
		t.Fatalf("unexpected boundary span IDs: first=%s last=%s", got[0].SpanID, got[totalSpans-1].SpanID)
	}

	// Verify multi-member gzip framing (10,000 / 4,096 = 3 members).
	dataPath := filepath.Join(dir, cc.cacheKey("tr-10k")+dataFileSuffix)
	f, err := os.Open(dataPath)
	if err != nil {
		t.Fatalf("open data file: %v", err)
	}
	defer f.Close()
	br := bufio.NewReader(f)
	gr, err := gzip.NewReader(br)
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	defer gr.Close()

	members := 0
	for {
		gr.Multistream(false)
		if _, err := io.Copy(io.Discard, gr); err != nil {
			t.Fatalf("read member %d: %v", members, err)
		}
		members++
		err = gr.Reset(br)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("reset next member: %v", err)
		}
	}
	if members != 3 {
		t.Fatalf("gzip member count = %d, want 3", members)
	}
}

func TestDiskCache_RemoteTriagerAndWindowFetcher(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	base := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)

	basic := &stubDiskCacheConnector{
		name: "basic",
		headers: map[string][]model.SpanHeader{
			"tr-win": makeTestSpans("tr-win", 5, base),
		},
	}
	ccBasic, err := NewCachedConnector(basic, DiskCacheConfig{Dir: dir})
	if err != nil {
		t.Fatalf("NewCachedConnector(basic): %v", err)
	}

	ctx := context.Background()
	if _, err := ccBasic.TriageRemote(ctx, "tr-win", RemoteTriageOptions{}); err == nil {
		t.Fatal("expected unsupported error from TriageRemote on basic connector")
	}

	winSpans, err := ccBasic.FetchHeadersWindow(ctx, "tr-win", base.Add(1*time.Second), base.Add(3*time.Second))
	if err != nil {
		t.Fatalf("FetchHeadersWindow fallback: %v", err)
	}
	if len(winSpans) != 3 {
		t.Fatalf("fallback window spans = %d, want 3", len(winSpans))
	}

	full := &stubFullConnector{
		stubDiskCacheConnector: stubDiskCacheConnector{
			name: "full",
			headers: map[string][]model.SpanHeader{
				"tr-full": makeTestSpans("tr-full", 2, base),
			},
		},
	}
	ccFull, err := NewCachedConnector(full, DiskCacheConfig{Dir: dir})
	if err != nil {
		t.Fatalf("NewCachedConnector(full): %v", err)
	}
	summary, err := ccFull.TriageRemote(ctx, "tr-full", RemoteTriageOptions{})
	if err != nil {
		t.Fatalf("TriageRemote forward: %v", err)
	}
	if summary.SpanCount != 42 || full.triageCalls.Load() != 1 {
		t.Fatalf("unexpected TriageRemote forward result: %+v calls=%d", summary, full.triageCalls.Load())
	}
	if _, err := ccFull.FetchHeadersWindow(ctx, "tr-full", base, base.Add(time.Minute)); err != nil {
		t.Fatalf("FetchHeadersWindow forward: %v", err)
	}
	if full.windowCalls.Load() != 1 {
		t.Fatalf("windowCalls = %d, want 1", full.windowCalls.Load())
	}
	if _, err := ccFull.ListTraces(ctx, ListOptions{}); err != nil || full.listCalls.Load() != 1 {
		t.Fatalf("ListTraces passthrough failed: err=%v calls=%d", err, full.listCalls.Load())
	}
	if _, err := ccFull.FetchPayload(ctx, model.PayloadRef{SpanID: "sp-1"}); err != nil || full.payloadCalls.Load() != 1 {
		t.Fatalf("FetchPayload passthrough failed: err=%v calls=%d", err, full.payloadCalls.Load())
	}
}

func TestDiskCache_SpanCountMismatchAndPartialRefusal(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	base := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)

	inner := &stubDiskCacheConnector{
		name: "langfuse",
		headers: map[string][]model.SpanHeader{
			"tr-mismatch": makeTestSpans("tr-mismatch", 5, base),
		},
	}
	cc, err := NewCachedConnector(inner, DiskCacheConfig{Dir: dir, TTL: time.Hour})
	if err != nil {
		t.Fatalf("NewCachedConnector: %v", err)
	}

	if _, err := cc.FetchHeaders(context.Background(), "tr-mismatch"); err != nil {
		t.Fatalf("initial FetchHeaders: %v", err)
	}
	key := cc.cacheKey("tr-mismatch")
	metaPath := filepath.Join(dir, key+metaFileSuffix)

	// Tamper span_count mismatch -> must miss and be excluded from ListCacheEntries.
	badCountMeta := fmt.Sprintf(`{"backend":"langfuse","trace_id":"tr-mismatch","span_count":99,"fetched_at":%q,"complete":true}`, time.Now().UTC().Format(time.RFC3339Nano))
	if err := os.WriteFile(metaPath, []byte(badCountMeta), 0o600); err != nil {
		t.Fatalf("write mismatched meta: %v", err)
	}
	if listed, err := ListCacheEntries(dir); err != nil || len(listed) != 0 {
		t.Fatalf("expected span_count-mismatched entry hidden from ListCacheEntries, got %d (err=%v)", len(listed), err)
	}
	if _, err := cc.FetchHeaders(context.Background(), "tr-mismatch"); err != nil {
		t.Fatalf("re-fetch after span_count mismatch: %v", err)
	}
	if inner.fetchCalls.Load() != 2 {
		t.Fatalf("expected span_count mismatch cache miss (2 inner calls), got %d", inner.fetchCalls.Load())
	}

	// PartialFetchError must NEVER be cached on disk.
	partialInner := &stubDiskCacheConnector{
		name: "langfuse",
		fetchErr: &PartialFetchError{
			Fetched:    3,
			TotalSpans: 10,
			Headers:    makeTestSpans("tr-partial", 3, base),
			Cause:      errors.New("incomplete"),
		},
	}
	ccPartial, err := NewCachedConnector(partialInner, DiskCacheConfig{Dir: dir, TTL: time.Hour})
	if err != nil {
		t.Fatalf("NewCachedConnector(partial): %v", err)
	}
	_, err = ccPartial.FetchHeaders(context.Background(), "tr-partial")
	var pErr *PartialFetchError
	if !errors.As(err, &pErr) {
		t.Fatalf("expected *PartialFetchError, got %v", err)
	}
	if _, statErr := os.Lstat(filepath.Join(dir, ccPartial.cacheKey("tr-partial")+metaFileSuffix)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("partial fetch must not write cache meta file, statErr=%v", statErr)
	}
}

type stubBatchConnector struct {
	stubDiskCacheConnector
	batchCalls atomic.Int32
}

func (s *stubBatchConnector) FetchPayloads(_ context.Context, refs []model.PayloadRef) (map[string]RawPayload, error) {
	s.batchCalls.Add(1)
	out := make(map[string]RawPayload, len(refs))
	for _, ref := range refs {
		out[ref.SpanID] = RawPayload{SpanID: ref.SpanID, Input: "batched-" + ref.SpanID}
	}
	return out, nil
}

func TestDiskCache_FetchPayloadsForwardAndNeverPersists(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	refs := []model.PayloadRef{
		{TraceID: "tr-1", SpanID: "sp-1"},
		{TraceID: "tr-1", SpanID: "sp-2"},
	}

	batchInner := &stubBatchConnector{stubDiskCacheConnector: stubDiskCacheConnector{name: "tempo"}}
	ccBatch, err := NewCachedConnector(batchInner, DiskCacheConfig{Dir: dir, TTL: time.Hour})
	if err != nil {
		t.Fatalf("NewCachedConnector(batch): %v", err)
	}
	got, err := ccBatch.FetchPayloads(context.Background(), refs)
	if err != nil {
		t.Fatalf("FetchPayloads(batch): %v", err)
	}
	if batchInner.batchCalls.Load() != 1 || batchInner.payloadCalls.Load() != 0 {
		t.Fatalf("expected forwarding to BatchPayloadFetcher, got batch=%d single=%d", batchInner.batchCalls.Load(), batchInner.payloadCalls.Load())
	}
	if got["sp-1"].Input != "batched-sp-1" || got["sp-2"].Input != "batched-sp-2" {
		t.Fatalf("unexpected batched result: %+v", got)
	}

	singleInner := &stubDiskCacheConnector{name: "langfuse"}
	ccSingle, err := NewCachedConnector(singleInner, DiskCacheConfig{Dir: dir, TTL: time.Hour})
	if err != nil {
		t.Fatalf("NewCachedConnector(single): %v", err)
	}
	gotSingle, err := ccSingle.FetchPayloads(context.Background(), refs)
	if err != nil {
		t.Fatalf("FetchPayloads(single): %v", err)
	}
	if singleInner.payloadCalls.Load() != 2 || gotSingle["sp-1"].Input != "raw-in" {
		t.Fatalf("expected fallback loop over FetchPayload, got calls=%d res=%+v", singleInner.payloadCalls.Load(), gotSingle)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("FetchPayloads must never persist payloads to disk, found %d files", len(entries))
	}
}
