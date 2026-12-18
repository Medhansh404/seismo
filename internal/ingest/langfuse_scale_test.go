package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func lfNoSleep(ctx context.Context, _ time.Duration) error {
	return ctx.Err()
}

func TestLangfuseAIMDV2HalvingAndGrowth(t *testing.T) {
	pub, sec := lfTestKeys()
	var seenLimits []int
	var mu sync.Mutex
	totalPages := 6

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		mu.Lock()
		seenLimits = append(seenLimits, limit)
		mu.Unlock()

		if limit > 250 {
			if limit == 1000 {
				w.WriteHeader(http.StatusGatewayTimeout)
			} else {
				w.WriteHeader(http.StatusBadGateway)
			}
			_, _ = w.Write([]byte("upstream timeout"))
			return
		}
		cur := r.URL.Query().Get("cursor")
		page := 1
		if cur != "" {
			page, _ = strconv.Atoi(strings.TrimPrefix(cur, "c-"))
		}
		next := ""
		if page < totalPages {
			next = fmt.Sprintf("c-%d", page+1)
		}
		fmt.Fprintf(w, `{"data":[{"id":"v2-%d","traceId":"tr-aimd-v2","type":"TOOL","name":"s","startTime":"2026-01-02T10:00:%02dZ","endTime":"2026-01-02T10:00:%02dZ"}],"meta":{"cursor":%q}}`,
			page, page, page+1, next)
	}))
	defer srv.Close()

	conn, err := NewLangfuseConnector(LangfuseConfig{
		BaseURL:    srv.URL,
		PublicKey:  pub,
		SecretKey:  sec,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseConnector: %v", err)
	}
	conn.sleepFn = lfNoSleep

	headers, err := conn.FetchHeaders(context.Background(), "tr-aimd-v2")
	if err != nil {
		t.Fatalf("FetchHeaders: %v", err)
	}
	if len(headers) != totalPages {
		t.Fatalf("expected %d headers, got %d", totalPages, len(headers))
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenLimits) < 3 || seenLimits[0] != 1000 || seenLimits[1] != 500 || seenLimits[2] != 250 {
		t.Fatalf("expected ladder 1000->500->250, got %v", seenLimits)
	}
	// After 5 consecutive successes at 250, limit grows x1.25 to 312 before page 6 triggers shrink back to 250.
	grew := false
	for _, lim := range seenLimits {
		if lim == 312 {
			grew = true
			break
		}
	}
	if !grew {
		t.Fatalf("expected AIMD growth to 312 after 5 successes, saw limits %v", seenLimits)
	}
}

func TestLangfuseAIMDFloorExhaustion(t *testing.T) {
	pub, sec := lfTestKeys()
	var floorHits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit == lfAIMDFloor {
			floorHits.Add(1)
		}
		w.WriteHeader(524)
		_, _ = w.Write([]byte("cloudflare timeout"))
	}))
	defer srv.Close()

	conn, err := NewLangfuseConnector(LangfuseConfig{
		BaseURL:    srv.URL,
		PublicKey:  pub,
		SecretKey:  sec,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseConnector: %v", err)
	}
	conn.sleepFn = lfNoSleep

	_, err = conn.FetchHeaders(context.Background(), "tr-floor")
	if err == nil {
		t.Fatal("expected error after exhausting floor retries")
	}
	if got := floorHits.Load(); got != lfAIMDMaxFloorFailures {
		t.Fatalf("expected %d attempts at floor %d, got %d", lfAIMDMaxFloorFailures, lfAIMDFloor, got)
	}
}

func TestLangfuseAIMDV1HalvingAndConcurrencyDrop(t *testing.T) {
	pub, sec := lfTestKeys()
	var seenLimits []int
	var mu sync.Mutex
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		mu.Lock()
		seenLimits = append(seenLimits, limit)
		mu.Unlock()

		if limit > 25 {
			w.WriteHeader(http.StatusGatewayTimeout)
			_, _ = w.Write([]byte("504 gateway timeout"))
			return
		}
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)
		time.Sleep(2 * time.Millisecond)

		fmt.Fprintf(w, `{"data":[{"id":"v1-%d","traceId":"tr-aimd-v1","type":"TOOL","name":"s","startTime":"2026-01-02T10:00:%02dZ","endTime":"2026-01-02T10:00:%02dZ"}],"meta":{"page":%d,"limit":%d,"totalItems":3,"totalPages":3}}`,
			page, page, page+1, page, limit)
	}))
	defer srv.Close()

	conn, err := NewLangfuseConnector(LangfuseConfig{
		BaseURL:    srv.URL,
		PublicKey:  pub,
		SecretKey:  sec,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseConnector: %v", err)
	}
	conn.sleepFn = lfNoSleep

	headers, err := conn.FetchHeaders(context.Background(), "tr-aimd-v1")
	if err != nil {
		t.Fatalf("FetchHeaders v1: %v", err)
	}
	if len(headers) != 3 {
		t.Fatalf("expected 3 headers, got %d", len(headers))
	}
	if conn.aimd.v1Concurrency() != 1 {
		t.Fatalf("expected v1 concurrency to drop to 1, got %d", conn.aimd.v1Concurrency())
	}
	if maxInFlight.Load() > 1 {
		t.Fatalf("expected serialized v1 requests after 504, maxInFlight=%d", maxInFlight.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seenLimits) < 3 || seenLimits[0] != 100 || seenLimits[1] != 50 || seenLimits[2] != 25 {
		t.Fatalf("expected v1 ladder 100->50->25, got %v", seenLimits)
	}
}

func TestLangfuseAIMDPerRequestTimeoutShrinkable(t *testing.T) {
	pub, sec := lfTestKeys()
	var attempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit > 500 {
			time.Sleep(80 * time.Millisecond)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"id":"ok-1","traceId":"tr-to","type":"TOOL","name":"s","startTime":"2026-01-02T10:00:00Z","endTime":"2026-01-02T10:00:01Z"}],"meta":{"cursor":""}}`))
	}))
	defer srv.Close()

	client := srv.Client()
	client.Timeout = 25 * time.Millisecond
	conn, err := NewLangfuseConnector(LangfuseConfig{
		BaseURL:    srv.URL,
		PublicKey:  pub,
		SecretKey:  sec,
		HTTPClient: client,
	})
	if err != nil {
		t.Fatalf("NewLangfuseConnector: %v", err)
	}
	conn.sleepFn = lfNoSleep

	headers, err := conn.FetchHeaders(context.Background(), "tr-to")
	if err != nil {
		t.Fatalf("expected shrink recovery after per-request timeout, got %v", err)
	}
	if len(headers) != 1 || headers[0].SpanID != "ok-1" {
		t.Fatalf("unexpected headers: %+v", headers)
	}
	if attempts.Load() < 2 {
		t.Fatalf("expected retry after timeout shrink, got %d attempts", attempts.Load())
	}
}

func TestLangfuseCheckpointResumeAfterPage3Failure(t *testing.T) {
	pub, sec := lfTestKeys()
	ckptDir := filepath.Join(t.TempDir(), "ckpt")
	var failPage3 atomic.Bool
	failPage3.Store(true)

	var mu sync.Mutex
	requestedCursors := make([]string, 0)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		cur := r.URL.Query().Get("cursor")
		mu.Lock()
		requestedCursors = append(requestedCursors, cur)
		mu.Unlock()

		switch cur {
		case "":
			_, _ = w.Write([]byte(`{"data":[{"id":"p1-a","traceId":"tr-ckpt","type":"TOOL","name":"a","startTime":"2026-01-02T10:00:01Z","endTime":"2026-01-02T10:00:02Z"}],"meta":{"cursor":"c2"}}`))
		case "c2":
			_, _ = w.Write([]byte(`{"data":[{"id":"p2-a","traceId":"tr-ckpt","type":"TOOL","name":"b","startTime":"2026-01-02T10:00:02Z","endTime":"2026-01-02T10:00:03Z"}],"meta":{"cursor":"c3"}}`))
		case "c3":
			if failPage3.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("hard failure on page 3"))
				return
			}
			_, _ = w.Write([]byte(`{"data":[{"id":"p3-a","traceId":"tr-ckpt","type":"TOOL","name":"c","startTime":"2026-01-02T10:00:03Z","endTime":"2026-01-02T10:00:04Z"}],"meta":{"cursor":"c4"}}`))
		case "c4":
			_, _ = w.Write([]byte(`{"data":[{"id":"p4-a","traceId":"tr-ckpt","type":"TOOL","name":"d","startTime":"2026-01-02T10:00:04Z","endTime":"2026-01-02T10:00:05Z"}],"meta":{"cursor":""}}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	conn, err := NewLangfuseConnector(LangfuseConfig{
		BaseURL:       srv.URL,
		PublicKey:     pub,
		SecretKey:     sec,
		HTTPClient:    srv.Client(),
		CheckpointDir: ckptDir,
	})
	if err != nil {
		t.Fatalf("NewLangfuseConnector: %v", err)
	}

	_, err = conn.FetchHeaders(context.Background(), "tr-ckpt")
	if err == nil {
		t.Fatal("expected partial fetch error on page 3")
	}
	var partialErr *PartialFetchError
	if !errors.As(err, &partialErr) {
		t.Fatalf("expected *PartialFetchError, got %T (%v)", err, err)
	}
	if partialErr.Fetched != 2 {
		t.Fatalf("expected Fetched=2, got %d", partialErr.Fetched)
	}

	// Verify directory permissions, file permissions, and zero secrets in filenames.
	entries, err := os.ReadDir(ckptDir)
	if err != nil {
		t.Fatalf("ReadDir checkpoint dir: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 .part files on disk, got %d", len(entries))
	}
	for _, ent := range entries {
		name := ent.Name()
		if strings.Contains(name, pub) || strings.Contains(name, sec) {
			t.Fatalf("checkpoint filename must not contain credentials: %s", name)
		}
		info, err := ent.Info()
		if err != nil {
			t.Fatalf("stat %s: %v", name, err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 on %s, got %o", name, info.Mode().Perm())
		}
	}

	// Clear recorded cursors, allow page 3 to succeed, and resume without re-fetching pages 1-2.
	mu.Lock()
	requestedCursors = nil
	mu.Unlock()
	failPage3.Store(false)

	headers, err := conn.FetchHeaders(context.Background(), "tr-ckpt")
	if err != nil {
		t.Fatalf("resume FetchHeaders: %v", err)
	}
	if len(headers) != 4 {
		t.Fatalf("expected 4 headers after resume, got %d", len(headers))
	}
	wantIDs := []string{"p1-a", "p2-a", "p3-a", "p4-a"}
	for i, want := range wantIDs {
		if headers[i].SpanID != want {
			t.Fatalf("header[%d] = %s, want %s", i, headers[i].SpanID, want)
		}
	}

	mu.Lock()
	if len(requestedCursors) != 2 || requestedCursors[0] != "c3" || requestedCursors[1] != "c4" {
		t.Fatalf("expected resume to request only [c3 c4], got %v", requestedCursors)
	}
	mu.Unlock()

	// Verify .part files were cleaned up on completion.
	remaining, err := os.ReadDir(ckptDir)
	if err != nil {
		t.Fatalf("ReadDir after completion: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected .part files removed on completion, found %d", len(remaining))
	}
}

func TestLangfuseCheckpointRejectsSymlink(t *testing.T) {
	pub, sec := lfTestKeys()
	tmp := t.TempDir()
	realDir := filepath.Join(tmp, "real")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	linkDir := filepath.Join(tmp, "link")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	conn, err := NewLangfuseConnector(LangfuseConfig{
		BaseURL:       "http://127.0.0.1:1",
		PublicKey:     pub,
		SecretKey:     sec,
		CheckpointDir: linkDir,
	})
	if err != nil {
		t.Fatalf("NewLangfuseConnector: %v", err)
	}
	if _, err := conn.FetchHeaders(context.Background(), "tr-sym"); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("expected symlink rejection error, got %v", err)
	}
}

func TestLangfuseFetchHeadersWindowAndDedup(t *testing.T) {
	pub, sec := lfTestKeys()
	from := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)
	to := time.Date(2026, 2, 1, 10, 5, 0, 0, time.UTC)

	for _, mode := range []string{"v2", "v1"} {
		t.Run(mode, func(t *testing.T) {
			var gotFrom, gotTo string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if mode == "v1" && r.URL.Path == "/api/public/v2/observations" {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				gotFrom = r.URL.Query().Get("fromStartTime")
				gotTo = r.URL.Query().Get("toStartTime")
				if mode == "v2" {
					cur := r.URL.Query().Get("cursor")
					if cur == "" {
						_, _ = w.Write([]byte(`{"data":[{"id":"s1","traceId":"tr-win","type":"TOOL","name":"a","startTime":"2026-02-01T10:00:00Z","endTime":"2026-02-01T10:00:01Z"},{"id":"s2","traceId":"tr-win","type":"TOOL","name":"b","startTime":"2026-02-01T10:02:00Z","endTime":"2026-02-01T10:02:01Z"}],"meta":{"cursor":"next"}}`))
						return
					}
					_, _ = w.Write([]byte(`{"data":[{"id":"s2","traceId":"tr-win","type":"TOOL","name":"b","startTime":"2026-02-01T10:02:00Z","endTime":"2026-02-01T10:02:01Z"},{"id":"s3","traceId":"tr-win","type":"TOOL","name":"c","startTime":"2026-02-01T10:05:00Z","endTime":"2026-02-01T10:05:01Z"}],"meta":{"cursor":""}}`))
					return
				}
				page, _ := strconv.Atoi(r.URL.Query().Get("page"))
				if page == 1 {
					_, _ = w.Write([]byte(`{"data":[{"id":"s1","traceId":"tr-win","type":"TOOL","name":"a","startTime":"2026-02-01T10:00:00Z","endTime":"2026-02-01T10:00:01Z"},{"id":"s2","traceId":"tr-win","type":"TOOL","name":"b","startTime":"2026-02-01T10:02:00Z","endTime":"2026-02-01T10:02:01Z"}],"meta":{"page":1,"limit":100,"totalItems":4,"totalPages":2}}`))
					return
				}
				_, _ = w.Write([]byte(`{"data":[{"id":"s2","traceId":"tr-win","type":"TOOL","name":"b","startTime":"2026-02-01T10:02:00Z","endTime":"2026-02-01T10:02:01Z"},{"id":"s3","traceId":"tr-win","type":"TOOL","name":"c","startTime":"2026-02-01T10:05:00Z","endTime":"2026-02-01T10:05:01Z"}],"meta":{"page":2,"limit":100,"totalItems":4,"totalPages":2}}`))
			}))
			defer srv.Close()

			conn, err := NewLangfuseConnector(LangfuseConfig{
				BaseURL:    srv.URL,
				PublicKey:  pub,
				SecretKey:  sec,
				HTTPClient: srv.Client(),
			})
			if err != nil {
				t.Fatalf("NewLangfuseConnector: %v", err)
			}

			headers, err := conn.FetchHeadersWindow(context.Background(), "tr-win", from, to)
			if err != nil {
				t.Fatalf("FetchHeadersWindow: %v", err)
			}
			if gotFrom != from.Format(time.RFC3339Nano) || gotTo != to.Format(time.RFC3339Nano) {
				t.Fatalf("unexpected time params: from=%q to=%q", gotFrom, gotTo)
			}
			if len(headers) != 3 || headers[0].SpanID != "s1" || headers[1].SpanID != "s2" || headers[2].SpanID != "s3" {
				t.Fatalf("expected deduplicated [s1 s2 s3], got %+v", headers)
			}
		})
	}
}

func TestLangfuseV1TimeWindowBisectSharding(t *testing.T) {
	pub, sec := lfTestKeys()
	const totalSpans = 2400
	baseTime := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	type stubObs struct {
		ID    string
		Start time.Time
	}
	allObs := make([]stubObs, totalSpans)
	for i := 0; i < totalSpans; i++ {
		allObs[i] = stubObs{
			ID:    fmt.Sprintf("sp-%04d", i),
			Start: baseTime.Add(time.Duration(i) * 50 * time.Millisecond),
		}
	}

	var maxPageRequested atomic.Int32
	var windowedRequests atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if page <= 0 {
			page = 1
		}
		if limit <= 0 {
			limit = 100
		}
		for {
			prev := maxPageRequested.Load()
			if int32(page) <= prev || maxPageRequested.CompareAndSwap(prev, int32(page)) {
				break
			}
		}

		fromStr := r.URL.Query().Get("fromStartTime")
		toStr := r.URL.Query().Get("toStartTime")
		var fromT, toT time.Time
		if fromStr != "" {
			fromT, _ = time.Parse(time.RFC3339Nano, fromStr)
			windowedRequests.Add(1)
		}
		if toStr != "" {
			toT, _ = time.Parse(time.RFC3339Nano, toStr)
			windowedRequests.Add(1)
		}

		// Filter inclusively on both ends to exercise boundary SpanID deduplication.
		filtered := make([]stubObs, 0)
		for _, o := range allObs {
			if !fromT.IsZero() && o.Start.Before(fromT) {
				continue
			}
			if !toT.IsZero() && o.Start.After(toT) {
				continue
			}
			filtered = append(filtered, o)
		}
		total := len(filtered)
		totalPages := 0
		if total > 0 {
			totalPages = (total + limit - 1) / limit
		}
		startIdx := (page - 1) * limit
		endIdx := startIdx + limit
		if startIdx > total {
			startIdx = total
		}
		if endIdx > total {
			endIdx = total
		}
		slice := filtered[startIdx:endIdx]

		type wireObs struct {
			ID        string `json:"id"`
			TraceID   string `json:"traceId"`
			Type      string `json:"type"`
			Name      string `json:"name"`
			StartTime string `json:"startTime"`
			EndTime   string `json:"endTime"`
		}
		data := make([]wireObs, len(slice))
		for i, o := range slice {
			data[i] = wireObs{
				ID:        o.ID,
				TraceID:   "tr-shard",
				Type:      "TOOL",
				Name:      "work",
				StartTime: o.Start.Format(time.RFC3339Nano),
				EndTime:   o.Start.Add(10 * time.Millisecond).Format(time.RFC3339Nano),
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": data,
			"meta": map[string]any{
				"page":       page,
				"limit":      limit,
				"totalItems": total,
				"totalPages": totalPages,
			},
		})
	}))
	defer srv.Close()

	conn, err := NewLangfuseConnector(LangfuseConfig{
		BaseURL:    srv.URL,
		PublicKey:  pub,
		SecretKey:  sec,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseConnector: %v", err)
	}

	headers, err := conn.FetchHeaders(context.Background(), "tr-shard")
	if err != nil {
		t.Fatalf("FetchHeaders sharded: %v", err)
	}
	if len(headers) != totalSpans {
		t.Fatalf("expected %d unique sharded spans, got %d", totalSpans, len(headers))
	}
	if windowedRequests.Load() == 0 {
		t.Fatal("expected fromStartTime/toStartTime sharded requests")
	}
	if maxPageRequested.Load() > 20 {
		t.Fatalf("expected sharding to avoid deep OFFSET (>20 pages), got max page %d", maxPageRequested.Load())
	}
}

func TestLangfuseTriageRemoteV2AndV1Fallback(t *testing.T) {
	pub, sec := lfTestKeys()

	for _, tc := range []struct {
		name           string
		v2Unsupported  bool
		expectedV2Hits int32
		expectedV1Hits int32
	}{
		{name: "v2_metrics", v2Unsupported: false, expectedV2Hits: 2, expectedV1Hits: 0},
		{name: "v1_metrics_fallback", v2Unsupported: true, expectedV2Hits: 1, expectedV1Hits: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var v2Hits, v1Hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/public/v2/metrics":
					v2Hits.Add(1)
					if tc.v2Unsupported {
						w.WriteHeader(http.StatusNotFound)
						_, _ = w.Write([]byte(`{"message":"not found"}`))
						return
					}
				case "/api/public/metrics":
					v1Hits.Add(1)
				default:
					w.WriteHeader(http.StatusNotFound)
					return
				}

				var q lfMetricsQuery
				if err := json.Unmarshal([]byte(r.URL.Query().Get("query")), &q); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if q.View != "observations" {
					t.Errorf("expected observations view, got %q", q.View)
				}
				isErrFilter := false
				for _, f := range q.Filters {
					if f.Column == "level" && f.Value == "ERROR" {
						isErrFilter = true
					}
				}
				if isErrFilter {
					_, _ = w.Write([]byte(`{"data":[{"count_count":"7"}]}`))
					return
				}
				_, _ = w.Write([]byte(`{"data":[{"count_count":"15000","totalCost_sum":"12.345","inputTokens_sum":"500000","outputTokens_sum":"125000","totalTokens_sum":"625000","latency_p95":2.75}]}`))
			}))
			defer srv.Close()

			conn, err := NewLangfuseConnector(LangfuseConfig{
				BaseURL:    srv.URL,
				PublicKey:  pub,
				SecretKey:  sec,
				HTTPClient: srv.Client(),
			})
			if err != nil {
				t.Fatalf("NewLangfuseConnector: %v", err)
			}

			summary, err := conn.TriageRemote(context.Background(), "tr-metrics", RemoteTriageOptions{})
			if err != nil {
				t.Fatalf("TriageRemote: %v", err)
			}
			if !summary.Approximate {
				t.Fatal("expected Approximate=true on remote metrics summary")
			}
			if summary.TraceID != "tr-metrics" || summary.Source != "langfuse" {
				t.Fatalf("unexpected identity: %+v", summary)
			}
			if summary.SpanCount != 15000 || summary.ErrorCount != 7 {
				t.Fatalf("expected 15000 spans / 7 errors, got %d / %d", summary.SpanCount, summary.ErrorCount)
			}
			if math.Abs(summary.CostUSD-12.345) > 1e-6 {
				t.Fatalf("expected cost 12.345, got %f", summary.CostUSD)
			}
			if summary.Tokens.Input != 500000 || summary.Tokens.Output != 125000 {
				t.Fatalf("unexpected tokens: %+v", summary.Tokens)
			}
			if v2Hits.Load() != tc.expectedV2Hits || v1Hits.Load() != tc.expectedV1Hits {
				t.Fatalf("unexpected metrics hits: v2=%d v1=%d (want %d/%d)", v2Hits.Load(), v1Hits.Load(), tc.expectedV2Hits, tc.expectedV1Hits)
			}
		})
	}
}

func TestLangfuseProgressCallback(t *testing.T) {
	pub, sec := lfTestKeys()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.URL.Path == "/api/public/observations" {
			page := r.URL.Query().Get("page")
			switch page {
			case "1":
				_, _ = w.Write([]byte(`{"data":[{"id":"p1","traceId":"tr-prog","type":"SPAN","name":"s1","startTime":"2026-03-10T10:00:00Z","endTime":"2026-03-10T10:00:01Z"}],"meta":{"page":1,"limit":100,"totalItems":2,"totalPages":2}}`))
			default:
				_, _ = w.Write([]byte(`{"data":[{"id":"p2","traceId":"tr-prog","type":"SPAN","name":"s2","startTime":"2026-03-10T10:00:01Z","endTime":"2026-03-10T10:00:02Z"}],"meta":{"page":2,"limit":100,"totalItems":2,"totalPages":2}}`))
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	conn, err := NewLangfuseConnector(LangfuseConfig{
		BaseURL:    srv.URL,
		PublicKey:  pub,
		SecretKey:  sec,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseConnector: %v", err)
	}

	var mu sync.Mutex
	var events []FetchProgress
	ctx := WithProgress(context.Background(), func(p FetchProgress) {
		mu.Lock()
		events = append(events, p)
		mu.Unlock()
	})
	headers, err := conn.FetchHeaders(ctx, "tr-prog")
	if err != nil {
		t.Fatalf("FetchHeaders: %v", err)
	}
	if len(headers) != 2 {
		t.Fatalf("got %d headers, want 2", len(headers))
	}
	mu.Lock()
	defer mu.Unlock()
	if len(events) < 2 {
		t.Fatalf("expected >= 2 progress updates, got %d", len(events))
	}
	if events[len(events)-1].TotalPages != 2 || events[len(events)-1].Percent < 50 {
		t.Fatalf("unexpected final progress event: %+v", events[len(events)-1])
	}
}
