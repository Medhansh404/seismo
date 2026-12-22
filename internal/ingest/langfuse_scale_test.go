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

	"github.com/Medhansh404/seismo/internal/model"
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
	const totalSpans = 75
	all := makeV1MockObs(totalSpans, "tr-aimd-v1", 0, 0)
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

		writeV1PagedSlice(w, all, page, limit, totalSpans)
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
	if len(headers) != totalSpans {
		t.Fatalf("expected %d headers, got %d", totalSpans, len(headers))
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

	ckptDir := filepath.Join(t.TempDir(), "ckpt")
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

	headers, err := conn.FetchHeaders(context.Background(), "tr-shard")
	if err != nil {
		t.Fatalf("FetchHeaders: %v", err)
	}
	if len(headers) != totalSpans {
		t.Fatalf("expected %d unique spans, got %d", totalSpans, len(headers))
	}
	if windowedRequests.Load() != 0 {
		t.Fatalf("expected 0 eager sharded window probes, got %d", windowedRequests.Load())
	}
	if maxPageRequested.Load() < 24 {
		t.Fatalf("expected direct pagination up to page 24, got max page %d", maxPageRequested.Load())
	}
	entries, err := os.ReadDir(ckptDir)
	if err != nil {
		t.Fatalf("ReadDir checkpoint dir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected checkpoint cleanup on completion, found %d files", len(entries))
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
		{name: "v2_metrics", v2Unsupported: false, expectedV2Hits: 3, expectedV1Hits: 0},
		{name: "v1_metrics_fallback", v2Unsupported: true, expectedV2Hits: 1, expectedV1Hits: 3},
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

func TestLangfuseV1ConcurrentCheckpointResumeAndPartialHeaders(t *testing.T) {
	pub, sec := lfTestKeys()
	ckptDir := filepath.Join(t.TempDir(), "ckpt")
	const totalSpans = 500
	all := makeV1MockObs(totalSpans, "tr-v1-ckpt", 0, 0)
	var failPage4 atomic.Bool
	failPage4.Store(true)

	var mu sync.Mutex
	requestedPages := make([]int, 0)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.URL.Path != "/api/public/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit <= 0 {
			limit = lfPageLimit
		}
		mu.Lock()
		requestedPages = append(requestedPages, page)
		mu.Unlock()
		if page == 4 && failPage4.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("hard error page 4"))
			return
		}
		writeV1PagedSlice(w, all, page, limit, totalSpans)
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

	_, err = conn.FetchHeaders(context.Background(), "tr-v1-ckpt")
	if err == nil {
		t.Fatal("expected partial fetch error when page 4 fails")
	}
	var partial *PartialFetchError
	if !errors.As(err, &partial) {
		t.Fatalf("expected *PartialFetchError, got %T (%v)", err, err)
	}
	if len(partial.Headers) == 0 || partial.Fetched != len(partial.Headers) || partial.TotalSpans != totalSpans {
		t.Fatalf("expected preserved partial headers and TotalSpans=%d, got fetched=%d len=%d total=%d", totalSpans, partial.Fetched, len(partial.Headers), partial.TotalSpans)
	}

	failPage4.Store(false)
	mu.Lock()
	requestedPages = nil
	mu.Unlock()

	headers, err := conn.FetchHeaders(context.Background(), "tr-v1-ckpt")
	if err != nil {
		t.Fatalf("resume FetchHeaders: %v", err)
	}
	if len(headers) != totalSpans {
		t.Fatalf("expected %d resumed headers, got %d", totalSpans, len(headers))
	}
	mu.Lock()
	for _, p := range requestedPages {
		if p == 1 {
			t.Fatalf("resume should not re-fetch already checkpointed page 1, got %v", requestedPages)
		}
	}
	mu.Unlock()

	rem, err := os.ReadDir(ckptDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(rem) != 0 {
		t.Fatalf("expected checkpoint files removed on completion, found %d", len(rem))
	}
}

func TestLangfuseAIMDV1WorkerRegrowth(t *testing.T) {
	a := newLFAIMD()
	if got := a.v1Concurrency(); got != lfMaxConcurrentPages {
		t.Fatalf("initial v1Concurrency=%d want %d", got, lfMaxConcurrentPages)
	}
	a.onShrinkV1(a.v1Limit())
	if got := a.v1Concurrency(); got != 1 {
		t.Fatalf("after shrink v1Concurrency=%d want 1", got)
	}
	for step := 2; step <= lfMaxConcurrentPages; step++ {
		for i := 0; i < lfAIMDGrowAfterSuccesses; i++ {
			a.onSuccessV1()
		}
		if got := a.v1Concurrency(); got != step {
			t.Fatalf("after regrowth step %d: v1Concurrency=%d want %d", step, got, step)
		}
	}
}

func TestLangfuseTriageRemoteEnrichedSpanIDs(t *testing.T) {
	pub, sec := lfTestKeys()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/public/v2/metrics" || r.URL.Path == "/api/public/v2/observations":
			w.WriteHeader(http.StatusNotFound)
		case r.URL.Path == "/api/public/metrics":
			var q lfMetricsQuery
			_ = json.Unmarshal([]byte(r.URL.Query().Get("query")), &q)
			if len(q.Dimensions) > 0 && q.Dimensions[0].Field == "name" {
				_, _ = w.Write([]byte(`{"data":[{"name":"heavy_llm","totalTokens_sum":"900000","totalCost_sum":"4.5","count_count":"10"},{"name":"small_tool","totalTokens_sum":"100","totalCost_sum":"0.01","count_count":"5"}]}`))
				return
			}
			for _, f := range q.Filters {
				if f.Column == "level" && f.Value == "ERROR" {
					_, _ = w.Write([]byte(`{"data":[{"count_count":"2"}]}`))
					return
				}
			}
			_, _ = w.Write([]byte(`{"data":[{"count_count":"33736","totalCost_sum":"12.5","inputTokens_sum":"1000000","outputTokens_sum":"200000","totalTokens_sum":"1200000","latency_p95":3.2}]}`))
		case r.URL.Path == "/api/public/observations":
			if r.URL.Query().Get("level") == "ERROR" {
				_, _ = w.Write([]byte(`{"data":[{"id":"err-span-1","traceId":"tr-enrich","type":"TOOL","name":"db_query","level":"ERROR","statusMessage":"connection reset","startTime":"2026-03-10T10:00:01Z","endTime":"2026-03-10T10:00:02Z"}],"meta":{"page":1,"totalPages":1,"totalItems":1}}`))
				return
			}
			if r.URL.Query().Get("name") == "heavy_llm" {
				_, _ = w.Write([]byte(`{"data":[{"id":"hot-span-1","traceId":"tr-enrich","type":"GENERATION","name":"heavy_llm","startTime":"2026-03-10T10:00:03Z","endTime":"2026-03-10T10:00:09Z"}],"meta":{"page":1,"totalPages":1,"totalItems":1}}`))
				return
			}
			_, _ = w.Write([]byte(`{"data":[],"meta":{"page":1,"totalPages":1,"totalItems":0}}`))
		case r.URL.Path == "/api/public/observations/err-span-1":
			_, _ = w.Write([]byte(`{"id":"err-span-1","traceId":"tr-enrich","name":"db_query","input":{"sql":"SELECT 1"},"output":{"err":"connection reset"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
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

	summary, err := conn.TriageRemote(context.Background(), "tr-enrich", RemoteTriageOptions{})
	if err != nil {
		t.Fatalf("TriageRemote: %v", err)
	}
	var errSpanID, hotSpanID string
	for _, a := range summary.Anomalies {
		if a.Kind == model.AnomalyFirstRootError && a.SpanID != "" {
			errSpanID = a.SpanID
		}
		if a.Kind == model.AnomalyTokenCliff && a.SpanID != "" {
			hotSpanID = a.SpanID
		}
	}
	if errSpanID != "err-span-1" || hotSpanID != "hot-span-1" {
		t.Fatalf("expected enriched span IDs err-span-1 and hot-span-1, got anomalies=%+v", summary.Anomalies)
	}

	raw, err := conn.FetchPayload(context.Background(), model.PayloadRef{TraceID: "tr-enrich", SpanID: errSpanID})
	if err != nil {
		t.Fatalf("FetchPayload on bookmarked error span: %v", err)
	}
	if !strings.Contains(raw.Output, "connection reset") {
		t.Fatalf("unexpected payload output: %q", raw.Output)
	}
}

func TestLangfuseEstimateFetchV1AndV2(t *testing.T) {
	pub, sec := lfTestKeys()

	v1Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(`{"data":[{"id":"s1","traceId":"tr-est","type":"SPAN","name":"a","startTime":"2026-03-10T10:00:00Z","endTime":"2026-03-10T10:00:01Z"}],"meta":{"page":1,"limit":1,"totalItems":33736,"totalPages":33736}}`))
	}))
	defer v1Srv.Close()

	v1Conn, err := NewLangfuseConnector(LangfuseConfig{BaseURL: v1Srv.URL, PublicKey: pub, SecretKey: sec, HTTPClient: v1Srv.Client()})
	if err != nil {
		t.Fatalf("NewLangfuseConnector v1: %v", err)
	}
	est, err := v1Conn.EstimateFetch(context.Background(), "tr-est")
	if err != nil {
		t.Fatalf("EstimateFetch v1: %v", err)
	}
	if est.APIMode != "v1" || est.TotalSpans != 33736 || est.TotalPages != 338 || est.Estimated <= time.Minute {
		t.Fatalf("unexpected v1 estimate: %+v", est)
	}

	v2Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"id":"s1","traceId":"tr-est","type":"SPAN","name":"a","startTime":"2026-03-10T10:00:00Z","endTime":"2026-03-10T10:00:01Z"}],"meta":{"cursor":""}}`))
	}))
	defer v2Srv.Close()

	v2Conn, err := NewLangfuseConnector(LangfuseConfig{BaseURL: v2Srv.URL, PublicKey: pub, SecretKey: sec, HTTPClient: v2Srv.Client()})
	if err != nil {
		t.Fatalf("NewLangfuseConnector v2: %v", err)
	}
	est2, err := v2Conn.EstimateFetch(context.Background(), "tr-est")
	if err != nil {
		t.Fatalf("EstimateFetch v2: %v", err)
	}
	if est2.APIMode != "v2" {
		t.Fatalf("unexpected v2 estimate: %+v", est2)
	}
}

func makeV1MockObs(total int, traceID string, errStart, errEnd int) []map[string]any {
	base := time.Date(2026, 3, 15, 12, 0, 0, 0, time.UTC)
	obs := make([]map[string]any, total)
	for i := 0; i < total; i++ {
		level := "DEFAULT"
		statusMsg := ""
		if i >= errStart && i < errEnd {
			level = "ERROR"
			statusMsg = fmt.Sprintf("err-%d", i)
		}
		start := base.Add(time.Duration(total-i) * time.Millisecond)
		obs[i] = map[string]any{
			"id":            fmt.Sprintf("sp-%05d", i),
			"traceId":       traceID,
			"type":          "TOOL",
			"name":          fmt.Sprintf("op-%d", i),
			"level":         level,
			"statusMessage": statusMsg,
			"startTime":     start.Format(time.RFC3339Nano),
			"endTime":       start.Add(time.Millisecond).Format(time.RFC3339Nano),
		}
	}
	return obs
}

func writeV1PagedSlice(w http.ResponseWriter, all []map[string]any, page, limit, reportedTotal int) {
	total := len(all)
	if reportedTotal <= 0 {
		reportedTotal = total
	}
	totalPages := 0
	if reportedTotal > 0 && limit > 0 {
		totalPages = (reportedTotal + limit - 1) / limit
	}
	startIdx := (page - 1) * limit
	endIdx := startIdx + limit
	if startIdx < 0 {
		startIdx = 0
	}
	if startIdx > total {
		startIdx = total
	}
	if endIdx > total {
		endIdx = total
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"data": all[startIdx:endIdx],
		"meta": map[string]any{
			"page":       page,
			"limit":      limit,
			"totalItems": reportedTotal,
			"totalPages": totalPages,
		},
	})
}

func TestLangfuseV1AIMDShrinkRegrowNoHoles(t *testing.T) {
	pub, sec := lfTestKeys()
	const totalSpans = 650
	all := makeV1MockObs(totalSpans, "tr-no-holes", 310, 349)

	var mu sync.Mutex
	seenLimits := make(map[int]int)
	var failStep atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		mu.Lock()
		seenLimits[limit]++
		mu.Unlock()

		// Force 100 -> 50 -> 25 -> 10 on chunk 2, then let AIMD regrow back to 100.
		if page >= 2 && limit > 10 && failStep.Load() < 3 {
			if (limit == 100 && failStep.CompareAndSwap(0, 1)) ||
				(limit == 50 && failStep.CompareAndSwap(1, 2)) ||
				(limit == 25 && failStep.CompareAndSwap(2, 3)) {
				w.WriteHeader(http.StatusGatewayTimeout)
				_, _ = w.Write([]byte("504 timeout"))
				return
			}
		}
		writeV1PagedSlice(w, all, page, limit, totalSpans)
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

	headers, err := conn.FetchHeaders(context.Background(), "tr-no-holes")
	if err != nil {
		t.Fatalf("FetchHeaders: %v", err)
	}
	if len(headers) != totalSpans {
		t.Fatalf("got %d unique spans, want %d", len(headers), totalSpans)
	}
	errCount := 0
	for _, h := range headers {
		if h.Status == model.SpanStatusError {
			errCount++
		}
	}
	if errCount != 39 {
		t.Fatalf("got %d ERROR spans, want 39", errCount)
	}

	allowed := map[int]bool{100: true, 50: true, 25: true, 10: true}
	mu.Lock()
	defer mu.Unlock()
	for lim := range seenLimits {
		if !allowed[lim] {
			t.Fatalf("saw non-divisor v1 limit %d; all seen=%v", lim, seenLimits)
		}
	}
	if seenLimits[10] == 0 || seenLimits[25] == 0 || seenLimits[50] == 0 {
		t.Fatalf("expected full shrink+regrow ladder traversal, saw=%v", seenLimits)
	}
}

func TestLangfuseV1504StormAndStaleShrinkGuard(t *testing.T) {
	a := newLFAIMD()
	// 4 in-flight workers at limit=100 hitting one 504 burst must only shrink once (100 -> 50).
	lim1, floor1 := a.onShrinkV1(100)
	lim2, floor2 := a.onShrinkV1(100)
	lim3, floor3 := a.onShrinkV1(100)
	lim4, floor4 := a.onShrinkV1(100)
	if lim1 != 50 || lim2 != 50 || lim3 != 50 || lim4 != 50 {
		t.Fatalf("stale shrink cascade detected: got [%d %d %d %d], want all 50", lim1, lim2, lim3, lim4)
	}
	if floor1 || floor2 || floor3 || floor4 {
		t.Fatal("expected wasAtFloor=false when shrinking from 100")
	}

	// End-to-end 504 storm across concurrent workers must still recover 100% of spans.
	pub, sec := lfTestKeys()
	const totalSpans = 800
	all := makeV1MockObs(totalSpans, "tr-storm", 0, 0)
	var reqCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		n := reqCount.Add(1)
		if n >= 2 && n <= 5 && limit == 100 {
			w.WriteHeader(http.StatusGatewayTimeout)
			_, _ = w.Write([]byte("504 burst"))
			return
		}
		writeV1PagedSlice(w, all, page, limit, totalSpans)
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

	headers, err := conn.FetchHeaders(context.Background(), "tr-storm")
	if err != nil {
		t.Fatalf("FetchHeaders storm: %v", err)
	}
	if len(headers) != totalSpans {
		t.Fatalf("got %d spans after 504 storm, want %d", len(headers), totalSpans)
	}
}

func TestLangfuseV1DynamicConcurrencyDropAndRegrowth(t *testing.T) {
	pub, sec := lfTestKeys()
	const totalSpans = 1400
	all := makeV1MockObs(totalSpans, "tr-conc", 0, 0)

	var inFlight atomic.Int32
	var shrank atomic.Bool
	var afterShrinkSuccesses atomic.Int32
	var maxInFlightDuringThrottle atomic.Int32
	var maxInFlightAfterRegrow atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))

		// Trigger a single 504 on page 1 at limit=100 so v1Workers drops to 1 before pool starts.
		if page == 1 && limit == 100 && shrank.CompareAndSwap(false, true) {
			w.WriteHeader(http.StatusGatewayTimeout)
			_, _ = w.Write([]byte("504 on page 1"))
			return
		}

		cur := inFlight.Add(1)
		defer inFlight.Add(-1)

		succ := afterShrinkSuccesses.Load()
		if shrank.Load() {
			if succ < lfAIMDGrowAfterSuccesses {
				for {
					prev := maxInFlightDuringThrottle.Load()
					if cur <= prev || maxInFlightDuringThrottle.CompareAndSwap(prev, cur) {
						break
					}
				}
			} else if succ >= lfAIMDGrowAfterSuccesses+2 {
				for {
					prev := maxInFlightAfterRegrow.Load()
					if cur <= prev || maxInFlightAfterRegrow.CompareAndSwap(prev, cur) {
						break
					}
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
		writeV1PagedSlice(w, all, page, limit, totalSpans)
		if shrank.Load() {
			afterShrinkSuccesses.Add(1)
		}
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

	headers, err := conn.FetchHeaders(context.Background(), "tr-conc")
	if err != nil {
		t.Fatalf("FetchHeaders: %v", err)
	}
	if len(headers) != totalSpans {
		t.Fatalf("got %d spans, want %d", len(headers), totalSpans)
	}
	if got := maxInFlightDuringThrottle.Load(); got != 1 {
		t.Fatalf("expected maxInFlight=1 while throttled, got %d", got)
	}
	if got := maxInFlightAfterRegrow.Load(); got < 2 {
		t.Fatalf("expected concurrency to regrow >= 2 mid-run, got maxInFlight=%d", got)
	}
}

func TestLangfuseV1CheckpointResumeAcrossShrinks(t *testing.T) {
	pub, sec := lfTestKeys()
	ckptDir := filepath.Join(t.TempDir(), "ckpt")
	const totalSpans = 400
	all := makeV1MockObs(totalSpans, "tr-ckpt-shrink", 0, 0)

	var failChunk3 atomic.Bool
	failChunk3.Store(true)
	var shrunkOnce atomic.Bool
	var mu sync.Mutex
	seenOffsets := make([]int, 0)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		off := (page - 1) * limit
		mu.Lock()
		seenOffsets = append(seenOffsets, off)
		mu.Unlock()

		if off == 100 && limit == 100 && shrunkOnce.CompareAndSwap(false, true) {
			w.WriteHeader(http.StatusGatewayTimeout)
			_, _ = w.Write([]byte("504 chunk 2"))
			return
		}
		if off >= 200 && off < 300 && failChunk3.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("hard fail chunk 3"))
			return
		}
		writeV1PagedSlice(w, all, page, limit, totalSpans)
	}))
	defer srv.Close()

	store, err := newLFCheckpointStore(ckptDir, srv.URL, "tr-ckpt-shrink")
	if err != nil {
		t.Fatalf("newLFCheckpointStore: %v", err)
	}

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
	conn.sleepFn = lfNoSleep

	// First run hits 504 on chunk 2, fails on chunk 3, and saves checkpoint.
	_, err = conn.FetchHeaders(context.Background(), "tr-ckpt-shrink")
	var partial *PartialFetchError
	if !errors.As(err, &partial) {
		t.Fatalf("expected *PartialFetchError, got %v", err)
	}
	if partial.TotalSpans != totalSpans || partial.Fetched == 0 {
		t.Fatalf("unexpected partial metadata: fetched=%d total=%d", partial.Fetched, partial.TotalSpans)
	}

	// Verify on-disk checkpoint records ChunkSize=100.
	_, savedCkpt, err := store.load()
	if err != nil || savedCkpt == nil {
		t.Fatalf("load checkpoint: ckpt=%v err=%v", savedCkpt, err)
	}
	if savedCkpt.ChunkSize != lfPageLimit {
		t.Fatalf("expected checkpoint chunkSize=%d, got %+v", lfPageLimit, savedCkpt)
	}

	// Heal chunk 3 and resume; all 400 spans must be recovered and checkpoint cleaned up.
	failChunk3.Store(false)
	mu.Lock()
	seenOffsets = nil
	mu.Unlock()

	headers, err := conn.FetchHeaders(context.Background(), "tr-ckpt-shrink")
	if err != nil {
		t.Fatalf("resume FetchHeaders: %v", err)
	}
	if len(headers) != totalSpans {
		t.Fatalf("got %d resumed spans, want %d", len(headers), totalSpans)
	}
	mu.Lock()
	for _, off := range seenOffsets {
		if off == 0 {
			t.Fatalf("resume should not re-fetch already completed chunk 1, saw offsets %v", seenOffsets)
		}
	}
	mu.Unlock()

	rem, err := os.ReadDir(ckptDir)
	if err != nil || len(rem) != 0 {
		t.Fatalf("expected empty checkpoint dir after completion, got %d files (err=%v)", len(rem), err)
	}
}

func TestLangfuseV1PermanentHoleRefusalAndRetryUnion(t *testing.T) {
	pub, sec := lfTestKeys()
	ckptDir := filepath.Join(t.TempDir(), "ckpt")
	const totalSpans = 300
	all := makeV1MockObs(totalSpans, "tr-hole", 0, 0)

	// Run 1 drops 110..119; run 2 restores them while dropping 0..4 to verify .part.jsonl union.
	var runPhase atomic.Int32
	runPhase.Store(1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		dataset := make([]map[string]any, len(all))
		copy(dataset, all)
		if runPhase.Load() == 1 {
			for i := 110; i < 120; i++ {
				dataset[i] = dataset[i-10]
			}
		} else {
			for i := 0; i < 5; i++ {
				dataset[i] = dataset[i+5]
			}
		}
		writeV1PagedSlice(w, dataset, page, limit, totalSpans)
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

	_, err = conn.FetchHeaders(context.Background(), "tr-hole")
	var partial *PartialFetchError
	if !errors.As(err, &partial) {
		t.Fatalf("expected *PartialFetchError on permanent hole, got %v", err)
	}
	if partial.Fetched != 290 || partial.TotalSpans != 300 {
		t.Fatalf("got Fetched=%d TotalSpans=%d, want 290/300", partial.Fetched, partial.TotalSpans)
	}

	// Checkpoint must be retained with CompletedPages reset so retry unions cleanly.
	store, _ := newLFCheckpointStore(ckptDir, srv.URL, "tr-hole")
	prefix, ckpt, err := store.load()
	if err != nil || ckpt == nil {
		t.Fatalf("expected retained checkpoint after mismatch, got ckpt=%v err=%v", ckpt, err)
	}
	if len(ckpt.CompletedPages) != 0 {
		t.Fatalf("expected CompletedPages reset on mismatch, got %v", ckpt.CompletedPages)
	}
	if len(lfDedupeHeaders(prefix)) != 290 {
		t.Fatalf("expected 290 preserved spans in .part.jsonl, got %d", len(lfDedupeHeaders(prefix)))
	}

	// Retry in phase 2: union of .part.jsonl (has 0..4) + phase 2 (has 110..119) = 300!
	runPhase.Store(2)
	headers, err := conn.FetchHeaders(context.Background(), "tr-hole")
	if err != nil {
		t.Fatalf("retry union FetchHeaders: %v", err)
	}
	if len(headers) != totalSpans {
		t.Fatalf("got %d spans after retry union, want %d", len(headers), totalSpans)
	}
}

func TestLangfuseV1LiveGrowthHeadTailRecovery(t *testing.T) {
	pub, sec := lfTestKeys()
	initial := makeV1MockObs(250, "tr-grow", 0, 0)
	// Simulate 30 new spans prepended at the head (descending order) after chunk 1.
	grown := make([]map[string]any, 0, 280)
	for i := 0; i < 30; i++ {
		grown = append(grown, map[string]any{
			"id":        fmt.Sprintf("new-%03d", i),
			"traceId":   "tr-grow",
			"type":      "TOOL",
			"name":      "new-op",
			"startTime": time.Date(2026, 3, 15, 13, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano),
			"endTime":   time.Date(2026, 3, 15, 13, 0, 1, 0, time.UTC).Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano),
		})
	}
	grown = append(grown, initial...)

	var servedPage1 atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if page == 1 && servedPage1.CompareAndSwap(false, true) {
			writeV1PagedSlice(w, initial, page, limit, len(initial))
			return
		}
		writeV1PagedSlice(w, grown, page, limit, len(grown))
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

	headers, err := conn.FetchHeaders(context.Background(), "tr-grow")
	if err != nil {
		t.Fatalf("FetchHeaders live growth: %v", err)
	}
	if len(headers) != len(grown) {
		t.Fatalf("got %d spans after live-growth recovery, want %d", len(headers), len(grown))
	}
}

func TestLangfuseV1MonotonicUniqueProgress(t *testing.T) {
	pub, sec := lfTestKeys()
	const totalSpans = 900
	all := makeV1MockObs(totalSpans, "tr-mono", 0, 0)
	var shrunk atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if page == 3 && limit == 100 && shrunk.CompareAndSwap(false, true) {
			w.WriteHeader(http.StatusGatewayTimeout)
			_, _ = w.Write([]byte("504"))
			return
		}
		// Reverse-stagger delays to maximize out-of-order completion pressure.
		if page > 1 && page < 10 {
			time.Sleep(time.Duration(10-page) * time.Millisecond)
		}
		writeV1PagedSlice(w, all, page, limit, totalSpans)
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

	var mu sync.Mutex
	var events []FetchProgress
	ctx := WithProgress(context.Background(), func(p FetchProgress) {
		mu.Lock()
		events = append(events, p)
		mu.Unlock()
	})

	headers, err := conn.FetchHeaders(ctx, "tr-mono")
	if err != nil {
		t.Fatalf("FetchHeaders: %v", err)
	}
	if len(headers) != totalSpans {
		t.Fatalf("got %d spans, want %d", len(headers), totalSpans)
	}

	mu.Lock()
	defer mu.Unlock()
	maxSpans := 0
	maxPages := 0
	for i, ev := range events {
		if ev.SpansFetched > 0 {
			if ev.SpansFetched < maxSpans {
				t.Fatalf("progress SpansFetched regressed at event %d: %d -> %d", i, maxSpans, ev.SpansFetched)
			}
			maxSpans = ev.SpansFetched
		}
		if ev.PagesFetched > 0 {
			if ev.PagesFetched < maxPages {
				t.Fatalf("progress PagesFetched regressed at event %d: %d -> %d", i, maxPages, ev.PagesFetched)
			}
			maxPages = ev.PagesFetched
		}
	}
	if maxSpans != totalSpans {
		t.Fatalf("final reported SpansFetched=%d want %d", maxSpans, totalSpans)
	}
}

func TestLangfuseV1ServerLimitCapWithAIMDShrink(t *testing.T) {
	pub, sec := lfTestKeys()
	const totalSpans = 250
	all := makeV1MockObs(totalSpans, "tr-cap-shrink", 0, 0)

	var mu sync.Mutex
	var seenEffectiveLimits []int

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit <= 0 || limit > 50 {
			limit = 50
		}
		offset := (page - 1) * limit
		mu.Lock()
		seenEffectiveLimits = append(seenEffectiveLimits, limit)
		mu.Unlock()

		// Inject 504 on chunk 3 at capped limit=50 until AIMD shrinks below 50.
		if limit == 50 && offset >= 100 && offset < 150 {
			w.WriteHeader(http.StatusGatewayTimeout)
			_, _ = w.Write([]byte("504 chunk 3"))
			return
		}
		writeV1PagedSlice(w, all, page, limit, totalSpans)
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

	headers, err := conn.FetchHeaders(context.Background(), "tr-cap-shrink")
	if err != nil {
		t.Fatalf("FetchHeaders server limit cap: %v", err)
	}
	if len(headers) != totalSpans {
		t.Fatalf("got %d spans, want %d", len(headers), totalSpans)
	}

	seen := make(map[string]int, len(headers))
	for _, h := range headers {
		seen[h.SpanID]++
	}
	if len(seen) != totalSpans {
		t.Fatalf("got %d unique spans, want %d", len(seen), totalSpans)
	}
	for i := 0; i < totalSpans; i++ {
		id := fmt.Sprintf("sp-%05d", i)
		if seen[id] != 1 {
			t.Fatalf("span %s count=%d, want 1", id, seen[id])
		}
	}

	mu.Lock()
	defer mu.Unlock()
	sawBelow50 := false
	for _, lim := range seenEffectiveLimits {
		if lim < 50 {
			sawBelow50 = true
			break
		}
	}
	if !sawBelow50 {
		t.Fatalf("expected AIMD to shrink below 50, saw effective limits %v", seenEffectiveLimits)
	}
}

func TestLangfuseV1MidFetchCapDiscoveryAfterPage1Shrink(t *testing.T) {
	pub, sec := lfTestKeys()
	const totalSpans = 600
	all := makeV1MockObs(totalSpans, "tr-mid-cap", 0, 0)

	var shrankPage1 atomic.Bool
	var mu sync.Mutex
	var seenReqLimits []int

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		reqLimit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		mu.Lock()
		seenReqLimits = append(seenReqLimits, reqLimit)
		mu.Unlock()

		// Force a single 504 on page 1 so page 1 succeeds at limit=50 == server cap.
		if page == 1 && reqLimit == 100 && shrankPage1.CompareAndSwap(false, true) {
			w.WriteHeader(http.StatusGatewayTimeout)
			_, _ = w.Write([]byte("504 page 1"))
			return
		}
		limit := reqLimit
		if limit <= 0 || limit > 50 {
			limit = 50
		}
		writeV1PagedSlice(w, all, page, limit, totalSpans)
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

	headers, err := conn.FetchHeaders(context.Background(), "tr-mid-cap")
	if err != nil {
		t.Fatalf("FetchHeaders mid-fetch cap discovery: %v", err)
	}
	if len(headers) != totalSpans {
		t.Fatalf("got %d spans, want %d", len(headers), totalSpans)
	}

	seen := make(map[string]int, len(headers))
	for _, h := range headers {
		seen[h.SpanID]++
	}
	if len(seen) != totalSpans {
		t.Fatalf("got %d unique spans, want %d", len(seen), totalSpans)
	}
	for i := 0; i < totalSpans; i++ {
		id := fmt.Sprintf("sp-%05d", i)
		if seen[id] != 1 {
			t.Fatalf("span %s count=%d, want 1", id, seen[id])
		}
	}

	mu.Lock()
	defer mu.Unlock()
	saw50 := false
	sawRegrow100 := false
	for _, lim := range seenReqLimits {
		if lim == 50 {
			saw50 = true
		} else if saw50 && lim == 100 {
			sawRegrow100 = true
			break
		}
	}
	if !sawRegrow100 {
		t.Fatalf("expected AIMD to regrow to 100 after page-1 shrink, saw reqLimits=%v", seenReqLimits)
	}
}
