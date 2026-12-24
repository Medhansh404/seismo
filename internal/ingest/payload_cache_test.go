package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

type mockPayloadConnector struct {
	delay     time.Duration
	payloads  map[string]RawPayload
	errs      map[string]error
	calls     atomic.Int64
	spanCalls sync.Map
}

func (m *mockPayloadConnector) Name() string { return "mock" }
func (m *mockPayloadConnector) ListTraces(context.Context, ListOptions) ([]TraceMeta, error) {
	return nil, nil
}
func (m *mockPayloadConnector) FetchHeaders(context.Context, string) ([]model.SpanHeader, error) {
	return nil, nil
}
func (m *mockPayloadConnector) FetchPayload(ctx context.Context, ref model.PayloadRef) (RawPayload, error) {
	m.calls.Add(1)
	v, _ := m.spanCalls.LoadOrStore(ref.SpanID, new(atomic.Int64))
	v.(*atomic.Int64).Add(1)
	if m.delay > 0 {
		select {
		case <-time.After(m.delay):
		case <-ctx.Done():
			return RawPayload{}, ctx.Err()
		}
	}
	if err, ok := m.errs[ref.SpanID]; ok {
		return RawPayload{}, err
	}
	if p, ok := m.payloads[ref.SpanID]; ok {
		return p, nil
	}
	return RawPayload{SpanID: ref.SpanID, Input: "in-" + ref.SpanID, Output: "out-" + ref.SpanID}, nil
}

type mockBatchConnector struct {
	mockPayloadConnector
	batchCalls atomic.Int64
}

func (m *mockBatchConnector) FetchPayloads(ctx context.Context, refs []model.PayloadRef) (map[string]RawPayload, error) {
	m.batchCalls.Add(1)
	out := make(map[string]RawPayload, len(refs))
	var firstErr error
	for _, ref := range refs {
		if err, ok := m.errs[ref.SpanID]; ok {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if p, ok := m.payloads[ref.SpanID]; ok {
			out[ref.SpanID] = p
		} else {
			out[ref.SpanID] = RawPayload{SpanID: ref.SpanID, Input: "batch-in-" + ref.SpanID}
		}
	}
	return out, firstErr
}

func TestPayloadCacheLRUEvictionAndTTL(t *testing.T) {
	cache := NewPayloadCache(600, 50*time.Millisecond)
	defer cache.Close()

	r1 := model.PayloadRef{Backend: "lf", TraceID: "t1", SpanID: "s1"}
	r2 := model.PayloadRef{Backend: "lf", TraceID: "t1", SpanID: "s2"}
	r3 := model.PayloadRef{Backend: "lf", TraceID: "t1", SpanID: "s3"}

	cache.Put(r1, RawPayload{SpanID: "s1", Input: strings.Repeat("a", 120), Metadata: map[string]string{"k": "v"}})
	cache.Put(r2, RawPayload{SpanID: "s2", Input: strings.Repeat("b", 120)})

	// Touch r1 so r2 becomes least-recently used.
	got1, ok := cache.Get(r1)
	if !ok {
		t.Fatalf("expected hit for r1")
	}
	// Mutating returned metadata must not mutate cached entry.
	got1.Metadata["k"] = "mutated"
	got1Again, _ := cache.Get(r1)
	if got1Again.Metadata["k"] != "v" {
		t.Fatalf("cache entry mutated through returned copy")
	}

	// Inserting r3 should evict r2 (LRU) to stay within 600B.
	cache.Put(r3, RawPayload{SpanID: "s3", Input: strings.Repeat("c", 120)})
	if _, ok := cache.Get(r2); ok {
		t.Fatalf("expected r2 to be evicted as LRU")
	}
	if _, ok := cache.Get(r1); !ok {
		t.Fatalf("expected r1 to remain cached")
	}
	st := cache.Stats()
	if st.Evictions == 0 || st.Bytes > st.MaxBytes {
		t.Fatalf("unexpected stats after eviction: %+v", st)
	}

	// Wait for TTL expiry.
	time.Sleep(65 * time.Millisecond)
	if _, ok := cache.Get(r1); ok {
		t.Fatalf("expected r1 to expire after TTL")
	}
}

func TestFetchPayloadWindowSingleflightAndBatcher(t *testing.T) {
	t.Run("singleflight_coalescing", func(t *testing.T) {
		conn := &mockPayloadConnector{delay: 25 * time.Millisecond}
		cache := NewPayloadCache(0, 0)
		defer cache.Close()

		ref := model.PayloadRef{Backend: "mock", TraceID: "t1", SpanID: "shared-span"}
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				res, errs, _, _ := FetchPayloadWindow(context.Background(), conn, cache, []model.PayloadRef{ref}, 4)
				if len(errs) != 0 || res["shared-span"].Input != "in-shared-span" {
					t.Errorf("unexpected result: res=%+v errs=%+v", res, errs)
				}
			}()
		}
		wg.Wait()

		if got := conn.calls.Load(); got != 1 {
			t.Fatalf("expected singleflight to coalesce 8 callers into 1 fetch, got %d", got)
		}
	})

	t.Run("miss_stats_not_double_counted", func(t *testing.T) {
		conn := &mockPayloadConnector{}
		cache := NewPayloadCache(0, 0)
		defer cache.Close()

		refs := []model.PayloadRef{
			{Backend: "mock", TraceID: "t1", SpanID: "m1"},
			{Backend: "mock", TraceID: "t1", SpanID: "m2"},
		}
		_, errs, hits, misses := FetchPayloadWindow(context.Background(), conn, cache, refs, 2)
		if len(errs) != 0 || hits != 0 || misses != 2 {
			t.Fatalf("unexpected fetch result: hits=%d misses=%d errs=%+v", hits, misses, errs)
		}
		if st := cache.Stats(); st.Misses != 2 || st.Hits != 0 {
			t.Fatalf("expected exact Stats() Misses=2 Hits=0 without double-counting, got %+v", st)
		}
	})

	t.Run("batch_fetcher_and_partial_errors", func(t *testing.T) {
		conn := &mockBatchConnector{
			mockPayloadConnector: mockPayloadConnector{
				errs: map[string]error{"s2": errors.New("backend 404")},
			},
		}
		cache := NewPayloadCache(0, 0)
		defer cache.Close()

		refs := []model.PayloadRef{
			{Backend: "b", TraceID: "t1", SpanID: "s1"},
			{Backend: "b", TraceID: "t1", SpanID: "s2"},
			{Backend: "b", TraceID: "t1", SpanID: "s3"},
		}
		res, errs, hits, misses := FetchPayloadWindow(context.Background(), conn, cache, refs, 4)
		if conn.batchCalls.Load() != 1 {
			t.Fatalf("expected 1 batch call, got %d", conn.batchCalls.Load())
		}
		if hits != 0 || misses != 3 {
			t.Fatalf("got hits=%d misses=%d, want 0/3", hits, misses)
		}
		if len(res) != 2 || errs["s2"] == nil {
			t.Fatalf("unexpected batch result: res=%+v errs=%+v", res, errs)
		}

		// Second call for s1 and s3 should hit RAM cache with zero backend calls.
		_, _, hits2, misses2 := FetchPayloadWindow(context.Background(), conn, cache, []model.PayloadRef{refs[0], refs[2]}, 4)
		if hits2 != 2 || misses2 != 0 || conn.batchCalls.Load() != 1 {
			t.Fatalf("expected 2 cache hits and no extra batch call, got hits=%d misses=%d batchCalls=%d", hits2, misses2, conn.batchCalls.Load())
		}
	})
}

func TestPrefetchAsyncWarmsCacheAndDrainsOnClose(t *testing.T) {
	conn := &mockPayloadConnector{delay: 10 * time.Millisecond}
	cache := NewPayloadCache(0, 0)

	refs := make([]model.PayloadRef, 6)
	for i := range refs {
		refs[i] = model.PayloadRef{Backend: "mock", TraceID: "t1", SpanID: fmt.Sprintf("pf-%d", i)}
	}

	PrefetchAsync(conn, cache, refs)

	// Wait briefly for background prefetch to populate cache.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cache.Stats().Entries == len(refs) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	res, errs, hits, misses := FetchPayloadWindow(context.Background(), conn, cache, refs, 4)
	if len(errs) != 0 || len(res) != len(refs) || hits != len(refs) || misses != 0 {
		t.Fatalf("expected full prefetch hit: len=%d hits=%d misses=%d errs=%+v", len(res), hits, misses, errs)
	}

	// Close must drain cleanly and ignore subsequent PrefetchAsync calls.
	cache.Close()
	PrefetchAsync(conn, cache, refs)
	if cache.Stats().Entries != 0 {
		t.Fatalf("expected cleared cache after Close, got %d entries", cache.Stats().Entries)
	}
}
