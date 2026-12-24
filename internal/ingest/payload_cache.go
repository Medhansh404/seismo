package ingest

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

const (
	payloadCacheDefaultMaxBytes int64 = 32 * 1024 * 1024
	payloadCacheDefaultTTL            = 15 * time.Minute
	payloadFetchDefaultConcur         = 6
	payloadPrefetchConcur             = 4
	payloadPrefetchTimeout            = 4 * time.Second
)

// PayloadCacheStats summarizes RAM-only payload cache occupancy and hit rates.
type PayloadCacheStats struct {
	Entries   int   `json:"entries"`
	Bytes     int64 `json:"bytes"`
	MaxBytes  int64 `json:"max_bytes"`
	Hits      int64 `json:"hits"`
	Misses    int64 `json:"misses"`
	Evictions int64 `json:"evictions"`
}

type payloadCacheEntry struct {
	key       string
	payload   RawPayload
	sizeBytes int64
	expiresAt time.Time
}

type flightCall struct {
	done chan struct{}
	val  RawPayload
	err  error
}

type flightGroup struct {
	mu    sync.Mutex
	calls map[string]*flightCall
}

func (g *flightGroup) isInFlight(key string) bool {
	g.mu.Lock()
	_, ok := g.calls[key]
	g.mu.Unlock()
	return ok
}

func (g *flightGroup) do(ctx context.Context, key string, fn func() (RawPayload, error)) (RawPayload, error) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*flightCall)
	}
	if existing, ok := g.calls[key]; ok {
		g.mu.Unlock()
		select {
		case <-existing.done:
			return cloneRawPayload(existing.val), existing.err
		case <-ctx.Done():
			return RawPayload{}, ctx.Err()
		}
	}
	c := &flightCall{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	c.val, c.err = fn()
	close(c.done)

	g.mu.Lock()
	delete(g.calls, key)
	g.mu.Unlock()

	return cloneRawPayload(c.val), c.err
}

// PayloadCache is an ephemeral RAM-only byte-LRU cache for Zoom 3 payloads.
type PayloadCache struct {
	mu        sync.Mutex
	maxBytes  int64
	curBytes  int64
	ttl       time.Duration
	entries   map[string]*list.Element
	lru       *list.List
	hits      int64
	misses    int64
	evictions int64

	flight flightGroup

	closeMu        sync.Mutex
	closed         bool
	prefetchCtx    context.Context
	prefetchCancel context.CancelFunc
	prefetchWG     sync.WaitGroup
}

// NewPayloadCache creates a RAM-only bounded byte-LRU payload cache.
func NewPayloadCache(maxBytes int64, ttl time.Duration) *PayloadCache {
	if maxBytes <= 0 {
		maxBytes = payloadCacheDefaultMaxBytes
	}
	if ttl <= 0 {
		ttl = payloadCacheDefaultTTL
	}
	pctx, cancel := context.WithCancel(context.Background())
	return &PayloadCache{
		maxBytes:       maxBytes,
		ttl:            ttl,
		entries:        make(map[string]*list.Element),
		lru:            list.New(),
		prefetchCtx:    pctx,
		prefetchCancel: cancel,
	}
}

func payloadCacheKey(ref model.PayloadRef) string {
	return ref.Backend + "\x00" + ref.TraceID + "\x00" + ref.SpanID
}

// Get retrieves a cached payload if present and unexpired, updating LRU recency.
func (c *PayloadCache) Get(ref model.PayloadRef) (RawPayload, bool) {
	if c == nil || ref.SpanID == "" {
		return RawPayload{}, false
	}
	key := payloadCacheKey(ref)
	now := time.Now()

	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.entries[key]
	if !ok {
		c.misses++
		return RawPayload{}, false
	}
	entry := elem.Value.(*payloadCacheEntry)
	if now.After(entry.expiresAt) {
		c.removeElementLocked(elem)
		c.misses++
		return RawPayload{}, false
	}
	c.lru.MoveToFront(elem)
	c.hits++
	return cloneRawPayload(entry.payload), true
}

func (c *PayloadCache) getNoStats(ref model.PayloadRef) (RawPayload, bool) {
	if c == nil || ref.SpanID == "" {
		return RawPayload{}, false
	}
	key := payloadCacheKey(ref)
	now := time.Now()

	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.entries[key]
	if !ok {
		return RawPayload{}, false
	}
	entry := elem.Value.(*payloadCacheEntry)
	if now.After(entry.expiresAt) {
		c.removeElementLocked(elem)
		return RawPayload{}, false
	}
	c.lru.MoveToFront(elem)
	return cloneRawPayload(entry.payload), true
}

func (c *PayloadCache) hasUnexpired(ref model.PayloadRef) bool {
	if c == nil || ref.SpanID == "" {
		return false
	}
	key := payloadCacheKey(ref)
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.entries[key]
	if !ok {
		return false
	}
	return !now.After(elem.Value.(*payloadCacheEntry).expiresAt)
}

// Put stores payload in RAM, evicting least-recently-used entries to stay within maxBytes.
func (c *PayloadCache) Put(ref model.PayloadRef, payload RawPayload) {
	if c == nil || ref.SpanID == "" {
		return
	}
	cloned := cloneRawPayload(payload)
	size := estimatePayloadBytes(cloned)
	if size > c.maxBytes {
		return
	}
	key := payloadCacheKey(ref)
	exp := time.Now().Add(c.ttl)

	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.entries[key]; ok {
		entry := elem.Value.(*payloadCacheEntry)
		c.curBytes -= entry.sizeBytes
		entry.payload = cloned
		entry.sizeBytes = size
		entry.expiresAt = exp
		c.curBytes += size
		c.lru.MoveToFront(elem)
	} else {
		entry := &payloadCacheEntry{
			key:       key,
			payload:   cloned,
			sizeBytes: size,
			expiresAt: exp,
		}
		elem := c.lru.PushFront(entry)
		c.entries[key] = elem
		c.curBytes += size
	}

	for c.curBytes > c.maxBytes && c.lru.Len() > 0 {
		oldest := c.lru.Back()
		c.removeElementLocked(oldest)
		c.evictions++
	}
}

func (c *PayloadCache) removeElementLocked(elem *list.Element) {
	entry := elem.Value.(*payloadCacheEntry)
	c.lru.Remove(elem)
	delete(c.entries, entry.key)
	c.curBytes -= entry.sizeBytes
}

// Stats returns a point-in-time snapshot of cache occupancy and hit/miss counters.
func (c *PayloadCache) Stats() PayloadCacheStats {
	if c == nil {
		return PayloadCacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return PayloadCacheStats{
		Entries:   c.lru.Len(),
		Bytes:     c.curBytes,
		MaxBytes:  c.maxBytes,
		Hits:      c.hits,
		Misses:    c.misses,
		Evictions: c.evictions,
	}
}

// Close cancels background prefetches, waits for them to drain, and clears RAM entries.
func (c *PayloadCache) Close() {
	if c == nil {
		return
	}
	c.closeMu.Lock()
	if c.closed {
		c.closeMu.Unlock()
		return
	}
	c.closed = true
	cancel := c.prefetchCancel
	c.closeMu.Unlock()

	if cancel != nil {
		cancel()
	}
	c.prefetchWG.Wait()

	c.mu.Lock()
	c.entries = make(map[string]*list.Element)
	c.lru.Init()
	c.curBytes = 0
	c.mu.Unlock()
}

// FetchPayloadWindow retrieves payloads for refs via cache, BatchPayloadFetcher, or bounded workers.
func FetchPayloadWindow(ctx context.Context, conn Connector, cache *PayloadCache, refs []model.PayloadRef, concurrency int) (map[string]RawPayload, map[string]error, int, int) {
	payloads := make(map[string]RawPayload, len(refs))
	fetchErrs := make(map[string]error)
	if len(refs) == 0 {
		return payloads, fetchErrs, 0, 0
	}

	deduped := make([]model.PayloadRef, 0, len(refs))
	seen := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if ref.SpanID == "" {
			continue
		}
		if _, ok := seen[ref.SpanID]; ok {
			continue
		}
		seen[ref.SpanID] = struct{}{}
		deduped = append(deduped, ref)
	}

	var missing []model.PayloadRef
	cacheHits := 0
	cacheMisses := 0
	for _, ref := range deduped {
		if cache != nil {
			if cached, ok := cache.Get(ref); ok {
				payloads[ref.SpanID] = cached
				cacheHits++
				continue
			}
		}
		cacheMisses++
		missing = append(missing, ref)
	}

	if len(missing) == 0 {
		return payloads, fetchErrs, cacheHits, cacheMisses
	}
	if conn == nil {
		err := errors.New("connector is nil")
		for _, ref := range missing {
			fetchErrs[ref.SpanID] = err
		}
		return payloads, fetchErrs, cacheHits, cacheMisses
	}

	if batcher, ok := conn.(BatchPayloadFetcher); ok && len(missing) > 1 {
		batchRes, err := batcher.FetchPayloads(ctx, missing)
		for _, ref := range missing {
			if p, found := batchRes[ref.SpanID]; found {
				if p.SpanID == "" {
					p.SpanID = ref.SpanID
				}
				payloads[ref.SpanID] = p
				if cache != nil {
					cache.Put(ref, p)
				}
			} else if err != nil {
				fetchErrs[ref.SpanID] = err
			}
		}
		return payloads, fetchErrs, cacheHits, cacheMisses
	}

	if concurrency <= 0 {
		concurrency = payloadFetchDefaultConcur
	}
	if concurrency > len(missing) {
		concurrency = len(missing)
	}

	jobs := make(chan model.PayloadRef, len(missing))
	for _, ref := range missing {
		jobs <- ref
	}
	close(jobs)

	var mu sync.Mutex
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			for ref := range jobs {
				if ctx.Err() != nil {
					mu.Lock()
					fetchErrs[ref.SpanID] = ctx.Err()
					mu.Unlock()
					continue
				}
				p, err := fetchSingleWithFlight(ctx, conn, cache, ref)
				mu.Lock()
				if err != nil {
					fetchErrs[ref.SpanID] = err
				} else {
					if p.SpanID == "" {
						p.SpanID = ref.SpanID
					}
					payloads[ref.SpanID] = p
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	return payloads, fetchErrs, cacheHits, cacheMisses
}

func fetchSingleWithFlight(ctx context.Context, conn Connector, cache *PayloadCache, ref model.PayloadRef) (RawPayload, error) {
	if cache == nil {
		return conn.FetchPayload(ctx, ref)
	}
	key := payloadCacheKey(ref)
	return cache.flight.do(ctx, key, func() (RawPayload, error) {
		if cached, ok := cache.getNoStats(ref); ok {
			return cached, nil
		}
		p, err := conn.FetchPayload(ctx, ref)
		if err != nil {
			return RawPayload{}, err
		}
		if p.SpanID == "" {
			p.SpanID = ref.SpanID
		}
		cache.Put(ref, p)
		return p, nil
	})
}

// PrefetchAsync warms cache in the background for refs not already cached or in flight.
func PrefetchAsync(conn Connector, cache *PayloadCache, refs []model.PayloadRef) {
	if conn == nil || cache == nil || len(refs) == 0 {
		return
	}

	toFetch := make([]model.PayloadRef, 0, len(refs))
	seen := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if ref.SpanID == "" {
			continue
		}
		key := payloadCacheKey(ref)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		if cache.hasUnexpired(ref) || cache.flight.isInFlight(key) {
			continue
		}
		toFetch = append(toFetch, ref)
	}
	if len(toFetch) == 0 {
		return
	}

	cache.closeMu.Lock()
	if cache.closed {
		cache.closeMu.Unlock()
		return
	}
	cache.prefetchWG.Add(1)
	parentCtx := cache.prefetchCtx
	cache.closeMu.Unlock()

	go func() {
		defer cache.prefetchWG.Done()
		ctx, cancel := context.WithTimeout(parentCtx, payloadPrefetchTimeout)
		defer cancel()

		if batcher, ok := conn.(BatchPayloadFetcher); ok && len(toFetch) > 1 {
			if batchRes, err := batcher.FetchPayloads(ctx, toFetch); err == nil {
				for _, ref := range toFetch {
					if p, ok := batchRes[ref.SpanID]; ok {
						if p.SpanID == "" {
							p.SpanID = ref.SpanID
						}
						cache.Put(ref, p)
					}
				}
			}
			return
		}

		workers := payloadPrefetchConcur
		if workers > len(toFetch) {
			workers = len(toFetch)
		}
		jobs := make(chan model.PayloadRef, len(toFetch))
		for _, ref := range toFetch {
			jobs <- ref
		}
		close(jobs)

		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				for ref := range jobs {
					if ctx.Err() != nil {
						return
					}
					_, _ = fetchSingleWithFlight(ctx, conn, cache, ref)
				}
			}()
		}
		wg.Wait()
	}()
}

func estimatePayloadBytes(p RawPayload) int64 {
	n := int64(128 + len(p.SpanID) + len(p.Input) + len(p.Output) + len(p.StatusMessage) + len(p.RawJSON))
	for k, v := range p.Metadata {
		n += int64(len(k) + len(v) + 16)
	}
	return n
}

func cloneRawPayload(p RawPayload) RawPayload {
	out := p
	if len(p.Metadata) > 0 {
		out.Metadata = make(map[string]string, len(p.Metadata))
		for k, v := range p.Metadata {
			out.Metadata[k] = v
		}
	}
	if len(p.RawJSON) > 0 {
		out.RawJSON = append([]byte(nil), p.RawJSON...)
	}
	return out
}
