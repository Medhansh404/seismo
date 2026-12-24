package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

const (
	storeDefaultMaxTraces = 100
	storeDefaultTTL       = time.Hour
)

type storeEntry struct {
	traceID   string
	createdAt time.Time
	updatedAt time.Time
	headers   []model.SpanHeader
	headerIdx map[string]int
	payloads  map[string]RawPayload
}

// MemoryStore is an ephemeral, bounded, thread-safe in-memory trace store.
type MemoryStore struct {
	mu        sync.RWMutex
	maxTraces int
	ttl       time.Duration
	now       func() time.Time
	traces    map[string]*storeEntry
	order     []string
}

// NewMemoryStore creates an in-memory trace store with default capacity and TTL.
func NewMemoryStore(maxTraces int, ttl time.Duration) *MemoryStore {
	if maxTraces <= 0 {
		maxTraces = storeDefaultMaxTraces
	}
	if ttl <= 0 {
		ttl = storeDefaultTTL
	}
	return &MemoryStore{
		maxTraces: maxTraces,
		ttl:       ttl,
		now:       time.Now,
		traces:    make(map[string]*storeEntry),
	}
}

// Name returns the connector identifier for MemoryStore.
func (s *MemoryStore) Name() string {
	return "memory"
}

// AddSpans upserts span headers and lazy payloads for a trace, enforcing TTL and capacity.
func (s *MemoryStore) AddSpans(traceID string, headers []model.SpanHeader, payloads map[string]RawPayload) {
	if traceID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	s.storePruneExpiredLocked(now)

	entry, ok := s.traces[traceID]
	if !ok {
		entry = &storeEntry{
			traceID:   traceID,
			createdAt: now,
			updatedAt: now,
			headerIdx: make(map[string]int),
			payloads:  make(map[string]RawPayload),
		}
		s.traces[traceID] = entry
		s.order = append(s.order, traceID)
	} else {
		entry.updatedAt = now
	}

	for _, h := range headers {
		cloned := storeCloneHeader(h)
		if cloned.TraceID == "" {
			cloned.TraceID = traceID
		}
		if cloned.Payload.Backend == "" {
			cloned.Payload.Backend = "memory"
		}
		if cloned.Payload.TraceID == "" {
			cloned.Payload.TraceID = traceID
		}
		if cloned.Payload.SpanID == "" {
			cloned.Payload.SpanID = cloned.SpanID
		}
		if idx, exists := entry.headerIdx[cloned.SpanID]; exists {
			entry.headers[idx] = cloned
		} else {
			entry.headerIdx[cloned.SpanID] = len(entry.headers)
			entry.headers = append(entry.headers, cloned)
		}
	}

	for spanID, p := range payloads {
		cloned := storeClonePayload(p)
		if cloned.SpanID == "" {
			cloned.SpanID = spanID
		}
		entry.payloads[spanID] = cloned
	}

	s.storeEvictOldestLocked()
}

// ListTraces returns metadata for live traces matching opts, newest first.
func (s *MemoryStore) ListTraces(ctx context.Context, opts ListOptions) ([]TraceMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	now := s.now()
	s.mu.RLock()
	hasExpired := s.storeHasExpiredLocked(now)
	var metas []TraceMeta
	for _, entry := range s.traces {
		if s.storeIsExpired(entry, now) {
			continue
		}
		if opts.Project != "" && !storeMatchesProject(entry.headers, opts.Project) {
			continue
		}
		meta := storeBuildMeta(entry)
		if !opts.Since.IsZero() && meta.StartTime.Before(opts.Since) {
			continue
		}
		metas = append(metas, meta)
	}
	s.mu.RUnlock()

	if hasExpired {
		s.storePruneExpired()
	}

	sort.Slice(metas, func(i, j int) bool {
		if !metas[i].StartTime.Equal(metas[j].StartTime) {
			return metas[i].StartTime.After(metas[j].StartTime)
		}
		return metas[i].TraceID < metas[j].TraceID
	})
	if opts.Limit > 0 && len(metas) > opts.Limit {
		metas = metas[:opts.Limit]
	}
	return metas, nil
}

// FetchHeaders returns a cloned, time-ordered slice of span headers for traceID.
func (s *MemoryStore) FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	now := s.now()
	s.mu.RLock()
	entry, ok := s.traces[traceID]
	if !ok {
		s.mu.RUnlock()
		return nil, fmt.Errorf("trace %q not found", traceID)
	}
	if s.storeIsExpired(entry, now) {
		s.mu.RUnlock()
		s.storePruneExpired()
		return nil, fmt.Errorf("trace %q not found", traceID)
	}
	out := make([]model.SpanHeader, len(entry.headers))
	for i, h := range entry.headers {
		out[i] = storeCloneHeader(h)
	}
	s.mu.RUnlock()

	storeSortHeaders(out)
	return out, nil
}

// FetchPayload returns the unredacted Zoom 3 payload for a span reference.
func (s *MemoryStore) FetchPayload(ctx context.Context, ref model.PayloadRef) (RawPayload, error) {
	if err := ctx.Err(); err != nil {
		return RawPayload{}, err
	}

	now := s.now()
	s.mu.RLock()
	entry, ok := s.traces[ref.TraceID]
	if !ok {
		s.mu.RUnlock()
		return RawPayload{}, fmt.Errorf("trace %q not found", ref.TraceID)
	}
	if s.storeIsExpired(entry, now) {
		s.mu.RUnlock()
		s.storePruneExpired()
		return RawPayload{}, fmt.Errorf("trace %q not found", ref.TraceID)
	}
	payload, exists := entry.payloads[ref.SpanID]
	if !exists {
		s.mu.RUnlock()
		return RawPayload{}, fmt.Errorf("payload for span %q in trace %q not found", ref.SpanID, ref.TraceID)
	}
	cloned := storeClonePayload(payload)
	s.mu.RUnlock()

	return cloned, nil
}

var _ BatchPayloadFetcher = (*MemoryStore)(nil)

// FetchPayloads returns cloned payloads for refs under a single read lock.
func (s *MemoryStore) FetchPayloads(ctx context.Context, refs []model.PayloadRef) (map[string]RawPayload, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	now := s.now()
	out := make(map[string]RawPayload, len(refs))
	hasExpired := false

	s.mu.RLock()
	for _, ref := range refs {
		if ref.TraceID == "" || ref.SpanID == "" {
			continue
		}
		entry, ok := s.traces[ref.TraceID]
		if !ok {
			continue
		}
		if s.storeIsExpired(entry, now) {
			hasExpired = true
			continue
		}
		if payload, exists := entry.payloads[ref.SpanID]; exists {
			out[ref.SpanID] = storeClonePayload(payload)
		}
	}
	s.mu.RUnlock()

	if hasExpired {
		s.storePruneExpired()
	}
	return out, nil
}

// ExportJSONL writes all span headers of traceID as newline-delimited JSON.
func (s *MemoryStore) ExportJSONL(traceID string, w io.Writer) error {
	headers, err := s.FetchHeaders(context.Background(), traceID)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(w)
	for _, h := range headers {
		if err := enc.Encode(h); err != nil {
			return err
		}
	}
	return nil
}

func (s *MemoryStore) storeIsExpired(entry *storeEntry, now time.Time) bool {
	return now.Sub(entry.updatedAt) >= s.ttl
}

func (s *MemoryStore) storeHasExpiredLocked(now time.Time) bool {
	for _, entry := range s.traces {
		if s.storeIsExpired(entry, now) {
			return true
		}
	}
	return false
}

func (s *MemoryStore) storePruneExpired() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.storePruneExpiredLocked(s.now())
}

func (s *MemoryStore) storePruneExpiredLocked(now time.Time) {
	if len(s.order) == 0 {
		return
	}
	kept := s.order[:0]
	for _, id := range s.order {
		entry, ok := s.traces[id]
		if !ok {
			continue
		}
		if s.storeIsExpired(entry, now) {
			delete(s.traces, id)
			continue
		}
		kept = append(kept, id)
	}
	s.order = kept
}

func (s *MemoryStore) storeEvictOldestLocked() {
	for len(s.traces) > s.maxTraces && len(s.order) > 0 {
		oldest := s.order[0]
		s.order = s.order[1:]
		delete(s.traces, oldest)
	}
}

func storeBuildMeta(entry *storeEntry) TraceMeta {
	meta := TraceMeta{
		TraceID:   entry.traceID,
		Source:    "memory",
		StartTime: entry.createdAt,
		SpanCount: len(entry.headers),
	}
	if len(entry.headers) == 0 {
		return meta
	}

	var earliest time.Time
	var earliestName string
	var rootName string
	for _, h := range entry.headers {
		meta.CostUSD += h.CostUSD
		if h.Status == model.SpanStatusError {
			meta.ErrorCount++
		}
		if !h.StartTime.IsZero() && (earliest.IsZero() || h.StartTime.Before(earliest)) {
			earliest = h.StartTime
			earliestName = h.Name
		}
		if rootName == "" && h.ParentSpanID == "" && h.Name != "" {
			rootName = h.Name
		}
	}
	if !earliest.IsZero() {
		meta.StartTime = earliest
	}
	if rootName != "" {
		meta.Name = rootName
	} else {
		meta.Name = earliestName
	}
	return meta
}

func storeMatchesProject(headers []model.SpanHeader, project string) bool {
	for _, h := range headers {
		if h.Attributes["service.name"] == project || h.Attributes["project"] == project {
			return true
		}
	}
	return false
}

func storeCloneHeader(h model.SpanHeader) model.SpanHeader {
	if h.Attributes != nil {
		attrs := make(map[string]string, len(h.Attributes))
		for k, v := range h.Attributes {
			attrs[k] = v
		}
		h.Attributes = attrs
	}
	return h
}

func storeClonePayload(p RawPayload) RawPayload {
	if p.Metadata != nil {
		meta := make(map[string]string, len(p.Metadata))
		for k, v := range p.Metadata {
			meta[k] = v
		}
		p.Metadata = meta
	}
	if p.RawJSON != nil {
		p.RawJSON = append(json.RawMessage(nil), p.RawJSON...)
	}
	return p
}

func storeSortHeaders(headers []model.SpanHeader) {
	sort.Slice(headers, func(i, j int) bool {
		if !headers[i].StartTime.Equal(headers[j].StartTime) {
			return headers[i].StartTime.Before(headers[j].StartTime)
		}
		return headers[i].SpanID < headers[j].SpanID
	})
}
