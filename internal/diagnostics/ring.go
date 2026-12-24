package diagnostics

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"
)

// RingBuffer stores a bounded, thread-safe history of scrubbed diagnostic events.
type RingBuffer struct {
	mu    sync.Mutex
	items []Event
	cap   int
	head  int
	count int
}

// NewRingBuffer creates a ring buffer with capacity cap (defaulting to DefaultRingCapacity if <= 0).
func NewRingBuffer(cap int) *RingBuffer {
	if cap <= 0 {
		cap = DefaultRingCapacity
	}
	return &RingBuffer{
		items: make([]Event, cap),
		cap:   cap,
	}
}

// Add scrubs an event, populates missing ID/timestamp fields, and appends it to the ring.
func (r *RingBuffer) Add(e Event) Event {
	scrubbed := sanitizeEvent(e)

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.count < r.cap {
		idx := (r.head + r.count) % r.cap
		r.items[idx] = scrubbed
		r.count++
	} else {
		r.items[r.head] = scrubbed
		r.head = (r.head + 1) % r.cap
	}
	return scrubbed
}

// List returns a copy of stored events in chronological order (oldest first).
func (r *RingBuffer) List() []Event {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]Event, r.count)
	for i := 0; i < r.count; i++ {
		out[i] = r.items[(r.head+i)%r.cap]
	}
	return out
}

// Clear removes all stored events from the ring buffer.
func (r *RingBuffer) Clear() {
	r.mu.Lock()
	defer r.mu.Unlock()

	for i := range r.items {
		r.items[i] = Event{}
	}
	r.head = 0
	r.count = 0
}

func sanitizeEvent(e Event) Event {
	if strings.TrimSpace(e.ID) == "" {
		e.ID = newRandomID()
	} else {
		e.ID = ScrubText(strings.TrimSpace(e.ID), 64)
	}
	if strings.TrimSpace(e.Timestamp) == "" {
		e.Timestamp = time.Now().UTC().Truncate(time.Second).Format(time.RFC3339)
	} else {
		e.Timestamp = strings.TrimSpace(e.Timestamp)
	}
	e.Surface = ScrubText(strings.TrimSpace(e.Surface), 64)
	e.Kind = ScrubText(strings.TrimSpace(e.Kind), 64)
	e.RouteOrCmd = ScrubText(strings.TrimSpace(e.RouteOrCmd), 256)
	e.Message = ScrubText(strings.TrimSpace(e.Message), 512)
	e.Stack = ScrubStack([]byte(e.Stack))
	e.Context.BackendKind = ScrubText(strings.TrimSpace(e.Context.BackendKind), 64)
	e.Context.SpanCountBucket = ScrubText(strings.TrimSpace(e.Context.SpanCountBucket), 32)
	e.Context.ActiveTab = ScrubText(strings.TrimSpace(e.Context.ActiveTab), 64)
	return e
}

func newRandomID() string {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("%016x", time.Now().UTC().UnixNano())
	}
	return hex.EncodeToString(buf[:])
}
