package ingest

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

const (
	lfAIMDFloor              = 10
	lfAIMDMaxFloorFailures   = 3
	lfAIMDGrowAfterSuccesses = 5
	lfAIMDGrowFactor         = 1.25
	lfAIMDMaxBackoff         = 5 * time.Second
)

var (
	lfV2Ladder = []int{1000, 500, 250, 100, 50, 10}
	lfV1Ladder = []int{100, 50, 25, 10}
)

type lfAIMD struct {
	mu          sync.Mutex
	v2Cur       int
	v1Cur       int
	v2Successes int
	v1Successes int
	v1Workers   int
	v1InFlight  int
	v1Cond      *sync.Cond
}

func newLFAIMD() *lfAIMD {
	a := &lfAIMD{
		v2Cur:     lfV2PageLimit,
		v1Cur:     lfPageLimit,
		v1Workers: lfMaxConcurrentPages,
	}
	a.v1Cond = sync.NewCond(&a.mu)
	return a
}

func (a *lfAIMD) v2Limit() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.v2Cur
}

func (a *lfAIMD) v1Limit() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.v1Cur
}

func (a *lfAIMD) v1Concurrency() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.v1Workers
}

func (a *lfAIMD) onShrinkV2() (int, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.v2Successes = 0
	a.v1Workers = 1
	if a.v2Cur <= lfAIMDFloor {
		a.v2Cur = lfAIMDFloor
		return a.v2Cur, true
	}
	a.v2Cur = lfNextLowerRung(a.v2Cur, lfV2Ladder)
	return a.v2Cur, false
}

func (a *lfAIMD) acquireV1Slot(ctx context.Context) error {
	stop := context.AfterFunc(ctx, func() {
		a.mu.Lock()
		a.v1Cond.Broadcast()
		a.mu.Unlock()
	})
	defer stop()

	a.mu.Lock()
	defer a.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		allowed := a.v1Workers
		if allowed < 1 {
			allowed = 1
		}
		if a.v1InFlight < allowed {
			a.v1InFlight++
			return nil
		}
		a.v1Cond.Wait()
	}
}

func (a *lfAIMD) releaseV1Slot() {
	a.mu.Lock()
	if a.v1InFlight > 0 {
		a.v1InFlight--
	}
	a.v1Cond.Broadcast()
	a.mu.Unlock()
}

func (a *lfAIMD) onShrinkV1(attemptedLimit int) (int, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.v1Successes = 0
	a.v1Workers = 1
	// Ignore stale in-flight workers whose limit was already superseded by a shrink.
	if attemptedLimit > 0 && attemptedLimit > a.v1Cur {
		return a.v1Cur, false
	}
	if a.v1Cur <= lfAIMDFloor {
		a.v1Cur = lfAIMDFloor
		return a.v1Cur, true
	}
	a.v1Cur = lfNextLowerRung(a.v1Cur, lfV1Ladder)
	return a.v1Cur, false
}

func (a *lfAIMD) onSuccessV2() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.v2Successes++
	if a.v2Successes >= lfAIMDGrowAfterSuccesses {
		a.v2Successes = 0
		a.v2Cur = lfGrowLimit(a.v2Cur, lfV2PageLimit)
	}
}

func (a *lfAIMD) onSuccessV1() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.v1Successes++
	if a.v1Successes >= lfAIMDGrowAfterSuccesses {
		a.v1Successes = 0
		a.v1Cur = lfNextHigherRung(a.v1Cur, lfV1Ladder)
		if a.v1Workers < lfMaxConcurrentPages {
			a.v1Workers++
			a.v1Cond.Broadcast()
		}
	}
}

func lfNextLowerRung(cur int, ladder []int) int {
	for _, rung := range ladder {
		if rung < cur {
			return rung
		}
	}
	return lfAIMDFloor
}

func lfNextHigherRung(cur int, ladder []int) int {
	for i := len(ladder) - 1; i >= 0; i-- {
		if ladder[i] > cur {
			return ladder[i]
		}
	}
	if len(ladder) > 0 {
		return ladder[0]
	}
	return cur
}

func lfGrowLimit(cur, max int) int {
	if cur >= max {
		return max
	}
	next := int(float64(cur) * lfAIMDGrowFactor)
	if next <= cur {
		next = cur + 1
	}
	if next > max {
		return max
	}
	return next
}

func lfIsShrinkableErr(parentCtx context.Context, err error) bool {
	if err == nil {
		return false
	}
	var httpErr *lfHTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode == http.StatusBadGateway ||
			httpErr.StatusCode == http.StatusGatewayTimeout ||
			httpErr.StatusCode == 524
	}
	if parentCtx.Err() != nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func lfAIMDBackoff(attempt int) time.Duration {
	shift := attempt
	if shift > 4 {
		shift = 4
	}
	base := (500 * time.Millisecond) << shift
	if base > lfAIMDMaxBackoff {
		base = lfAIMDMaxBackoff
	}
	jitterRange := base / 2
	if jitterRange <= 0 {
		return base
	}
	d := base - jitterRange/2 + time.Duration(rand.Int64N(int64(jitterRange)))
	if d > lfAIMDMaxBackoff {
		return lfAIMDMaxBackoff
	}
	if d < 0 {
		return 0
	}
	return d
}

func lfWrapPartial(headers []model.SpanHeader, totalSpans int, err error) error {
	if err == nil || len(headers) == 0 {
		return err
	}
	var partial *PartialFetchError
	if errors.As(err, &partial) {
		return err
	}
	return &PartialFetchError{
		Fetched:    len(headers),
		TotalSpans: totalSpans,
		Headers:    headers,
		Cause:      err,
	}
}

func (c *LangfuseConnector) sleep(ctx context.Context, d time.Duration) error {
	if c.sleepFn != nil {
		return c.sleepFn(ctx, d)
	}
	return lfSleepCtx(ctx, d)
}

func (c *LangfuseConnector) fetchV2PageAIMD(ctx context.Context, traceID, fields, cursor string, from, to time.Time) ([]model.SpanHeader, lfPageMeta, error) {
	floorFailures := 0
	for attempt := 0; ; attempt++ {
		limit := c.aimd.v2Limit()
		q := url.Values{}
		q.Set("traceId", traceID)
		q.Set("fields", fields)
		q.Set("limit", strconv.Itoa(limit))
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		if !from.IsZero() {
			q.Set("fromStartTime", from.UTC().Format(time.RFC3339Nano))
		}
		if !to.IsZero() {
			q.Set("toStartTime", to.UTC().Format(time.RFC3339Nano))
		}
		headers, meta, err := c.fetchObservationPage(ctx, "/api/public/v2/observations?"+q.Encode(), traceID)
		if err == nil {
			c.aimd.onSuccessV2()
			return headers, meta, nil
		}
		if !lfIsShrinkableErr(ctx, err) {
			return nil, lfPageMeta{}, err
		}
		nextLim, wasAtFloor := c.aimd.onShrinkV2()
		ReportProgress(ctx, FetchProgress{
			Phase:    "fetching",
			TraceID:  traceID,
			Backend:  c.Name(),
			Percent:  -1,
			PageSize: nextLim,
			Message:  fmt.Sprintf("Upstream slow/504 — retrying with page size %d", nextLim),
		})
		if wasAtFloor {
			floorFailures++
			if floorFailures >= lfAIMDMaxFloorFailures {
				return nil, lfPageMeta{}, err
			}
		}
		if err := c.sleep(ctx, lfAIMDBackoff(attempt)); err != nil {
			return nil, lfPageMeta{}, err
		}
	}
}

func (c *LangfuseConnector) fetchV1OffsetAIMD(ctx context.Context, traceID string, offset int, from, to time.Time) ([]model.SpanHeader, lfPageMeta, int, error) {
	floorFailures := 0
	for attempt := 0; ; attempt++ {
		if err := c.aimd.acquireV1Slot(ctx); err != nil {
			return nil, lfPageMeta{}, 0, err
		}
		limit := c.aimd.v1Limit()
		reqPage := offset/limit + 1
		headers, meta, err := c.fetchV1Page(ctx, traceID, reqPage, limit, from, to)
		c.aimd.releaseV1Slot()
		if err == nil {
			c.aimd.onSuccessV1()
			return headers, meta, limit, nil
		}
		if !lfIsShrinkableErr(ctx, err) {
			return nil, lfPageMeta{}, limit, err
		}
		nextLim, wasAtFloor := c.aimd.onShrinkV1(limit)
		ReportProgress(ctx, FetchProgress{
			Phase:    "fetching",
			TraceID:  traceID,
			Backend:  c.Name(),
			Percent:  -1,
			PageSize: nextLim,
			Message:  fmt.Sprintf("Upstream slow/504 — retrying with page size %d", nextLim),
		})
		if wasAtFloor {
			floorFailures++
			if floorFailures >= lfAIMDMaxFloorFailures {
				return nil, lfPageMeta{}, limit, err
			}
		}
		if err := c.sleep(ctx, lfAIMDBackoff(attempt)); err != nil {
			return nil, lfPageMeta{}, limit, err
		}
	}
}

func (c *LangfuseConnector) fetchV1FixedPageAIMD(ctx context.Context, traceID string, page int, from, to time.Time) ([]model.SpanHeader, lfPageMeta, int, error) {
	floorFailures := 0
	for attempt := 0; ; attempt++ {
		if err := c.aimd.acquireV1Slot(ctx); err != nil {
			return nil, lfPageMeta{}, 0, err
		}
		limit := c.aimd.v1Limit()
		headers, meta, err := c.fetchV1Page(ctx, traceID, page, limit, from, to)
		c.aimd.releaseV1Slot()
		if err == nil {
			c.aimd.onSuccessV1()
			return headers, meta, limit, nil
		}
		if !lfIsShrinkableErr(ctx, err) {
			return nil, lfPageMeta{}, limit, err
		}
		nextLim, wasAtFloor := c.aimd.onShrinkV1(limit)
		ReportProgress(ctx, FetchProgress{
			Phase:    "fetching",
			TraceID:  traceID,
			Backend:  c.Name(),
			Percent:  -1,
			PageSize: nextLim,
			Message:  fmt.Sprintf("Upstream slow/504 — retrying with page size %d", nextLim),
		})
		if wasAtFloor {
			floorFailures++
			if floorFailures >= lfAIMDMaxFloorFailures {
				return nil, lfPageMeta{}, limit, err
			}
		}
		if err := c.sleep(ctx, lfAIMDBackoff(attempt)); err != nil {
			return nil, lfPageMeta{}, limit, err
		}
	}
}

func (c *LangfuseConnector) fetchV1Chunk(ctx context.Context, traceID string, startOff, endOff, initialPos int, isLastUnknownTotal bool, from, to time.Time, onSubPage func([]model.SpanHeader, lfPageMeta, int)) ([]model.SpanHeader, lfPageMeta, int, error) {
	pos := initialPos
	if pos < startOff {
		pos = startOff
	}
	var chunkHeaders []model.SpanHeader
	var lastMeta lfPageMeta
	var lastLimit int
	for pos < endOff {
		hdrs, meta, usedLimit, err := c.fetchV1OffsetAIMD(ctx, traceID, pos, from, to)
		if err != nil {
			return chunkHeaders, lastMeta, lastLimit, err
		}
		lastMeta = meta
		lastLimit = usedLimit
		reqPage := pos/usedLimit + 1
		pageStart := (reqPage - 1) * usedLimit
		pageEnd := reqPage * usedLimit
		chunkHeaders = append(chunkHeaders, hdrs...)
		if onSubPage != nil {
			onSubPage(hdrs, meta, usedLimit)
		}
		if len(hdrs) == 0 {
			if isLastUnknownTotal {
				break
			}
			return chunkHeaders, lastMeta, lastLimit, fmt.Errorf("langfuse v1 early EOF at offset %d (expected through %d)", pos, endOff)
		}
		actualEnd := pageStart + len(hdrs)
		if len(hdrs) < usedLimit {
			if isLastUnknownTotal {
				break
			}
			if actualEnd < endOff {
				return chunkHeaders, lastMeta, lastLimit, fmt.Errorf("langfuse v1 short page at offset %d: got %d rows for limit %d (expected through %d)", pos, len(hdrs), usedLimit, endOff)
			}
		}
		pos = pageEnd
	}
	return chunkHeaders, lastMeta, lastLimit, nil
}

func (c *LangfuseConnector) fetchV1UnknownTotal(ctx context.Context, traceID string, prefix []model.SpanHeader, startPos int, from, to time.Time, ckpt *lfCheckpointStore) ([]model.SpanHeader, error) {
	headers := append([]model.SpanHeader(nil), prefix...)
	seenIDs := make(map[string]struct{}, len(headers))
	unkeyed := 0
	for _, h := range headers {
		if h.SpanID == "" {
			unkeyed++
		} else {
			seenIDs[h.SpanID] = struct{}{}
		}
	}
	pos := startPos
	pagesFetched := 1
	maxObservedTotal := 0

	for {
		pageHeaders, meta, usedLimit, err := c.fetchV1OffsetAIMD(ctx, traceID, pos, from, to)
		if err != nil {
			out := lfDedupeHeaders(headers)
			return nil, lfWrapPartial(out, maxObservedTotal, err)
		}
		headers = append(headers, pageHeaders...)
		for _, h := range pageHeaders {
			if h.SpanID == "" {
				unkeyed++
			} else {
				seenIDs[h.SpanID] = struct{}{}
			}
		}
		pagesFetched++
		if meta.TotalItems > maxObservedTotal {
			maxObservedTotal = meta.TotalItems
		}
		uniqueCount := len(seenIDs) + unkeyed
		ReportProgress(ctx, lfV1Progress(traceID, pagesFetched, 0, uniqueCount, maxObservedTotal, usedLimit, 0))
		if ckpt != nil && len(pageHeaders) > 0 {
			state := lfCheckpoint{
				Version:    lfCheckpointVersion,
				Mode:       "v1",
				TotalSpans: maxObservedTotal,
				PageSize:   usedLimit,
				ChunkSize:  lfPageLimit,
				Count:      uniqueCount,
			}
			if err := ckpt.appendPage(pageHeaders, state); err != nil {
				return nil, lfWrapPartial(lfDedupeHeaders(headers), maxObservedTotal, err)
			}
		}
		if len(pageHeaders) == 0 || len(pageHeaders) < usedLimit {
			break
		}
		reqPage := pos/usedLimit + 1
		pos = reqPage * usedLimit
	}
	headers = lfDedupeHeaders(headers)
	if from.IsZero() && to.IsZero() && maxObservedTotal > 0 && len(headers) < maxObservedTotal {
		return nil, &PartialFetchError{
			Fetched:    len(headers),
			TotalSpans: maxObservedTotal,
			Headers:    headers,
			Cause:      fmt.Errorf("langfuse v1 incomplete fetch: got %d of %d unique spans", len(headers), maxObservedTotal),
		}
	}
	return headers, nil
}

func lfV1Progress(traceID string, pagesFetched, totalPages, spansFetched, totalSpans, pageSize, etaSec int) FetchProgress {
	pct := -1
	msg := fmt.Sprintf("Page %d · %d spans fetched", pagesFetched, spansFetched)
	if totalPages > 0 {
		pct = (pagesFetched * 100) / totalPages
		if pct < 1 {
			pct = 1
		}
		if pct > 99 {
			pct = 99
		}
		if totalSpans > 0 {
			msg = fmt.Sprintf("Page %d / %d · %d / %d spans", pagesFetched, totalPages, spansFetched, totalSpans)
		} else {
			msg = fmt.Sprintf("Page %d / %d · %d spans", pagesFetched, totalPages, spansFetched)
		}
	}
	return FetchProgress{
		Phase:        "fetching",
		TraceID:      traceID,
		Backend:      "langfuse",
		SpansFetched: spansFetched,
		TotalSpans:   totalSpans,
		PagesFetched: pagesFetched,
		TotalPages:   totalPages,
		Percent:      pct,
		PageSize:     pageSize,
		ETASeconds:   etaSec,
		Message:      msg,
	}
}

// FetchHeadersWindow pulls span headers strictly within a bounded [from, to] time window.
func (c *LangfuseConnector) FetchHeadersWindow(ctx context.Context, traceID string, from, to time.Time) ([]model.SpanHeader, error) {
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		return nil, errors.New("trace_id is required")
	}
	if !from.IsZero() && !to.IsZero() && to.Before(from) {
		return nil, errors.New("window end time must not precede start time")
	}
	if c.apiMode.Load() != lfAPIModeV1 {
		headers, err := c.fetchHeadersV2Bounded(ctx, traceID, from, to, nil, nil, nil)
		if err == nil {
			c.apiMode.Store(lfAPIModeV2)
			return lfDedupeHeaders(headers), nil
		}
		if !lfIsUnsupportedEndpoint(err) {
			return nil, err
		}
		c.apiMode.Store(lfAPIModeV1)
	}
	headers, err := c.fetchV1WindowPages(ctx, traceID, from, to)
	if err != nil {
		return nil, err
	}
	return lfDedupeHeaders(headers), nil
}

func (c *LangfuseConnector) fetchV1WindowPages(ctx context.Context, traceID string, from, to time.Time) ([]model.SpanHeader, error) {
	return c.fetchV1WithOptions(ctx, traceID, nil, nil, from, to, nil)
}

// EstimateFetch probes trace size and API mode with a lightweight 1-row request.
func (c *LangfuseConnector) EstimateFetch(ctx context.Context, traceID string) (TraceEstimate, error) {
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		return TraceEstimate{}, errors.New("trace_id is required")
	}
	if c.apiMode.Load() != lfAPIModeV1 {
		q := url.Values{}
		q.Set("traceId", traceID)
		q.Set("fields", "core")
		q.Set("limit", "1")
		_, _, err := c.fetchObservationPage(ctx, "/api/public/v2/observations?"+q.Encode(), traceID)
		if err == nil {
			c.apiMode.Store(lfAPIModeV2)
			return TraceEstimate{APIMode: "v2"}, nil
		}
		if !lfIsUnsupportedEndpoint(err) {
			return TraceEstimate{}, err
		}
		c.apiMode.Store(lfAPIModeV1)
	}
	_, meta, err := c.fetchV1Page(ctx, traceID, 1, 1, time.Time{}, time.Time{})
	if err != nil {
		return TraceEstimate{}, err
	}
	totalSpans := meta.TotalItems
	pageSize := c.aimd.v1Limit()
	if pageSize <= 0 {
		pageSize = lfPageLimit
	}
	totalPages := 0
	if totalSpans > 0 {
		totalPages = (totalSpans + pageSize - 1) / pageSize
	}
	workers := c.aimd.v1Concurrency()
	if workers < 1 {
		workers = 1
	}
	est := time.Duration((totalPages*20)/workers) * time.Second
	return TraceEstimate{
		TotalSpans: totalSpans,
		TotalPages: totalPages,
		Estimated:  est,
		APIMode:    "v1",
	}, nil
}

func lfDedupeHeaders(headers []model.SpanHeader) []model.SpanHeader {
	if len(headers) <= 1 {
		return headers
	}
	seen := make(map[string]struct{}, len(headers))
	out := make([]model.SpanHeader, 0, len(headers))
	for _, h := range headers {
		if h.SpanID != "" {
			if _, ok := seen[h.SpanID]; ok {
				continue
			}
			seen[h.SpanID] = struct{}{}
		}
		out = append(out, h)
	}
	return out
}

const lfCheckpointVersion = 2

type lfCheckpoint struct {
	Version        int    `json:"version"`
	Mode           string `json:"mode"`
	Cursor         string `json:"cursor,omitempty"`
	NextPage       int    `json:"next_page,omitempty"`
	TotalPages     int    `json:"total_pages,omitempty"`
	TotalSpans     int    `json:"total_spans,omitempty"`
	PageSize       int    `json:"page_size,omitempty"`
	ChunkSize      int    `json:"chunk_size,omitempty"`
	FixedPaging    bool   `json:"fixed_paging,omitempty"`
	Count          int    `json:"count"`
	Fields         string `json:"fields,omitempty"`
	CompletedPages []int  `json:"completed_pages,omitempty"`
}

type lfCheckpointStore struct {
	mu        sync.Mutex
	dir       string
	jsonlPath string
	ckptPath  string
}

// DefaultCheckpointDir returns the default user-scoped checkpoint directory for resumable fetches.
func DefaultCheckpointDir() string {
	base, err := os.UserCacheDir()
	if err != nil || strings.TrimSpace(base) == "" {
		return ""
	}
	return filepath.Join(base, "seismo", "checkpoints")
}

func lfCheckpointKey(baseURL, traceID string) string {
	sum := sha256.Sum256([]byte("langfuse|" + baseURL + "|" + traceID))
	return hex.EncodeToString(sum[:])
}

func newLFCheckpointStore(dir, baseURL, traceID string) (*lfCheckpointStore, error) {
	if err := lfEnsureSafeDir(dir); err != nil {
		return nil, err
	}
	key := lfCheckpointKey(baseURL, traceID)
	return &lfCheckpointStore{
		dir:       dir,
		jsonlPath: filepath.Join(dir, key+".part.jsonl"),
		ckptPath:  filepath.Join(dir, key+".part.ckpt"),
	}, nil
}

func lfEnsureSafeDir(dir string) error {
	if fi, err := os.Lstat(dir); err == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("checkpoint dir %q must not be a symlink", dir)
		}
		if !fi.IsDir() {
			return fmt.Errorf("checkpoint path %q is not a directory", dir)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat checkpoint dir: %w", err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create checkpoint dir: %w", err)
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("lstat checkpoint dir: %w", err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("checkpoint dir %q must not be a symlink", dir)
	}
	return nil
}

func lfCheckNotSymlink(path string) error {
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing to follow symlink %q", path)
	}
	return nil
}

func (s *lfCheckpointStore) load() ([]model.SpanHeader, *lfCheckpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := lfCheckNotSymlink(s.ckptPath); err != nil {
		return nil, nil, err
	}
	if err := lfCheckNotSymlink(s.jsonlPath); err != nil {
		return nil, nil, err
	}
	raw, err := os.ReadFile(s.ckptPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read checkpoint: %w", err)
	}
	var ckpt lfCheckpoint
	if err := json.Unmarshal(raw, &ckpt); err != nil {
		return nil, nil, nil
	}
	// Discard legacy v1 checkpoints that could contain offset-collapsed holes.
	if ckpt.Version < lfCheckpointVersion {
		_ = os.Remove(s.jsonlPath)
		_ = os.Remove(s.ckptPath)
		return nil, nil, nil
	}

	f, err := os.Open(s.jsonlPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("open checkpoint jsonl: %w", err)
	}
	defer f.Close()

	var headers []model.SpanHeader
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var h model.SpanHeader
		if err := json.Unmarshal([]byte(line), &h); err != nil {
			return nil, nil, fmt.Errorf("decode checkpoint line: %w", err)
		}
		headers = append(headers, h)
	}
	if err := sc.Err(); err != nil {
		return nil, nil, fmt.Errorf("scan checkpoint jsonl: %w", err)
	}
	return headers, &ckpt, nil
}

func (s *lfCheckpointStore) appendPage(headers []model.SpanHeader, ckpt lfCheckpoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := lfCheckNotSymlink(s.jsonlPath); err != nil {
		return err
	}
	if err := lfCheckNotSymlink(s.ckptPath); err != nil {
		return err
	}
	if len(headers) > 0 {
		f, err := os.OpenFile(s.jsonlPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return fmt.Errorf("open checkpoint jsonl: %w", err)
		}
		enc := json.NewEncoder(f)
		for _, h := range headers {
			if err := enc.Encode(h); err != nil {
				_ = f.Close()
				return fmt.Errorf("write checkpoint jsonl: %w", err)
			}
		}
		if err := f.Close(); err != nil {
			return fmt.Errorf("close checkpoint jsonl: %w", err)
		}
	}

	data, err := json.Marshal(ckpt)
	if err != nil {
		return fmt.Errorf("encode checkpoint: %w", err)
	}
	tmp, err := os.CreateTemp(s.dir, ".seismo-ckpt-*")
	if err != nil {
		return fmt.Errorf("create checkpoint temp: %w", err)
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("chmod checkpoint temp: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write checkpoint temp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close checkpoint temp: %w", err)
	}
	if err := os.Rename(tmpPath, s.ckptPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename checkpoint: %w", err)
	}
	return nil
}

func (s *lfCheckpointStore) cleanup() {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = os.Remove(s.jsonlPath)
	_ = os.Remove(s.ckptPath)
}

type lfMetricDimension struct {
	Field string `json:"field"`
}

type lfMetricsQuery struct {
	View          string              `json:"view"`
	Metrics       []lfMetricSpec      `json:"metrics"`
	Dimensions    []lfMetricDimension `json:"dimensions,omitempty"`
	Filters       []lfV2Filter        `json:"filters"`
	FromTimestamp string              `json:"fromTimestamp"`
	ToTimestamp   string              `json:"toTimestamp"`
}

type lfMetricSpec struct {
	Measure     string `json:"measure"`
	Aggregation string `json:"aggregation"`
}

type lfMetricsResponse struct {
	Data []map[string]any `json:"data"`
}

// TriageRemote computes an approximate Zoom 0 TraceSummary via the Langfuse Metrics API.
func (c *LangfuseConnector) TriageRemote(ctx context.Context, traceID string, opts RemoteTriageOptions) (model.TraceSummary, error) {
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		return model.TraceSummary{}, errors.New("trace_id is required")
	}
	now := time.Now().UTC()
	fromTS := now.Add(-365 * 24 * time.Hour).Format(time.RFC3339)
	toTS := now.Add(time.Hour).Format(time.RFC3339)

	aggQuery := lfMetricsQuery{
		View: "observations",
		Metrics: []lfMetricSpec{
			{Measure: "count", Aggregation: "count"},
			{Measure: "totalCost", Aggregation: "sum"},
			{Measure: "inputTokens", Aggregation: "sum"},
			{Measure: "outputTokens", Aggregation: "sum"},
			{Measure: "totalTokens", Aggregation: "sum"},
			{Measure: "latency", Aggregation: "p95"},
		},
		Filters: []lfV2Filter{
			{Type: "string", Column: "traceId", Operator: "=", Value: traceID},
		},
		FromTimestamp: fromTS,
		ToTimestamp:   toTS,
	}
	aggRows, err := c.lfQueryMetrics(ctx, aggQuery)
	if err != nil {
		return model.TraceSummary{}, err
	}

	errQuery := lfMetricsQuery{
		View: "observations",
		Metrics: []lfMetricSpec{
			{Measure: "count", Aggregation: "count"},
		},
		Filters: []lfV2Filter{
			{Type: "string", Column: "traceId", Operator: "=", Value: traceID},
			{Type: "string", Column: "level", Operator: "=", Value: "ERROR"},
		},
		FromTimestamp: fromTS,
		ToTimestamp:   toTS,
	}
	errRows, err := c.lfQueryMetrics(ctx, errQuery)
	if err != nil {
		return model.TraceSummary{}, err
	}

	var spanCount int
	var costUSD float64
	var inTokens, outTokens, totalTokens int64
	var p95Latency float64
	for _, row := range aggRows {
		spanCount += int(lfMetricFloat(row, "count_count", "count"))
		costUSD += lfClampFloat(lfMetricFloat(row, "totalCost_sum", "sum_totalCost", "totalCost"))
		inTokens += int64(lfMetricFloat(row, "inputTokens_sum", "sum_inputTokens", "inputTokens"))
		outTokens += int64(lfMetricFloat(row, "outputTokens_sum", "sum_outputTokens", "outputTokens"))
		totalTokens += int64(lfMetricFloat(row, "totalTokens_sum", "sum_totalTokens", "totalTokens"))
		if v := lfMetricFloat(row, "latency_p95", "p95_latency", "latency"); v > p95Latency {
			p95Latency = v
		}
	}
	var errCount int
	for _, row := range errRows {
		errCount += int(lfMetricFloat(row, "count_count", "count"))
	}
	if inTokens == 0 && outTokens == 0 && totalTokens > 0 {
		inTokens = totalTokens
	}

	summary := model.TraceSummary{
		TraceID:    traceID,
		Source:     c.Name(),
		SpanCount:  spanCount,
		CostUSD:    costUSD,
		ErrorCount: errCount,
		Tokens: model.TokenUsage{
			Input:  inTokens,
			Output: outTokens,
		},
		Approximate: true,
	}
	if p95Latency > 0 {
		summary.Anomalies = append(summary.Anomalies, model.AnomalyBookmark{
			Kind:     model.AnomalyP95Outlier,
			Summary:  fmt.Sprintf("p95 latency %.3fs", p95Latency),
			Severity: "info",
		})
	}
	if errCount > 0 {
		errSamples := c.fetchSampleObservations(ctx, traceID, "ERROR", "", 5)
		if len(errSamples) > 0 {
			limit := len(errSamples)
			if limit > 3 {
				limit = 3
			}
			for _, h := range errSamples[:limit] {
				msg := h.Name
				if h.ErrorSignature != "" {
					msg = fmt.Sprintf("%s: %s", h.Name, h.ErrorSignature)
				}
				summary.Anomalies = append(summary.Anomalies, model.AnomalyBookmark{
					Kind:      model.AnomalyFirstRootError,
					SpanID:    h.SpanID,
					Timestamp: h.StartTime,
					Summary:   msg,
					Severity:  "high",
				})
			}
		} else {
			summary.Anomalies = append(summary.Anomalies, model.AnomalyBookmark{
				Kind:     model.AnomalyFirstRootError,
				Summary:  fmt.Sprintf("%d error observations", errCount),
				Severity: "high",
			})
		}
	}

	if topName, topTokens, topCost := c.queryTopHotspotName(ctx, traceID, fromTS, toTS); topName != "" {
		hotSamples := c.fetchSampleObservations(ctx, traceID, "", topName, 3)
		bm := model.AnomalyBookmark{
			Kind:     model.AnomalyTokenCliff,
			Summary:  fmt.Sprintf("top hotspot %q (%d tokens, $%.4f)", topName, topTokens, topCost),
			Severity: "medium",
		}
		if len(hotSamples) > 0 {
			bm.SpanID = hotSamples[0].SpanID
			bm.Timestamp = hotSamples[0].StartTime
		}
		summary.Anomalies = append(summary.Anomalies, bm)
	}
	return summary, nil
}

func (c *LangfuseConnector) queryTopHotspotName(ctx context.Context, traceID, fromTS, toTS string) (string, int64, float64) {
	q := lfMetricsQuery{
		View: "observations",
		Metrics: []lfMetricSpec{
			{Measure: "totalTokens", Aggregation: "sum"},
			{Measure: "totalCost", Aggregation: "sum"},
			{Measure: "count", Aggregation: "count"},
		},
		Dimensions: []lfMetricDimension{{Field: "name"}},
		Filters: []lfV2Filter{
			{Type: "string", Column: "traceId", Operator: "=", Value: traceID},
		},
		FromTimestamp: fromTS,
		ToTimestamp:   toTS,
	}
	rows, err := c.lfQueryMetrics(ctx, q)
	if err != nil {
		return "", 0, 0
	}
	var bestName string
	var bestTokens int64
	var bestCost float64
	for _, row := range rows {
		name, _ := row["name"].(string)
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		tok := int64(lfMetricFloat(row, "totalTokens_sum", "sum_totalTokens", "totalTokens"))
		cost := lfClampFloat(lfMetricFloat(row, "totalCost_sum", "sum_totalCost", "totalCost"))
		if bestName == "" || tok > bestTokens || (tok == bestTokens && cost > bestCost) {
			bestName = name
			bestTokens = tok
			bestCost = cost
		}
	}
	return bestName, bestTokens, bestCost
}

func (c *LangfuseConnector) fetchSampleObservations(ctx context.Context, traceID, level, name string, limit int) []model.SpanHeader {
	q := url.Values{}
	q.Set("traceId", traceID)
	q.Set("limit", strconv.Itoa(limit))
	if level != "" {
		q.Set("level", level)
	}
	if name != "" {
		q.Set("name", name)
	}
	if c.apiMode.Load() != lfAPIModeV1 {
		v2q := url.Values{}
		for k, v := range q {
			v2q[k] = v
		}
		v2q.Set("fields", "core,basic,time,usage")
		if hdrs, _, err := c.fetchObservationPage(ctx, "/api/public/v2/observations?"+v2q.Encode(), traceID); err == nil {
			c.apiMode.Store(lfAPIModeV2)
			return hdrs
		} else if lfIsUnsupportedEndpoint(err) {
			c.apiMode.Store(lfAPIModeV1)
		}
	}
	q.Set("page", "1")
	hdrs, _, err := c.fetchObservationPage(ctx, "/api/public/observations?"+q.Encode(), traceID)
	if err != nil {
		return nil
	}
	return hdrs
}

func (c *LangfuseConnector) lfQueryMetrics(ctx context.Context, query lfMetricsQuery) ([]map[string]any, error) {
	raw, err := json.Marshal(query)
	if err != nil {
		return nil, fmt.Errorf("langfuse encode metrics query: %w", err)
	}
	q := url.Values{}
	q.Set("query", string(raw))
	encoded := q.Encode()

	if c.metricsMode.Load() != lfAPIModeV1 {
		var resp lfMetricsResponse
		err := c.lfGetJSON(ctx, "/api/public/v2/metrics?"+encoded, &resp)
		if err == nil {
			c.metricsMode.Store(lfAPIModeV2)
			return resp.Data, nil
		}
		if !lfIsUnsupportedEndpoint(err) {
			return nil, err
		}
		c.metricsMode.Store(lfAPIModeV1)
	}

	var resp lfMetricsResponse
	if err := c.lfGetJSON(ctx, "/api/public/metrics?"+encoded, &resp); err != nil {
		return nil, err
	}
	return resp.Data, nil
}

func lfMetricFloat(row map[string]any, keys ...string) float64 {
	for _, k := range keys {
		raw, ok := row[k]
		if !ok || raw == nil {
			continue
		}
		switch v := raw.(type) {
		case float64:
			return v
		case int64:
			return float64(v)
		case int:
			return float64(v)
		case string:
			if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
				return f
			}
		}
	}
	return 0
}
