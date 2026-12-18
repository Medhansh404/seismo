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
	lfV1ShardThreshold       = 2000
	lfV1MinWindow            = time.Second
	lfV1MaxExpandSteps       = 14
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
}

func newLFAIMD() *lfAIMD {
	return &lfAIMD{
		v2Cur:     lfV2PageLimit,
		v1Cur:     lfPageLimit,
		v1Workers: lfMaxConcurrentPages,
	}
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

func (a *lfAIMD) onShrinkV1() (int, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.v1Successes = 0
	a.v1Workers = 1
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
		a.v1Cur = lfGrowLimit(a.v1Cur, lfPageLimit)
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

func lfWrapPartial(fetched int, err error) error {
	if err == nil || fetched <= 0 {
		return err
	}
	var partial *PartialFetchError
	if errors.As(err, &partial) {
		return err
	}
	return &PartialFetchError{Fetched: fetched, Cause: err}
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

func (c *LangfuseConnector) fetchV1PageAIMD(ctx context.Context, traceID string, page int, from, to time.Time) ([]model.SpanHeader, lfPageMeta, int, error) {
	initialLimit := c.aimd.v1Limit()
	offset := 0
	if page > 1 {
		offset = (page - 1) * initialLimit
	}
	floorFailures := 0
	for attempt := 0; ; attempt++ {
		limit := c.aimd.v1Limit()
		reqPage := page
		if offset > 0 && limit > 0 {
			reqPage = offset/limit + 1
		}
		headers, meta, err := c.fetchV1Page(ctx, traceID, reqPage, limit, from, to)
		if err == nil {
			c.aimd.onSuccessV1()
			return headers, meta, limit, nil
		}
		if !lfIsShrinkableErr(ctx, err) {
			return nil, lfPageMeta{}, limit, err
		}
		nextLim, wasAtFloor := c.aimd.onShrinkV1()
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

func (c *LangfuseConnector) fetchV1Sequential(ctx context.Context, traceID string, prefix []model.SpanHeader, startPage, totalPages, pageLimit int, from, to time.Time, ckpt *lfCheckpointStore) ([]model.SpanHeader, error) {
	headers := prefix
	if pageLimit <= 0 {
		pageLimit = c.aimd.v1Limit()
	}
	needDedup := len(prefix) > 0 || !from.IsZero() || !to.IsZero()

	for page := startPage; ; {
		if totalPages > 0 && page > totalPages {
			break
		}
		curLimit := c.aimd.v1Limit()
		if curLimit != pageLimit && curLimit > 0 {
			page = len(headers)/curLimit + 1
			pageLimit = curLimit
			needDedup = true
		}
		pageHeaders, meta, usedLimit, err := c.fetchV1PageAIMD(ctx, traceID, page, from, to)
		if err != nil {
			return nil, lfWrapPartial(len(headers), err)
		}
		if usedLimit != pageLimit {
			pageLimit = usedLimit
			needDedup = true
		}
		headers = append(headers, pageHeaders...)
		if meta.TotalPages > 0 {
			totalPages = meta.TotalPages
		}
		ReportProgress(ctx, lfV1Progress(traceID, page, totalPages, len(headers), meta.TotalItems, usedLimit))
		nextPage := page + 1
		if ckpt != nil {
			state := lfCheckpoint{
				Mode:       "v1",
				NextPage:   nextPage,
				TotalPages: totalPages,
				PageSize:   usedLimit,
				Count:      len(headers),
			}
			if err := ckpt.appendPage(pageHeaders, state); err != nil {
				return nil, lfWrapPartial(len(headers), err)
			}
		}
		if len(pageHeaders) == 0 {
			break
		}
		if totalPages > 0 {
			if page >= totalPages {
				break
			}
		} else if len(pageHeaders) < usedLimit {
			break
		}
		page = nextPage
	}
	if needDedup {
		headers = lfDedupeHeaders(headers)
	}
	return headers, nil
}

func lfV1Progress(traceID string, pagesFetched, totalPages, spansFetched, totalSpans, pageSize int) FetchProgress {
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
	page1, meta, usedLimit, err := c.fetchV1PageAIMD(ctx, traceID, 1, from, to)
	if err != nil {
		return nil, err
	}
	if len(page1) == 0 || meta.TotalPages == 1 {
		return page1, nil
	}
	if c.aimd.v1Concurrency() <= 1 || meta.TotalPages <= 0 {
		if meta.TotalPages <= 0 && len(page1) < usedLimit {
			return page1, nil
		}
		return c.fetchV1Sequential(ctx, traceID, page1, 2, meta.TotalPages, usedLimit, from, to, nil)
	}
	return c.fetchV1RemainingPages(ctx, traceID, page1, meta.TotalPages, usedLimit, from, to)
}

func (c *LangfuseConnector) fetchHeadersV1Sharded(ctx context.Context, traceID string, page1 []model.SpanHeader, totalItems int, ckpt *lfCheckpointStore) ([]model.SpanHeader, bool, error) {
	minT, maxT := lfTimeBounds(page1)
	if minT.IsZero() || maxT.IsZero() {
		return nil, false, nil
	}
	low, high, err := c.expandV1TimeBounds(ctx, traceID, minT, maxT)
	if err != nil {
		return nil, false, err
	}

	var all []model.SpanHeader
	seen := make(map[string]struct{}, totalItems)
	appendUnique := func(batch []model.SpanHeader) error {
		unique := make([]model.SpanHeader, 0, len(batch))
		for _, h := range batch {
			if h.SpanID != "" {
				if _, dup := seen[h.SpanID]; dup {
					continue
				}
				seen[h.SpanID] = struct{}{}
			}
			unique = append(unique, h)
		}
		if len(unique) == 0 {
			return nil
		}
		all = append(all, unique...)
		if ckpt != nil {
			state := lfCheckpoint{
				Mode:     "v1",
				PageSize: c.aimd.v1Limit(),
				Count:    len(all),
			}
			if err := ckpt.appendPage(unique, state); err != nil {
				return lfWrapPartial(len(all), err)
			}
		}
		return nil
	}

	var bisect func(from, to time.Time, knownTotal int) error
	bisect = func(from, to time.Time, knownTotal int) error {
		count := knownTotal
		if count < 0 {
			meta, err := c.probeV1WindowCount(ctx, traceID, from, to)
			if err != nil {
				return lfWrapPartial(len(all), err)
			}
			count = meta.TotalItems
		}
		if count == 0 {
			return nil
		}
		if count <= lfV1ShardThreshold || to.Sub(from) <= lfV1MinWindow {
			batch, err := c.fetchV1WindowPages(ctx, traceID, from, to)
			if err != nil {
				return lfWrapPartial(len(all), err)
			}
			return appendUnique(batch)
		}
		mid := from.Add(to.Sub(from) / 2)
		if err := bisect(from, mid, -1); err != nil {
			return err
		}
		return bisect(mid, to, -1)
	}

	if err := bisect(low, high, totalItems); err != nil {
		return nil, false, err
	}
	return all, true, nil
}

func (c *LangfuseConnector) expandV1TimeBounds(ctx context.Context, traceID string, minT, maxT time.Time) (time.Time, time.Time, error) {
	low := minT
	step := time.Minute
	for i := 0; i < lfV1MaxExpandSteps; i++ {
		meta, err := c.probeV1WindowCount(ctx, traceID, time.Time{}, low.Add(-time.Millisecond))
		if err != nil {
			return time.Time{}, time.Time{}, err
		}
		if meta.TotalItems == 0 {
			break
		}
		low = low.Add(-step)
		step *= 2
	}

	high := maxT.Add(time.Second)
	step = time.Minute
	for i := 0; i < lfV1MaxExpandSteps; i++ {
		meta, err := c.probeV1WindowCount(ctx, traceID, high, time.Time{})
		if err != nil {
			return time.Time{}, time.Time{}, err
		}
		if meta.TotalItems == 0 {
			break
		}
		high = high.Add(step)
		step *= 2
	}
	return low, high, nil
}

func (c *LangfuseConnector) probeV1WindowCount(ctx context.Context, traceID string, from, to time.Time) (lfPageMeta, error) {
	_, meta, err := c.fetchV1Page(ctx, traceID, 1, 1, from, to)
	return meta, err
}

func lfTimeBounds(headers []model.SpanHeader) (time.Time, time.Time) {
	var minT, maxT time.Time
	for _, h := range headers {
		if h.StartTime.IsZero() {
			continue
		}
		if minT.IsZero() || h.StartTime.Before(minT) {
			minT = h.StartTime
		}
		if maxT.IsZero() || h.StartTime.After(maxT) {
			maxT = h.StartTime
		}
	}
	return minT, maxT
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

type lfCheckpoint struct {
	Mode       string `json:"mode"`
	Cursor     string `json:"cursor,omitempty"`
	NextPage   int    `json:"next_page,omitempty"`
	TotalPages int    `json:"total_pages,omitempty"`
	PageSize   int    `json:"page_size,omitempty"`
	Count      int    `json:"count"`
	Fields     string `json:"fields,omitempty"`
}

type lfCheckpointStore struct {
	dir       string
	jsonlPath string
	ckptPath  string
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
	_ = os.Remove(s.jsonlPath)
	_ = os.Remove(s.ckptPath)
}

type lfMetricsQuery struct {
	View          string         `json:"view"`
	Metrics       []lfMetricSpec `json:"metrics"`
	Filters       []lfV2Filter   `json:"filters"`
	FromTimestamp string         `json:"fromTimestamp"`
	ToTimestamp   string         `json:"toTimestamp"`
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
		summary.Anomalies = append(summary.Anomalies, model.AnomalyBookmark{
			Kind:     model.AnomalyFirstRootError,
			Summary:  fmt.Sprintf("%d error observations", errCount),
			Severity: "high",
		})
	}
	return summary, nil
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
