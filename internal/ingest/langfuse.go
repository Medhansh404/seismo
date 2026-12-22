package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

// ErrResponseTooLarge is returned when an upstream HTTP response exceeds the configured byte limit.
var ErrResponseTooLarge = errors.New("response body exceeded maximum allowed size")

const (
	lfDefaultBaseURL      = "https://cloud.langfuse.com"
	lfPageLimit           = 100
	lfV2PageLimit         = 1000
	lfDefaultMaxBodyBytes = int64(128 << 20)
	lfMaxConcurrentPages  = 4
	lfMaxRetries          = 2
	lfMaxRetryAfter       = 5 * time.Second
	lfDefaultTimeout      = 60 * time.Second
)

const (
	lfAPIModeAuto int32 = iota
	lfAPIModeV2
	lfAPIModeV1
)

// LangfuseConfig configures the read-only Langfuse REST connector.
type LangfuseConfig struct {
	BaseURL       string
	PublicKey     string
	SecretKey     string
	HTTPClient    *http.Client
	MaxBodyBytes  int64
	CheckpointDir string
}

// LangfuseConnector fetches traces and observations from Langfuse using HTTP GET only.
type LangfuseConnector struct {
	baseURL       string
	publicKey     string
	secretKey     string
	client        *http.Client
	maxBodyBytes  int64
	checkpointDir string
	apiMode       atomic.Int32
	metricsMode   atomic.Int32
	aimd          *lfAIMD
	sleepFn       func(context.Context, time.Duration) error
}

var (
	_ Connector     = (*LangfuseConnector)(nil)
	_ WindowFetcher = (*LangfuseConnector)(nil)
	_ RemoteTriager = (*LangfuseConnector)(nil)
)

// NewLangfuseConnector validates cfg and returns a read-only Langfuse connector.
func NewLangfuseConnector(cfg LangfuseConfig) (*LangfuseConnector, error) {
	if strings.TrimSpace(cfg.PublicKey) == "" {
		return nil, errors.New("langfuse public key is required")
	}
	if strings.TrimSpace(cfg.SecretKey) == "" {
		return nil, errors.New("langfuse secret key is required")
	}
	baseURL := strings.TrimSpace(cfg.BaseURL)
	if baseURL == "" {
		baseURL = lfDefaultBaseURL
	}
	normalized, err := ValidateBaseURL(baseURL)
	if err != nil {
		return nil, fmt.Errorf("invalid langfuse base URL: %w", err)
	}
	client := cfg.HTTPClient
	if client == nil {
		client = NewSafeHTTPClient(lfDefaultTimeout, false)
	}
	maxBodyBytes := cfg.MaxBodyBytes
	if maxBodyBytes <= 0 {
		maxBodyBytes = lfDefaultMaxBodyBytes
	}
	return &LangfuseConnector{
		baseURL:       normalized,
		publicKey:     cfg.PublicKey,
		secretKey:     cfg.SecretKey,
		client:        client,
		maxBodyBytes:  maxBodyBytes,
		checkpointDir: strings.TrimSpace(cfg.CheckpointDir),
		aimd:          newLFAIMD(),
		sleepFn:       lfSleepCtx,
	}, nil
}

func (c *LangfuseConnector) Name() string {
	return "langfuse"
}

func (c *LangfuseConnector) ListTraces(ctx context.Context, opts ListOptions) ([]TraceMeta, error) {
	q := url.Values{}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if !opts.Since.IsZero() {
		q.Set("fromTimestamp", opts.Since.UTC().Format(time.RFC3339Nano))
	}
	endpoint := "/api/public/traces"
	if encoded := q.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	var resp lfTracesResponse
	if err := c.lfGetJSON(ctx, endpoint, &resp); err != nil {
		if lfIsUnsupportedEndpoint(err) {
			return c.listTracesFromV2Observations(ctx, opts)
		}
		return nil, err
	}
	out := make([]TraceMeta, 0, len(resp.Data))
	for _, t := range resp.Data {
		start, _ := lfParseTime(t.Timestamp)
		out = append(out, TraceMeta{
			TraceID:   t.ID,
			Name:      t.Name,
			Source:    c.Name(),
			StartTime: start,
			SpanCount: len(t.Observations),
			CostUSD:   lfClampFloat(t.TotalCost),
		})
	}
	return out, nil
}

func (c *LangfuseConnector) listTracesFromV2Observations(ctx context.Context, opts ListOptions) ([]TraceMeta, error) {
	obsLimit := lfV2PageLimit
	if opts.Limit > 0 {
		obsLimit = opts.Limit * 20
		if obsLimit < lfPageLimit {
			obsLimit = lfPageLimit
		}
		if obsLimit > lfV2PageLimit {
			obsLimit = lfV2PageLimit
		}
	}
	q := url.Values{}
	q.Set("fields", "core,basic,usage,trace_context")
	q.Set("limit", strconv.Itoa(obsLimit))
	if !opts.Since.IsZero() {
		q.Set("fromStartTime", opts.Since.UTC().Format(time.RFC3339Nano))
	}

	type traceAgg struct {
		meta         TraceMeta
		hasTraceName bool
		hasRootName  bool
	}
	byTrace := make(map[string]*traceAgg)
	_, err := c.streamObservationPage(ctx, "/api/public/v2/observations?"+q.Encode(), func(obs lfObservation) {
		tid := strings.TrimSpace(obs.TraceID)
		if tid == "" {
			return
		}
		agg, ok := byTrace[tid]
		if !ok {
			agg = &traceAgg{
				meta: TraceMeta{
					TraceID: tid,
					Source:  c.Name(),
				},
			}
			byTrace[tid] = agg
		}
		if start, ok := lfParseTime(obs.StartTime); ok {
			if agg.meta.StartTime.IsZero() || start.Before(agg.meta.StartTime) {
				agg.meta.StartTime = start
			}
		}
		if tn := strings.TrimSpace(obs.TraceName); tn != "" {
			agg.meta.Name = tn
			agg.hasTraceName = true
		} else if !agg.hasTraceName {
			if obs.ParentObservationID == "" && strings.TrimSpace(obs.Name) != "" {
				agg.meta.Name = strings.TrimSpace(obs.Name)
				agg.hasRootName = true
			} else if !agg.hasRootName && agg.meta.Name == "" && strings.TrimSpace(obs.Name) != "" {
				agg.meta.Name = strings.TrimSpace(obs.Name)
			}
		}
		agg.meta.SpanCount++
		agg.meta.CostUSD += lfResolveCost(obs)
		if strings.EqualFold(strings.TrimSpace(obs.Level), "ERROR") {
			agg.meta.ErrorCount++
		}
	})
	if err != nil {
		return nil, err
	}

	out := make([]TraceMeta, 0, len(byTrace))
	for _, agg := range byTrace {
		out = append(out, agg.meta)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].StartTime.Equal(out[j].StartTime) {
			return out[i].StartTime.After(out[j].StartTime)
		}
		return out[i].TraceID < out[j].TraceID
	})
	if opts.Limit > 0 && len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	return out, nil
}

func (c *LangfuseConnector) FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error) {
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		return nil, errors.New("trace_id is required")
	}

	var ckpt *lfCheckpointStore
	var resume *lfCheckpoint
	var prefix []model.SpanHeader
	if c.checkpointDir != "" {
		var err error
		ckpt, err = newLFCheckpointStore(c.checkpointDir, c.baseURL, traceID)
		if err != nil {
			return nil, err
		}
		prefix, resume, err = ckpt.load()
		if err != nil {
			return nil, err
		}
	}

	if resume != nil && resume.Mode == "v1" {
		headers, err := c.fetchHeadersV1WithCheckpoint(ctx, traceID, prefix, resume, ckpt)
		if err != nil {
			return nil, err
		}
		if ckpt != nil {
			ckpt.cleanup()
		}
		return headers, nil
	}

	if c.apiMode.Load() != lfAPIModeV1 {
		headers, err := c.fetchHeadersV2Bounded(ctx, traceID, time.Time{}, time.Time{}, prefix, resume, ckpt)
		if err == nil {
			c.apiMode.Store(lfAPIModeV2)
			if ckpt != nil {
				ckpt.cleanup()
			}
			return headers, nil
		}
		if !lfIsUnsupportedEndpoint(err) {
			return nil, err
		}
		c.apiMode.Store(lfAPIModeV1)
	}

	headers, err := c.fetchHeadersV1WithCheckpoint(ctx, traceID, prefix, resume, ckpt)
	if err != nil {
		return nil, err
	}
	if ckpt != nil {
		ckpt.cleanup()
	}
	return headers, nil
}

func (c *LangfuseConnector) fetchHeadersV2Bounded(ctx context.Context, traceID string, from, to time.Time, prefix []model.SpanHeader, resume *lfCheckpoint, ckpt *lfCheckpointStore) ([]model.SpanHeader, error) {
	fields := "core,basic,time,usage,model,metadata"
	retriedWithoutMeta := false
	cursor := ""
	headers := prefix
	if resume != nil && resume.Mode == "v2" {
		if resume.Cursor != "" {
			cursor = resume.Cursor
		}
		if resume.Fields != "" {
			fields = resume.Fields
		}
	}

	pagesFetched := 0
	for {
		pageHeaders, meta, err := c.fetchV2PageAIMD(ctx, traceID, fields, cursor, from, to)
		if err != nil {
			if cursor == "" && len(headers) == 0 && !retriedWithoutMeta && lfIsStatus(err, http.StatusBadRequest) {
				fields = "core,basic,time,usage,model"
				retriedWithoutMeta = true
				continue
			}
			return nil, lfWrapPartial(headers, 0, err)
		}
		pagesFetched++
		headers = append(headers, pageHeaders...)
		ReportProgress(ctx, FetchProgress{
			Phase:        "fetching",
			TraceID:      traceID,
			Backend:      c.Name(),
			SpansFetched: len(headers),
			PagesFetched: pagesFetched,
			Percent:      -1,
			PageSize:     c.aimd.v2Limit(),
			Message:      fmt.Sprintf("Page %d · %d spans fetched", pagesFetched, len(headers)),
		})
		nextCursor := meta.Cursor
		if ckpt != nil {
			state := lfCheckpoint{
				Version:  lfCheckpointVersion,
				Mode:     "v2",
				Cursor:   nextCursor,
				PageSize: c.aimd.v2Limit(),
				Count:    len(headers),
				Fields:   fields,
			}
			if err := ckpt.appendPage(pageHeaders, state); err != nil {
				return nil, lfWrapPartial(headers, 0, err)
			}
		}
		if len(pageHeaders) == 0 || nextCursor == "" || nextCursor == cursor {
			break
		}
		cursor = nextCursor
	}
	if !from.IsZero() || !to.IsZero() || len(prefix) > 0 {
		headers = lfDedupeHeaders(headers)
	}
	return headers, nil
}

func (c *LangfuseConnector) fetchHeadersV1WithCheckpoint(ctx context.Context, traceID string, prefix []model.SpanHeader, resume *lfCheckpoint, ckpt *lfCheckpointStore) ([]model.SpanHeader, error) {
	return c.fetchV1WithOptions(ctx, traceID, prefix, resume, time.Time{}, time.Time{}, ckpt)
}

func lfCountUniqueHeaders(groups ...[]model.SpanHeader) int {
	seen := make(map[string]struct{})
	unkeyed := 0
	for _, g := range groups {
		for _, h := range g {
			if h.SpanID == "" {
				unkeyed++
			} else {
				seen[h.SpanID] = struct{}{}
			}
		}
	}
	return len(seen) + unkeyed
}

func (c *LangfuseConnector) fetchV1WithOptions(ctx context.Context, traceID string, prefix []model.SpanHeader, resume *lfCheckpoint, from, to time.Time, ckpt *lfCheckpointStore) ([]model.SpanHeader, error) {
	fullFetch := from.IsZero() && to.IsZero()
	if resume != nil && resume.Mode == "v1" {
		doneChunks := make(map[int]struct{}, len(resume.CompletedPages))
		for _, p := range resume.CompletedPages {
			if p > 0 {
				doneChunks[p] = struct{}{}
			}
		}
		if len(doneChunks) > 0 && resume.TotalPages > 0 {
			chunkSize := resume.ChunkSize
			if chunkSize <= 0 {
				chunkSize = lfPageLimit
			}
			return c.fetchV1Chunks(ctx, traceID, prefix, resume.TotalPages, resume.TotalSpans, chunkSize, resume.FixedPaging, from, to, doneChunks, ckpt)
		}
	}

	page1, meta, usedLimit, err := c.fetchV1OffsetAIMD(ctx, traceID, 0, from, to)
	if err != nil {
		if len(prefix) > 0 {
			totalHint := 0
			if resume != nil {
				totalHint = resume.TotalSpans
			}
			return nil, lfWrapPartial(lfDedupeHeaders(prefix), totalHint, err)
		}
		return nil, err
	}

	totalItems := meta.TotalItems
	fixedPaging := len(page1) > 0 && len(page1) < usedLimit && meta.TotalPages > 1

	if len(page1) == 0 || meta.TotalPages == 1 {
		collected := make([]model.SpanHeader, 0, len(prefix)+len(page1))
		collected = append(collected, prefix...)
		collected = append(collected, page1...)
		collected = lfDedupeHeaders(collected)
		ReportProgress(ctx, lfV1Progress(traceID, 1, 1, len(collected), totalItems, usedLimit, 0))
		if fullFetch && totalItems > 0 && len(collected) < totalItems {
			if ckpt != nil {
				_ = ckpt.appendPage(page1, lfCheckpoint{
					Version:    lfCheckpointVersion,
					Mode:       "v1",
					TotalPages: 1,
					TotalSpans: totalItems,
					PageSize:   usedLimit,
					ChunkSize:  lfPageLimit,
					Count:      len(collected),
				})
			}
			return nil, &PartialFetchError{
				Fetched:    len(collected),
				TotalSpans: totalItems,
				Headers:    collected,
				Cause:      fmt.Errorf("langfuse v1 incomplete fetch: got %d of %d unique spans", len(collected), totalItems),
			}
		}
		return collected, nil
	}

	if fixedPaging {
		unique1 := lfCountUniqueHeaders(prefix, page1)
		ReportProgress(ctx, lfV1Progress(traceID, 1, meta.TotalPages, unique1, totalItems, usedLimit, 0))
		if ckpt != nil {
			state := lfCheckpoint{
				Version:        lfCheckpointVersion,
				Mode:           "v1",
				NextPage:       2,
				TotalPages:     meta.TotalPages,
				TotalSpans:     totalItems,
				PageSize:       usedLimit,
				ChunkSize:      len(page1),
				FixedPaging:    true,
				Count:          unique1,
				CompletedPages: []int{1},
			}
			if err := ckpt.appendPage(page1, state); err != nil {
				collected := lfDedupeHeaders(append(append([]model.SpanHeader(nil), prefix...), page1...))
				return nil, lfWrapPartial(collected, totalItems, err)
			}
		}
		collected := make([]model.SpanHeader, 0, len(prefix)+len(page1))
		collected = append(collected, prefix...)
		collected = append(collected, page1...)
		return c.fetchV1Chunks(ctx, traceID, collected, meta.TotalPages, totalItems, len(page1), true, from, to, map[int]struct{}{1: {}}, ckpt)
	}

	if meta.TotalPages > 1 || totalItems > len(page1) {
		chunkSize := lfPageLimit
		totalChunks := 0
		if totalItems > 0 {
			totalChunks = (totalItems + chunkSize - 1) / chunkSize
		} else {
			totalChunks = (meta.TotalPages*usedLimit + chunkSize - 1) / chunkSize
			if totalChunks < 1 {
				totalChunks = 1
			}
		}

		chunk1Headers := page1
		chunk1End := chunkSize
		if totalItems > 0 && chunk1End > totalItems {
			chunk1End = totalItems
		}
		if len(page1) < chunk1End {
			rest, restMeta, restLim, cerr := c.fetchV1Chunk(ctx, traceID, 0, chunk1End, len(page1), totalItems == 0 && totalChunks == 1, from, to, nil)
			chunk1Headers = append(chunk1Headers, rest...)
			if restMeta.TotalItems > totalItems {
				totalItems = restMeta.TotalItems
			}
			if restLim > 0 {
				usedLimit = restLim
			}
			if cerr != nil {
				collected := lfDedupeHeaders(append(append([]model.SpanHeader(nil), prefix...), chunk1Headers...))
				if ckpt != nil && len(chunk1Headers) > 0 {
					_ = ckpt.appendPage(chunk1Headers, lfCheckpoint{
						Version:    lfCheckpointVersion,
						Mode:       "v1",
						TotalPages: totalChunks,
						TotalSpans: totalItems,
						PageSize:   usedLimit,
						ChunkSize:  chunkSize,
						Count:      len(collected),
					})
				}
				return nil, lfWrapPartial(collected, totalItems, cerr)
			}
			if totalItems > 0 {
				totalChunks = (totalItems + chunkSize - 1) / chunkSize
			}
		}

		unique1 := lfCountUniqueHeaders(prefix, chunk1Headers)
		ReportProgress(ctx, lfV1Progress(traceID, 1, totalChunks, unique1, totalItems, usedLimit, 0))
		if ckpt != nil {
			state := lfCheckpoint{
				Version:        lfCheckpointVersion,
				Mode:           "v1",
				NextPage:       2,
				TotalPages:     totalChunks,
				TotalSpans:     totalItems,
				PageSize:       usedLimit,
				ChunkSize:      chunkSize,
				Count:          unique1,
				CompletedPages: []int{1},
			}
			if err := ckpt.appendPage(chunk1Headers, state); err != nil {
				collected := lfDedupeHeaders(append(append([]model.SpanHeader(nil), prefix...), chunk1Headers...))
				return nil, lfWrapPartial(collected, totalItems, err)
			}
		}
		collected := make([]model.SpanHeader, 0, len(prefix)+len(chunk1Headers))
		collected = append(collected, prefix...)
		collected = append(collected, chunk1Headers...)
		return c.fetchV1Chunks(ctx, traceID, collected, totalChunks, totalItems, chunkSize, false, from, to, map[int]struct{}{1: {}}, ckpt)
	}

	// Unknown total pages/items: stop if short page, otherwise continue sequentially.
	collected := make([]model.SpanHeader, 0, len(prefix)+len(page1))
	collected = append(collected, prefix...)
	collected = append(collected, page1...)
	if len(page1) < usedLimit {
		return lfDedupeHeaders(collected), nil
	}
	ReportProgress(ctx, lfV1Progress(traceID, 1, 0, lfCountUniqueHeaders(collected), totalItems, usedLimit, 0))
	if ckpt != nil {
		if err := ckpt.appendPage(page1, lfCheckpoint{
			Version:    lfCheckpointVersion,
			Mode:       "v1",
			TotalSpans: totalItems,
			PageSize:   usedLimit,
			ChunkSize:  lfPageLimit,
			Count:      lfCountUniqueHeaders(collected),
		}); err != nil {
			return nil, lfWrapPartial(lfDedupeHeaders(collected), totalItems, err)
		}
	}
	return c.fetchV1UnknownTotal(ctx, traceID, collected, len(page1), from, to, ckpt)
}

func (c *LangfuseConnector) fetchV1Chunks(ctx context.Context, traceID string, prefix []model.SpanHeader, totalChunks, initialTotalItems, chunkSize int, fixedPaging bool, from, to time.Time, doneChunks map[int]struct{}, ckpt *lfCheckpointStore) ([]model.SpanHeader, error) {
	missing := make([]int, 0, totalChunks)
	for ch := 1; ch <= totalChunks; ch++ {
		if _, ok := doneChunks[ch]; !ok {
			missing = append(missing, ch)
		}
	}

	var stateMu sync.Mutex
	seenIDs := make(map[string]struct{}, max(len(prefix), initialTotalItems))
	unkeyedCount := 0
	recordLocked := func(hdrs []model.SpanHeader) int {
		for _, h := range hdrs {
			if h.SpanID == "" {
				unkeyedCount++
			} else {
				seenIDs[h.SpanID] = struct{}{}
			}
		}
		return len(seenIDs) + unkeyedCount
	}
	recordLocked(prefix)

	completed := make(map[int]struct{}, len(doneChunks)+len(missing))
	for ch := range doneChunks {
		completed[ch] = struct{}{}
	}
	maxObservedTotal := initialTotalItems
	maxReportedSpans := len(seenIDs) + unkeyedCount
	maxReportedChunks := len(completed)
	chunksThisRun := 0
	startedAt := time.Now()

	pageResults := make([][]model.SpanHeader, totalChunks)
	var partialExtras []model.SpanHeader
	var firstErr error
	var errOnce sync.Once

	reportLocked := func(doneC, spans, totalSpans, pageSize, etaSec int) {
		if spans < maxReportedSpans {
			spans = maxReportedSpans
		} else {
			maxReportedSpans = spans
		}
		if doneC < maxReportedChunks {
			doneC = maxReportedChunks
		} else {
			maxReportedChunks = doneC
		}
		ReportProgress(ctx, lfV1Progress(traceID, doneC, totalChunks, spans, totalSpans, pageSize, etaSec))
	}

	if len(missing) > 0 {
		workers := lfMaxConcurrentPages
		if len(missing) < workers {
			workers = len(missing)
		}

		childCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		chunkCh := make(chan int, len(missing))
		for _, ch := range missing {
			chunkCh <- ch
		}
		close(chunkCh)

		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for chIdx := range chunkCh {
					if childCtx.Err() != nil {
						return
					}
					var (
						hdrs    []model.SpanHeader
						meta    lfPageMeta
						usedLim int
						err     error
					)
					if fixedPaging {
						hdrs, meta, usedLim, err = c.fetchV1FixedPageAIMD(childCtx, traceID, chIdx, from, to)
					} else {
						startOff := (chIdx - 1) * chunkSize
						endOff := chIdx * chunkSize
						if initialTotalItems > 0 && endOff > initialTotalItems {
							endOff = initialTotalItems
						}
						isLastUnknown := initialTotalItems == 0 && chIdx == totalChunks
						onSubPage := func(subHdrs []model.SpanHeader, subMeta lfPageMeta, subLim int) {
							stateMu.Lock()
							if subMeta.TotalItems > maxObservedTotal {
								maxObservedTotal = subMeta.TotalItems
							}
							uniqueSpans := recordLocked(subHdrs)
							if subLim < chunkSize {
								doneC := len(completed)
								etaSec := 0
								if rem := totalChunks - doneC; rem > 0 && chunksThisRun > 0 {
									if elapsed := time.Since(startedAt).Seconds(); elapsed > 0 {
										etaSec = int((elapsed / float64(chunksThisRun)) * float64(rem))
									}
								}
								reportLocked(doneC, uniqueSpans, max(initialTotalItems, maxObservedTotal), subLim, etaSec)
							}
							stateMu.Unlock()
						}
						hdrs, meta, usedLim, err = c.fetchV1Chunk(childCtx, traceID, startOff, endOff, startOff, isLastUnknown, from, to, onSubPage)
					}
					if err != nil {
						if len(hdrs) > 0 {
							stateMu.Lock()
							partialExtras = append(partialExtras, hdrs...)
							recordLocked(hdrs)
							stateMu.Unlock()
						}
						errOnce.Do(func() {
							firstErr = err
							cancel()
						})
						return
					}

					stateMu.Lock()
					pageResults[chIdx-1] = hdrs
					if meta.TotalItems > maxObservedTotal {
						maxObservedTotal = meta.TotalItems
					}
					uniqueSpans := recordLocked(hdrs)
					completed[chIdx] = struct{}{}
					chunksThisRun++
					doneC := len(completed)
					expectedTotal := max(initialTotalItems, maxObservedTotal)

					if ckpt != nil {
						cpList := make([]int, 0, len(completed))
						for cp := range completed {
							cpList = append(cpList, cp)
						}
						sort.Ints(cpList)
						state := lfCheckpoint{
							Version:        lfCheckpointVersion,
							Mode:           "v1",
							TotalPages:     totalChunks,
							TotalSpans:     expectedTotal,
							PageSize:       usedLim,
							ChunkSize:      chunkSize,
							FixedPaging:    fixedPaging,
							Count:          uniqueSpans,
							CompletedPages: cpList,
						}
						if cerr := ckpt.appendPage(hdrs, state); cerr != nil {
							stateMu.Unlock()
							errOnce.Do(func() {
								firstErr = cerr
								cancel()
							})
							return
						}
					}

					etaSec := 0
					if rem := totalChunks - doneC; rem > 0 && chunksThisRun > 0 {
						if elapsed := time.Since(startedAt).Seconds(); elapsed > 0 {
							etaSec = int((elapsed / float64(chunksThisRun)) * float64(rem))
						}
					}
					reportLocked(doneC, uniqueSpans, expectedTotal, usedLim, etaSec)
					stateMu.Unlock()
				}
			}()
		}
		wg.Wait()
	}

	totalHeaders := len(prefix) + len(partialExtras)
	for _, pr := range pageResults {
		totalHeaders += len(pr)
	}
	headers := make([]model.SpanHeader, 0, totalHeaders)
	headers = append(headers, prefix...)
	for _, pr := range pageResults {
		headers = append(headers, pr...)
	}
	headers = append(headers, partialExtras...)
	headers = lfDedupeHeaders(headers)

	expectedTotal := max(initialTotalItems, maxObservedTotal)
	if firstErr != nil {
		return nil, lfWrapPartial(headers, expectedTotal, firstErr)
	}

	if from.IsZero() && to.IsZero() && expectedTotal > 0 && len(headers) < expectedTotal {
		// Bounded head/tail recovery pass when a live trace grew mid-fetch.
		if !fixedPaging && maxObservedTotal > initialTotalItems && chunkSize > 0 {
			recoveryChunks := lfBuildRecoveryChunks(initialTotalItems, maxObservedTotal, totalChunks, chunkSize)
			for _, rc := range recoveryChunks {
				startOff := (rc - 1) * chunkSize
				endOff := rc * chunkSize
				if endOff > maxObservedTotal {
					endOff = maxObservedTotal
				}
				rHdrs, rMeta, _, rErr := c.fetchV1Chunk(ctx, traceID, startOff, endOff, startOff, false, from, to, nil)
				if len(rHdrs) > 0 {
					headers = append(headers, rHdrs...)
					if ckpt != nil {
						_ = ckpt.appendPage(rHdrs, lfCheckpoint{
							Version:    lfCheckpointVersion,
							Mode:       "v1",
							TotalPages: (max(expectedTotal, rMeta.TotalItems) + chunkSize - 1) / chunkSize,
							TotalSpans: max(expectedTotal, rMeta.TotalItems),
							PageSize:   c.aimd.v1Limit(),
							ChunkSize:  chunkSize,
							Count:      len(headers),
						})
					}
				}
				if rMeta.TotalItems > maxObservedTotal {
					maxObservedTotal = rMeta.TotalItems
				}
				if rErr != nil {
					break
				}
			}
			headers = lfDedupeHeaders(headers)
			expectedTotal = max(initialTotalItems, maxObservedTotal)
		}

		if len(headers) < expectedTotal {
			if ckpt != nil {
				newTotalChunks := totalChunks
				if !fixedPaging && chunkSize > 0 {
					newTotalChunks = (expectedTotal + chunkSize - 1) / chunkSize
				}
				// Reset CompletedPages while retaining .part.jsonl spans so retries union cleanly.
				_ = ckpt.appendPage(nil, lfCheckpoint{
					Version:        lfCheckpointVersion,
					Mode:           "v1",
					TotalPages:     newTotalChunks,
					TotalSpans:     expectedTotal,
					PageSize:       c.aimd.v1Limit(),
					ChunkSize:      chunkSize,
					FixedPaging:    fixedPaging,
					Count:          len(headers),
					CompletedPages: nil,
				})
			}
			return nil, &PartialFetchError{
				Fetched:    len(headers),
				TotalSpans: expectedTotal,
				Headers:    headers,
				Cause:      fmt.Errorf("langfuse v1 incomplete fetch: got %d of %d unique spans", len(headers), expectedTotal),
			}
		}
	}

	return headers, nil
}

func lfBuildRecoveryChunks(initialTotal, observedTotal, oldTotalChunks, chunkSize int) []int {
	const (
		maxHeadChunks     = 20
		maxRecoveryChunks = 50
	)
	newTotalChunks := (observedTotal + chunkSize - 1) / chunkSize
	delta := observedTotal - initialTotal
	headCount := (delta+chunkSize-1)/chunkSize + 1
	if headCount > maxHeadChunks {
		headCount = maxHeadChunks
	}
	if headCount > newTotalChunks {
		headCount = newTotalChunks
	}
	seen := make(map[int]struct{}, maxRecoveryChunks)
	out := make([]int, 0, maxRecoveryChunks)
	add := func(ch int) {
		if ch < 1 || ch > newTotalChunks || len(out) >= maxRecoveryChunks {
			return
		}
		if _, ok := seen[ch]; ok {
			return
		}
		seen[ch] = struct{}{}
		out = append(out, ch)
	}
	for ch := 1; ch <= headCount; ch++ {
		add(ch)
	}
	for ch := oldTotalChunks; ch <= newTotalChunks; ch++ {
		add(ch)
	}
	sort.Ints(out)
	return out
}

func (c *LangfuseConnector) fetchV1Page(ctx context.Context, traceID string, page, limit int, from, to time.Time) ([]model.SpanHeader, lfPageMeta, error) {
	q := url.Values{}
	q.Set("traceId", traceID)
	q.Set("page", strconv.Itoa(page))
	q.Set("limit", strconv.Itoa(limit))
	if !from.IsZero() {
		q.Set("fromStartTime", from.UTC().Format(time.RFC3339Nano))
	}
	if !to.IsZero() {
		q.Set("toStartTime", to.UTC().Format(time.RFC3339Nano))
	}
	return c.fetchObservationPage(ctx, "/api/public/observations?"+q.Encode(), traceID)
}

func (c *LangfuseConnector) fetchObservationPage(ctx context.Context, pathAndQuery, fallbackTraceID string) ([]model.SpanHeader, lfPageMeta, error) {
	var headers []model.SpanHeader
	meta, err := c.streamObservationPage(ctx, pathAndQuery, func(obs lfObservation) {
		headers = append(headers, lfNormalizeObservation(obs, fallbackTraceID))
	})
	if err != nil {
		return nil, lfPageMeta{}, err
	}
	return headers, meta, nil
}

func (c *LangfuseConnector) FetchPayload(ctx context.Context, ref model.PayloadRef) (RawPayload, error) {
	spanID := strings.TrimSpace(ref.SpanID)
	if spanID == "" {
		return RawPayload{}, errors.New("span_id is required")
	}
	var obs lfObservation
	if err := c.lfGetJSON(ctx, "/api/public/observations/"+url.PathEscape(spanID), &obs); err != nil {
		if !lfIsUnsupportedEndpoint(err) {
			return RawPayload{}, err
		}
		var v2Err error
		obs, v2Err = c.fetchPayloadV2(ctx, spanID, ref.TraceID)
		if v2Err != nil {
			return RawPayload{}, v2Err
		}
	}
	id := obs.ID
	if id == "" {
		id = spanID
	}
	return RawPayload{
		SpanID:   id,
		Input:    lfRawToString(obs.Input),
		Output:   lfRawToString(obs.Output),
		Metadata: lfStringMap(obs.Metadata),
	}, nil
}

func (c *LangfuseConnector) fetchPayloadV2(ctx context.Context, spanID, traceID string) (lfObservation, error) {
	filterBytes, err := json.Marshal([]lfV2Filter{{
		Type:     "string",
		Column:   "id",
		Operator: "=",
		Value:    spanID,
	}})
	if err != nil {
		return lfObservation{}, fmt.Errorf("langfuse encode v2 filter: %w", err)
	}
	q := url.Values{}
	q.Set("fields", "core,io,metadata")
	q.Set("limit", "1")
	if tid := strings.TrimSpace(traceID); tid != "" {
		q.Set("traceId", tid)
	}
	q.Set("filter", string(filterBytes))

	var resp lfObservationsResponse
	if err := c.lfGetJSON(ctx, "/api/public/v2/observations?"+q.Encode(), &resp); err != nil {
		return lfObservation{}, err
	}
	if len(resp.Data) == 0 {
		return lfObservation{}, fmt.Errorf("langfuse observation %q not found", spanID)
	}
	return resp.Data[0], nil
}

func (c *LangfuseConnector) lfDoRequest(ctx context.Context, pathAndQuery string) (*http.Response, error) {
	for attempt := 0; attempt <= lfMaxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+pathAndQuery, nil)
		if err != nil {
			return nil, fmt.Errorf("langfuse build request: %w", err)
		}
		req.SetBasicAuth(c.publicKey, c.secretKey)
		req.Header.Set("Accept", "application/json")

		resp, err := c.client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("langfuse request failed: %w", err)
		}
		if (resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable) && attempt < lfMaxRetries {
			delay := lfRetryDelay(resp.Header.Get("Retry-After"), attempt)
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			if err := lfSleepCtx(ctx, delay); err != nil {
				return nil, err
			}
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			msg := strings.TrimSpace(string(body))
			if len(msg) > 256 {
				msg = msg[:256]
			}
			return nil, &lfHTTPError{StatusCode: resp.StatusCode, Body: msg}
		}
		return resp, nil
	}
	return nil, errors.New("langfuse request retries exhausted")
}

func (c *LangfuseConnector) lfGetJSON(ctx context.Context, pathAndQuery string, dst any) error {
	resp, err := c.lfDoRequest(ctx, pathAndQuery)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBodyBytes+1))
	if err != nil {
		return fmt.Errorf("langfuse read response: %w", err)
	}
	if int64(len(body)) > c.maxBodyBytes {
		return fmt.Errorf("langfuse response exceeded %d-byte limit: %w", c.maxBodyBytes, ErrResponseTooLarge)
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("langfuse decode response: %w", err)
	}
	return nil
}

func (c *LangfuseConnector) streamObservationPage(ctx context.Context, pathAndQuery string, onObs func(lfObservation)) (lfPageMeta, error) {
	resp, err := c.lfDoRequest(ctx, pathAndQuery)
	if err != nil {
		return lfPageMeta{}, err
	}
	defer resp.Body.Close()

	lr := newLimitCheckReader(resp.Body, c.maxBodyBytes)
	dec := json.NewDecoder(lr)

	tok, err := dec.Token()
	if err != nil {
		return lfPageMeta{}, lfWrapDecodeErr(lr, err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return lfPageMeta{}, fmt.Errorf("langfuse decode response: expected JSON object, got %v", tok)
	}

	var meta lfPageMeta
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return lfPageMeta{}, lfWrapDecodeErr(lr, err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return lfPageMeta{}, fmt.Errorf("langfuse decode response: expected object key, got %v", keyTok)
		}
		switch key {
		case "data":
			tok, err := dec.Token()
			if err != nil {
				return lfPageMeta{}, lfWrapDecodeErr(lr, err)
			}
			if tok == nil {
				continue
			}
			if delim, ok := tok.(json.Delim); !ok || delim != '[' {
				return lfPageMeta{}, fmt.Errorf("langfuse decode response: expected data array, got %v", tok)
			}
			for dec.More() {
				var obs lfObservation
				if err := dec.Decode(&obs); err != nil {
					return lfPageMeta{}, lfWrapDecodeErr(lr, err)
				}
				onObs(obs)
			}
			if _, err := dec.Token(); err != nil {
				return lfPageMeta{}, lfWrapDecodeErr(lr, err)
			}
		case "meta":
			if err := dec.Decode(&meta); err != nil {
				return lfPageMeta{}, lfWrapDecodeErr(lr, err)
			}
		default:
			var skip json.RawMessage
			if err := dec.Decode(&skip); err != nil {
				return lfPageMeta{}, lfWrapDecodeErr(lr, err)
			}
		}
	}
	if _, err := dec.Token(); err != nil {
		return lfPageMeta{}, lfWrapDecodeErr(lr, err)
	}
	if lr.exceeded {
		return lfPageMeta{}, lr.limitErr()
	}
	return meta, nil
}

type limitCheckReader struct {
	r         io.Reader
	remaining int64
	limit     int64
	exceeded  bool
}

func newLimitCheckReader(r io.Reader, limit int64) *limitCheckReader {
	return &limitCheckReader{
		r:         r,
		remaining: limit + 1,
		limit:     limit,
	}
}

func (l *limitCheckReader) limitErr() error {
	return fmt.Errorf("langfuse response exceeded %d-byte limit: %w", l.limit, ErrResponseTooLarge)
}

func (l *limitCheckReader) Read(p []byte) (int, error) {
	if l.exceeded {
		return 0, l.limitErr()
	}
	if len(p) == 0 {
		return 0, nil
	}
	if int64(len(p)) > l.remaining {
		p = p[:l.remaining]
	}
	n, err := l.r.Read(p)
	l.remaining -= int64(n)
	if l.remaining <= 0 {
		l.exceeded = true
		return 0, l.limitErr()
	}
	return n, err
}

func lfWrapDecodeErr(lr *limitCheckReader, err error) error {
	if lr.exceeded || errors.Is(err, ErrResponseTooLarge) {
		return lr.limitErr()
	}
	return fmt.Errorf("langfuse decode response: %w", err)
}

type lfHTTPError struct {
	StatusCode int
	Body       string
}

func (e *lfHTTPError) Error() string {
	return fmt.Sprintf("langfuse HTTP %d: %s", e.StatusCode, e.Body)
}

func lfIsStatus(err error, code int) bool {
	var httpErr *lfHTTPError
	return errors.As(err, &httpErr) && httpErr.StatusCode == code
}

func lfIsUnsupportedEndpoint(err error) bool {
	var httpErr *lfHTTPError
	if !errors.As(err, &httpErr) {
		return false
	}
	return httpErr.StatusCode == http.StatusNotFound ||
		httpErr.StatusCode == http.StatusMethodNotAllowed ||
		httpErr.StatusCode == http.StatusNotImplemented
}

func lfRetryDelay(retryAfter string, attempt int) time.Duration {
	fallback := 250 * time.Millisecond
	if attempt > 0 {
		fallback = 750 * time.Millisecond
	}
	ra := strings.TrimSpace(retryAfter)
	if ra == "" {
		return fallback
	}
	if secs, err := strconv.Atoi(ra); err == nil && secs >= 0 {
		d := time.Duration(secs) * time.Second
		if d > lfMaxRetryAfter {
			return lfMaxRetryAfter
		}
		return d
	}
	if t, err := http.ParseTime(ra); err == nil {
		d := time.Until(t)
		if d < 0 {
			return 0
		}
		if d > lfMaxRetryAfter {
			return lfMaxRetryAfter
		}
		return d
	}
	return fallback
}

func lfSleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type lfV2Filter struct {
	Type     string `json:"type"`
	Column   string `json:"column"`
	Operator string `json:"operator"`
	Value    string `json:"value"`
}

type lfTracesResponse struct {
	Data []lfTrace `json:"data"`
}

type lfTrace struct {
	ID           string            `json:"id"`
	Name         string            `json:"name"`
	Timestamp    string            `json:"timestamp"`
	TotalCost    float64           `json:"totalCost"`
	Observations []json.RawMessage `json:"observations"`
}

type lfObservationsResponse struct {
	Data []lfObservation `json:"data"`
	Meta lfPageMeta      `json:"meta"`
}

type lfPageMeta struct {
	Page       int    `json:"page"`
	Limit      int    `json:"limit"`
	TotalItems int    `json:"totalItems"`
	TotalPages int    `json:"totalPages"`
	Cursor     string `json:"cursor"`
}

type lfObservation struct {
	ID                  string             `json:"id"`
	TraceID             string             `json:"traceId"`
	TraceName           string             `json:"traceName"`
	ParentObservationID string             `json:"parentObservationId"`
	Type                string             `json:"type"`
	Name                string             `json:"name"`
	Model               string             `json:"model"`
	ProvidedModelName   string             `json:"providedModelName"`
	StartTime           string             `json:"startTime"`
	EndTime             string             `json:"endTime"`
	CompletionStartTime string             `json:"completionStartTime"`
	Level               string             `json:"level"`
	StatusMessage       string             `json:"statusMessage"`
	CalculatedTotalCost *float64           `json:"calculatedTotalCost"`
	TotalCost           *float64           `json:"totalCost"`
	CostDetails         map[string]float64 `json:"costDetails"`
	UsageDetails        map[string]float64 `json:"usageDetails"`
	Usage               *lfUsage           `json:"usage"`
	Metadata            map[string]any     `json:"metadata"`
	Input               json.RawMessage    `json:"input"`
	Output              json.RawMessage    `json:"output"`
}

type lfUsage struct {
	Input            int64 `json:"input"`
	Output           int64 `json:"output"`
	PromptTokens     int64 `json:"promptTokens"`
	CompletionTokens int64 `json:"completionTokens"`
	CachedInput      int64 `json:"cachedInputTokens"`
	Reasoning        int64 `json:"reasoningTokens"`
}

func lfNormalizeObservation(obs lfObservation, fallbackTraceID string) model.SpanHeader {
	traceID := obs.TraceID
	if traceID == "" {
		traceID = fallbackTraceID
	}
	start, _ := lfParseTime(obs.StartTime)
	end, ok := lfParseTime(obs.EndTime)
	if !ok || end.Before(start) {
		end = start
	}
	var ttftMs float64
	if compStart, ok := lfParseTime(obs.CompletionStartTime); ok && !start.IsZero() && !compStart.Before(start) {
		ttftMs = float64(compStart.Sub(start)) / float64(time.Millisecond)
	}
	modelName := strings.TrimSpace(obs.ProvidedModelName)
	if modelName == "" {
		modelName = strings.TrimSpace(obs.Model)
	}
	cost := lfResolveCost(obs)

	status := model.SpanStatusOK
	errSig := ""
	if strings.EqualFold(strings.TrimSpace(obs.Level), "ERROR") {
		status = model.SpanStatusError
		errSig = strings.TrimSpace(obs.StatusMessage)
		if errSig == "" {
			errSig = "error"
		}
	}

	meta := lfStringMap(obs.Metadata)
	provider := firstAttr(meta, "provider", "gen_ai.system", "llm.provider")
	workflowNode := firstAttr(meta, "workflow_node", "langgraph_node", "gen_ai.agent.name")

	return model.SpanHeader{
		SpanID:         obs.ID,
		TraceID:        traceID,
		ParentSpanID:   obs.ParentObservationID,
		Name:           obs.Name,
		Kind:           lfClassifyKind(obs.Type, obs.Name, meta),
		Model:          modelName,
		Provider:       provider,
		StartTime:      start,
		EndTime:        end,
		TTFTMs:         ttftMs,
		Tokens:         lfNormalizeTokens(obs.UsageDetails, obs.Usage),
		CostUSD:        cost,
		Status:         status,
		ErrorSignature: errSig,
		WorkflowNode:   workflowNode,
		Payload: model.PayloadRef{
			Backend:     "langfuse",
			TraceID:     traceID,
			SpanID:      obs.ID,
			InputBytes:  lfRawBytes(obs.Input),
			OutputBytes: lfRawBytes(obs.Output),
			Loaded:      false,
		},
	}
}

func lfResolveCost(obs lfObservation) float64 {
	if obs.CalculatedTotalCost != nil {
		return lfClampFloat(*obs.CalculatedTotalCost)
	}
	if obs.TotalCost != nil {
		return lfClampFloat(*obs.TotalCost)
	}
	if len(obs.CostDetails) == 0 {
		return 0
	}
	if total, ok := obs.CostDetails["total"]; ok {
		return lfClampFloat(total)
	}
	var sum float64
	for _, v := range obs.CostDetails {
		if v > 0 {
			sum += v
		}
	}
	return lfClampFloat(sum)
}

func lfClassifyKind(obsType, name string, meta map[string]string) model.SpanKind {
	switch strings.ToUpper(strings.TrimSpace(obsType)) {
	case "GENERATION":
		return model.SpanKindLLM
	case "AGENT":
		return model.SpanKindAgent
	case "TOOL":
		return model.SpanKindTool
	case "CHAIN", "WORKFLOW":
		return model.SpanKindWorkflow
	case "RETRIEVER", "EMBEDDING":
		return model.SpanKindRetrieval
	case "GUARDRAIL", "EVALUATOR":
		return model.SpanKindGuardrail
	case "SPAN":
		hint := strings.ToLower(name + " " + meta["kind"] + " " + meta["span_type"])
		switch {
		case strings.Contains(hint, "agent"):
			return model.SpanKindAgent
		case strings.Contains(hint, "workflow") || strings.Contains(hint, "chain") || strings.Contains(hint, "graph"):
			return model.SpanKindWorkflow
		default:
			return model.SpanKindTool
		}
	case "EVENT":
		return model.SpanKindUnknown
	default:
		return model.SpanKindUnknown
	}
}

func lfNormalizeTokens(details map[string]float64, usage *lfUsage) model.TokenUsage {
	t := model.TokenUsage{
		Input:         lfDetailInt(details, "input", "prompt_tokens", "input_tokens"),
		Output:        lfDetailInt(details, "output", "completion_tokens", "output_tokens"),
		CachedInput:   lfDetailInt(details, "input_cache_read", "cached_input_tokens", "cache_read_input_tokens", "cached_tokens"),
		Reasoning:     lfDetailInt(details, "output_reasoning", "reasoning_tokens", "reasoning"),
		UncachedInput: lfDetailInt(details, "input_uncached", "uncached_input_tokens"),
	}
	if usage != nil {
		if t.Input == 0 {
			t.Input = lfFirstPos(usage.Input, usage.PromptTokens)
		}
		if t.Output == 0 {
			t.Output = lfFirstPos(usage.Output, usage.CompletionTokens)
		}
		if t.CachedInput == 0 && usage.CachedInput > 0 {
			t.CachedInput = usage.CachedInput
		}
		if t.Reasoning == 0 && usage.Reasoning > 0 {
			t.Reasoning = usage.Reasoning
		}
	}
	if t.UncachedInput == 0 && t.Input > 0 && t.CachedInput > 0 && t.Input >= t.CachedInput {
		t.UncachedInput = t.Input - t.CachedInput
	}
	return t
}

func lfDetailInt(details map[string]float64, keys ...string) int64 {
	for _, k := range keys {
		if v, ok := details[k]; ok && v > 0 {
			return int64(v)
		}
	}
	return 0
}

func lfFirstPos(vals ...int64) int64 {
	for _, v := range vals {
		if v > 0 {
			return v
		}
	}
	return 0
}

func lfParseTime(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UTC(), true
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC(), true
	}
	return time.Time{}, false
}

func lfClampFloat(v float64) float64 {
	if v < 0 {
		return 0
	}
	return v
}

func lfRawBytes(raw json.RawMessage) int64 {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0
	}
	return int64(len(trimmed))
}

func lfRawToString(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	return trimmed
}

func lfStringMap(src map[string]any) map[string]string {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]string, len(src))
	for k, v := range src {
		if v == nil {
			continue
		}
		switch val := v.(type) {
		case string:
			out[k] = val
		case float64:
			out[k] = strconv.FormatFloat(val, 'f', -1, 64)
		case bool:
			out[k] = strconv.FormatBool(val)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
