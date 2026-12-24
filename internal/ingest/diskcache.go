package ingest

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/redact"
)

const (
	defaultDiskCacheTTL      = time.Hour
	defaultDiskCacheMaxBytes = int64(512 << 20)
	gzipMemberSpanLimit      = 4096
	diskCacheDirPerm         = 0o700
	diskCacheFilePerm        = 0o600
	dataFileSuffix           = ".jsonl.gz"
	metaFileSuffix           = ".meta.json"
)

// DiskCacheConfig configures the local 0600 TTL header disk cache decorator.
type DiskCacheConfig struct {
	Dir        string
	TTL        time.Duration
	MaxBytes   int64
	AccountKey string
	BaseURL    string
	BypassRead bool
}

// CacheEntryInfo describes a single cached trace entry on disk.
type CacheEntryInfo struct {
	Key       string    `json:"key"`
	Backend   string    `json:"backend"`
	TraceID   string    `json:"trace_id"`
	SpanCount int       `json:"span_count"`
	SizeBytes int64     `json:"size_bytes"`
	FetchedAt time.Time `json:"fetched_at"`
}

type cacheMeta struct {
	Backend   string    `json:"backend"`
	TraceID   string    `json:"trace_id"`
	SpanCount int       `json:"span_count"`
	FetchedAt time.Time `json:"fetched_at"`
	Complete  bool      `json:"complete"`
}

// CachedConnector wraps a Connector with a local 0600 TTL header disk cache.
type CachedConnector struct {
	inner             Connector
	cfg               DiskCacheConfig
	normalizedBaseURL string
	accountHash       string
	redactor          *redact.Redactor
	now               func() time.Time
	mu                sync.Mutex
}

var (
	_ Connector           = (*CachedConnector)(nil)
	_ BatchPayloadFetcher = (*CachedConnector)(nil)
	_ RemoteTriager       = (*CachedConnector)(nil)
	_ WindowFetcher       = (*CachedConnector)(nil)
	_ TraceEstimator      = (*CachedConnector)(nil)
)

// NewCachedConnector creates a disk-cached decorator around inner.
func NewCachedConnector(inner Connector, cfg DiskCacheConfig) (*CachedConnector, error) {
	if inner == nil {
		return nil, errors.New("ingest: inner connector is required")
	}
	dir, err := resolveCacheDir(cfg.Dir)
	if err != nil {
		return nil, err
	}
	if err := ensureSecureDir(dir); err != nil {
		return nil, err
	}
	cfg.Dir = dir
	if cfg.TTL <= 0 {
		cfg.TTL = defaultDiskCacheTTL
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = defaultDiskCacheMaxBytes
	}

	acctSum := sha256.Sum256([]byte(cfg.AccountKey))
	acctHex := hex.EncodeToString(acctSum[:])[:8]

	return &CachedConnector{
		inner:             inner,
		cfg:               cfg,
		normalizedBaseURL: normalizeBaseURL(cfg.BaseURL),
		accountHash:       acctHex,
		redactor:          redact.Default(),
		now:               time.Now,
	}, nil
}

// Name returns the wrapped connector's backend name.
func (c *CachedConnector) Name() string {
	return c.inner.Name()
}

// ListTraces delegates trace discovery directly to the wrapped connector.
func (c *CachedConnector) ListTraces(ctx context.Context, opts ListOptions) ([]TraceMeta, error) {
	return c.inner.ListTraces(ctx, opts)
}

// FetchPayload delegates Zoom 3 payload loading directly without caching payloads on disk.
func (c *CachedConnector) FetchPayload(ctx context.Context, ref model.PayloadRef) (RawPayload, error) {
	return c.inner.FetchPayload(ctx, ref)
}

// FetchPayloads forwards batched payload loads without persisting payloads to disk.
func (c *CachedConnector) FetchPayloads(ctx context.Context, refs []model.PayloadRef) (map[string]RawPayload, error) {
	if bf, ok := c.inner.(BatchPayloadFetcher); ok {
		return bf.FetchPayloads(ctx, refs)
	}
	payloads, fetchErrs, _, _ := FetchPayloadWindow(ctx, c.inner, nil, refs, 0)
	var firstErr error
	for _, ref := range refs {
		if err := fetchErrs[ref.SpanID]; err != nil {
			firstErr = err
			break
		}
	}
	return payloads, firstErr
}

// TriageRemote forwards remote triage when supported by the wrapped connector.
func (c *CachedConnector) TriageRemote(ctx context.Context, traceID string, opts RemoteTriageOptions) (model.TraceSummary, error) {
	rt, ok := c.inner.(RemoteTriager)
	if !ok {
		return model.TraceSummary{}, fmt.Errorf("ingest: connector %q does not support remote triage", c.inner.Name())
	}
	return rt.TriageRemote(ctx, traceID, opts)
}

// EstimateFetch returns an instant cache estimate on hit or delegates to the inner estimator.
func (c *CachedConnector) EstimateFetch(ctx context.Context, traceID string) (TraceEstimate, error) {
	if !c.cfg.BypassRead {
		key := c.cacheKey(traceID)
		if headers, hit, err := c.readEntry(key, traceID); err == nil && hit {
			return TraceEstimate{
				TotalSpans: len(headers),
				APIMode:    "cache",
			}, nil
		}
	}
	if te, ok := c.inner.(TraceEstimator); ok {
		return te.EstimateFetch(ctx, traceID)
	}
	return TraceEstimate{}, nil
}

// FetchHeadersWindow forwards bounded window fetches or filters cached headers by [from, to].
func (c *CachedConnector) FetchHeadersWindow(ctx context.Context, traceID string, from, to time.Time) ([]model.SpanHeader, error) {
	if wf, ok := c.inner.(WindowFetcher); ok {
		return wf.FetchHeadersWindow(ctx, traceID, from, to)
	}
	headers, err := c.FetchHeaders(ctx, traceID)
	if err != nil {
		return nil, err
	}
	return filterHeadersWindow(headers, from, to), nil
}

// FetchHeaders serves fresh cached span headers or fetches, redacts, and caches them.
func (c *CachedConnector) FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := c.cacheKey(traceID)

	if !c.cfg.BypassRead {
		headers, hit, err := c.readEntry(key, traceID)
		if err != nil {
			return nil, err
		}
		if hit {
			ReportProgress(ctx, FetchProgress{
				Phase:        "cached",
				TraceID:      traceID,
				Backend:      c.inner.Name(),
				SpansFetched: len(headers),
				TotalSpans:   len(headers),
				Percent:      100,
				CacheHit:     true,
				Message:      fmt.Sprintf("Loaded %d spans from local cache", len(headers)),
			})
			return headers, nil
		}
	}

	headers, err := c.inner.FetchHeaders(ctx, traceID)
	if err != nil {
		return headers, err
	}

	sanitized := c.redactHeaders(headers)
	if err := c.writeEntry(key, traceID, sanitized); err != nil {
		return nil, err
	}
	return sanitized, nil
}

// ListCacheEntries lists all valid cached trace entries in dir.
func ListCacheEntries(dir string) ([]CacheEntryInfo, error) {
	resolved, err := resolveCacheDir(dir)
	if err != nil {
		return nil, err
	}
	exists, err := checkSecureDirIfExists(resolved)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, nil
	}

	dirEntries, err := os.ReadDir(resolved)
	if err != nil {
		return nil, fmt.Errorf("ingest: read cache dir: %w", err)
	}

	var entries []CacheEntryInfo
	for _, de := range dirEntries {
		name := de.Name()
		if !strings.HasSuffix(name, metaFileSuffix) {
			continue
		}
		metaPath := filepath.Join(resolved, name)
		metaInfo, err := lstatRegularFile(metaPath)
		if err != nil {
			continue
		}
		raw, err := os.ReadFile(metaPath)
		if err != nil {
			continue
		}
		var meta cacheMeta
		if err := json.Unmarshal(raw, &meta); err != nil || !meta.Complete {
			continue
		}
		key := strings.TrimSuffix(name, metaFileSuffix)
		dataPath := filepath.Join(resolved, key+dataFileSuffix)
		dataInfo, err := lstatRegularFile(dataPath)
		if err != nil {
			continue
		}
		headers, err := readGzipJSONL(dataPath)
		if err != nil || len(headers) != meta.SpanCount {
			continue
		}
		size := metaInfo.Size() + dataInfo.Size()
		entries = append(entries, CacheEntryInfo{
			Key:       key,
			Backend:   meta.Backend,
			TraceID:   meta.TraceID,
			SpanCount: meta.SpanCount,
			SizeBytes: size,
			FetchedAt: meta.FetchedAt,
		})
	}

	sort.Slice(entries, func(i, j int) bool {
		if !entries[i].FetchedAt.Equal(entries[j].FetchedAt) {
			return entries[i].FetchedAt.After(entries[j].FetchedAt)
		}
		return entries[i].Key < entries[j].Key
	})
	return entries, nil
}

// ClearCache removes all cached trace entries in dir and returns the number of entries cleared.
func ClearCache(dir string) (int, error) {
	resolved, err := resolveCacheDir(dir)
	if err != nil {
		return 0, err
	}
	exists, err := checkSecureDirIfExists(resolved)
	if err != nil {
		return 0, err
	}
	if !exists {
		return 0, nil
	}

	dirEntries, err := os.ReadDir(resolved)
	if err != nil {
		return 0, fmt.Errorf("ingest: read cache dir: %w", err)
	}

	removedKeys := make(map[string]struct{})
	for _, de := range dirEntries {
		name := de.Name()
		path := filepath.Join(resolved, name)
		if _, err := lstatRegularFile(path); err != nil {
			continue
		}
		switch {
		case strings.HasSuffix(name, metaFileSuffix):
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return len(removedKeys), err
			}
			removedKeys[strings.TrimSuffix(name, metaFileSuffix)] = struct{}{}
		case strings.HasSuffix(name, dataFileSuffix):
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return len(removedKeys), err
			}
			removedKeys[strings.TrimSuffix(name, dataFileSuffix)] = struct{}{}
		case strings.HasPrefix(name, ".tmp-"):
			_ = os.Remove(path)
		}
	}
	return len(removedKeys), nil
}

func (c *CachedConnector) cacheKey(traceID string) string {
	raw := c.inner.Name() + "|" + c.normalizedBaseURL + "|" + c.accountHash + "|" + traceID
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func (c *CachedConnector) readEntry(key, traceID string) ([]model.SpanHeader, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := checkSecureDir(c.cfg.Dir); err != nil {
		return nil, false, err
	}

	metaPath := filepath.Join(c.cfg.Dir, key+metaFileSuffix)
	dataPath := filepath.Join(c.cfg.Dir, key+dataFileSuffix)

	if err := rejectSymlink(metaPath); err != nil {
		return nil, false, err
	}
	if err := rejectSymlink(dataPath); err != nil {
		return nil, false, err
	}

	rawMeta, err := os.ReadFile(metaPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, nil
	}

	var meta cacheMeta
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		return nil, false, nil
	}
	if !meta.Complete || meta.Backend != c.inner.Name() || meta.TraceID != traceID {
		return nil, false, nil
	}
	now := c.now()
	if now.Sub(meta.FetchedAt) > c.cfg.TTL {
		return nil, false, nil
	}

	headers, err := readGzipJSONL(dataPath)
	if err != nil || len(headers) != meta.SpanCount {
		return nil, false, nil
	}

	_ = os.Chtimes(metaPath, now, now)
	_ = os.Chtimes(dataPath, now, now)
	return headers, true, nil
}

func (c *CachedConnector) writeEntry(key, traceID string, headers []model.SpanHeader) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := ensureSecureDir(c.cfg.Dir); err != nil {
		return err
	}

	metaPath := filepath.Join(c.cfg.Dir, key+metaFileSuffix)
	dataPath := filepath.Join(c.cfg.Dir, key+dataFileSuffix)

	if err := rejectSymlink(dataPath); err != nil {
		return err
	}
	if err := rejectSymlink(metaPath); err != nil {
		return err
	}

	if err := writeGzipJSONLAtomic(c.cfg.Dir, dataPath, headers); err != nil {
		return err
	}

	meta := cacheMeta{
		Backend:   c.inner.Name(),
		TraceID:   traceID,
		SpanCount: len(headers),
		FetchedAt: c.now().UTC(),
		Complete:  true,
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("ingest: marshal cache meta: %w", err)
	}
	if err := writeFileAtomic(c.cfg.Dir, metaPath, metaBytes); err != nil {
		return err
	}

	return evictLRU(c.cfg.Dir, c.cfg.MaxBytes, key)
}

func (c *CachedConnector) redactHeaders(headers []model.SpanHeader) []model.SpanHeader {
	out := make([]model.SpanHeader, len(headers))
	for i, sp := range headers {
		if sp.ErrorSignature != "" {
			sp.ErrorSignature, _ = c.redactor.Redact(sp.ErrorSignature)
		}
		out[i] = sp
	}
	return out
}

func writeGzipJSONLAtomic(dir, targetPath string, headers []model.SpanHeader) error {
	tmpFile, err := os.CreateTemp(dir, ".tmp-data-*")
	if err != nil {
		return fmt.Errorf("ingest: create temp cache file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmpFile.Chmod(diskCacheFilePerm); err != nil {
		return fmt.Errorf("ingest: chmod temp cache file: %w", err)
	}

	gz := gzip.NewWriter(tmpFile)
	for i, sp := range headers {
		if i > 0 && i%gzipMemberSpanLimit == 0 {
			if err := gz.Close(); err != nil {
				return fmt.Errorf("ingest: flush gzip member: %w", err)
			}
			gz.Reset(tmpFile)
		}
		line, err := json.Marshal(sp)
		if err != nil {
			return fmt.Errorf("ingest: marshal span header: %w", err)
		}
		line = append(line, '\n')
		if _, err := gz.Write(line); err != nil {
			return fmt.Errorf("ingest: write gzip span: %w", err)
		}
	}
	if err := gz.Close(); err != nil {
		return fmt.Errorf("ingest: close gzip writer: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		return fmt.Errorf("ingest: sync temp cache file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("ingest: close temp cache file: %w", err)
	}
	if err := rejectSymlink(targetPath); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return fmt.Errorf("ingest: rename cache file: %w", err)
	}
	cleanup = false
	return nil
}

func writeFileAtomic(dir, targetPath string, data []byte) error {
	tmpFile, err := os.CreateTemp(dir, ".tmp-meta-*")
	if err != nil {
		return fmt.Errorf("ingest: create temp meta file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmpFile.Chmod(diskCacheFilePerm); err != nil {
		return fmt.Errorf("ingest: chmod temp meta file: %w", err)
	}
	if _, err := tmpFile.Write(data); err != nil {
		return fmt.Errorf("ingest: write temp meta file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		return fmt.Errorf("ingest: sync temp meta file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("ingest: close temp meta file: %w", err)
	}
	if err := rejectSymlink(targetPath); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return fmt.Errorf("ingest: rename meta file: %w", err)
	}
	cleanup = false
	return nil
}

func readGzipJSONL(path string) ([]model.SpanHeader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	gr, err := gzip.NewReader(f)
	if err != nil {
		return nil, err
	}
	defer gr.Close()
	gr.Multistream(true)

	dec := json.NewDecoder(bufio.NewReaderSize(gr, 64*1024))
	headers := make([]model.SpanHeader, 0)
	for {
		var sp model.SpanHeader
		if err := dec.Decode(&sp); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		headers = append(headers, sp)
	}
	return headers, nil
}

type lruEntry struct {
	key     string
	size    int64
	modTime time.Time
}

func evictLRU(dir string, maxBytes int64, keepKey string) error {
	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("ingest: scan cache for eviction: %w", err)
	}

	byKey := make(map[string]*lruEntry)
	var total int64
	for _, de := range dirEntries {
		name := de.Name()
		var key string
		switch {
		case strings.HasSuffix(name, metaFileSuffix):
			key = strings.TrimSuffix(name, metaFileSuffix)
		case strings.HasSuffix(name, dataFileSuffix):
			key = strings.TrimSuffix(name, dataFileSuffix)
		default:
			continue
		}
		info, err := lstatRegularFile(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		entry, ok := byKey[key]
		if !ok {
			entry = &lruEntry{key: key, modTime: info.ModTime()}
			byKey[key] = entry
		}
		entry.size += info.Size()
		if info.ModTime().After(entry.modTime) {
			entry.modTime = info.ModTime()
		}
		total += info.Size()
	}

	if total <= maxBytes {
		return nil
	}

	list := make([]*lruEntry, 0, len(byKey))
	for _, e := range byKey {
		list = append(list, e)
	}
	sort.Slice(list, func(i, j int) bool {
		if !list[i].modTime.Equal(list[j].modTime) {
			return list[i].modTime.Before(list[j].modTime)
		}
		return list[i].key < list[j].key
	})

	for _, e := range list {
		if total <= maxBytes {
			break
		}
		if e.key == keepKey {
			continue
		}
		_ = os.Remove(filepath.Join(dir, e.key+metaFileSuffix))
		_ = os.Remove(filepath.Join(dir, e.key+dataFileSuffix))
		total -= e.size
	}
	return nil
}

func filterHeadersWindow(headers []model.SpanHeader, from, to time.Time) []model.SpanHeader {
	if from.IsZero() && to.IsZero() {
		return headers
	}
	out := make([]model.SpanHeader, 0, len(headers))
	for _, sp := range headers {
		end := sp.EndTime
		if end.IsZero() {
			end = sp.StartTime
		}
		if !from.IsZero() && end.Before(from) {
			continue
		}
		if !to.IsZero() && sp.StartTime.After(to) {
			continue
		}
		out = append(out, sp)
	}
	return out
}

func resolveCacheDir(dir string) (string, error) {
	if strings.TrimSpace(dir) != "" {
		return filepath.Clean(dir), nil
	}
	base, err := os.UserCacheDir()
	if err != nil {
		return "", fmt.Errorf("ingest: resolve user cache dir: %w", err)
	}
	return filepath.Join(base, "seismo", "traces"), nil
}

func ensureSecureDir(dir string) error {
	info, err := os.Lstat(dir)
	if err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("ingest: cache dir %q must not be a symlink", dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("ingest: cache path %q is not a directory", dir)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("ingest: stat cache dir: %w", err)
	}
	if err := os.MkdirAll(dir, diskCacheDirPerm); err != nil {
		return fmt.Errorf("ingest: create cache dir: %w", err)
	}
	if err := os.Chmod(dir, diskCacheDirPerm); err != nil {
		return fmt.Errorf("ingest: chmod cache dir: %w", err)
	}
	return checkSecureDir(dir)
}

func checkSecureDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("ingest: stat cache dir: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("ingest: cache dir %q must not be a symlink", dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("ingest: cache path %q is not a directory", dir)
	}
	return nil
}

func checkSecureDirIfExists(dir string) (bool, error) {
	info, err := os.Lstat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("ingest: stat cache dir: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("ingest: cache dir %q must not be a symlink", dir)
	}
	if !info.IsDir() {
		return false, fmt.Errorf("ingest: cache path %q is not a directory", dir)
	}
	return true, nil
}

func rejectSymlink(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("ingest: stat cache file: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("ingest: cache file %q must not be a symlink", path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("ingest: cache file %q is not a regular file", path)
	}
	return nil
}

func lstatRegularFile(path string) (os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("ingest: %q is not a regular file", path)
	}
	return info, nil
}

func normalizeBaseURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return strings.ToLower(strings.TrimRight(trimmed, "/"))
	}
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	u.Path = strings.TrimRight(u.Path, "/")
	return u.String()
}
