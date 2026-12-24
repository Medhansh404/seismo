package ingest

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/redact"
)

const (
	SliceDefaultMaxBytes      = 4096
	SliceDefaultMaxLines      = 80
	SliceDefaultMaxTotalBytes = 16384
	SliceHardMaxTotalBytes    = 262144

	fileIndexMaxCachedFiles = 16
)

// SlicePayload bounds and redacts raw Zoom 3 payloads according to opts.
func SlicePayload(raw RawPayload, opts SliceOptions) PayloadSlice {
	maxBytes := opts.MaxBytes
	if maxBytes <= 0 {
		maxBytes = SliceDefaultMaxBytes
	}
	maxLines := opts.MaxLines
	if maxLines <= 0 {
		maxLines = SliceDefaultMaxLines
	}
	offset := opts.OffsetBytes
	if offset < 0 {
		offset = 0
	}

	extractStart := time.Now()
	var sig ExtractedSignal
	if needsExtraction(raw) {
		sig = ExtractSignal(raw)
	} else {
		sig = ExtractedSignal{Input: raw.Input, Output: raw.Output}
	}
	extractUs := time.Since(extractStart).Microseconds()

	inSlice, inTrunc := sliceBoundText(sig.Input, offset, maxLines, maxBytes)
	outSlice, outTrunc := sliceBoundText(sig.Output, offset, maxLines, maxBytes)
	thinkSlice, _ := sliceBoundText(sig.Thinking, 0, maxLines, maxBytes)
	errSlice, _ := sliceBoundText(sig.Error, 0, maxLines, maxBytes)
	metaSlice, _ := sliceBoundText(sig.Extra, 0, maxLines, maxBytes)

	redactStart := time.Now()
	redactedCount := 0
	redacted := !opts.NoRedact
	if redacted {
		redactor := opts.Redactor
		if redactor == nil {
			redactor = redact.Default()
		}
		var n int
		thinkSlice, n = redactor.Redact(thinkSlice)
		redactedCount += n
		inSlice, n = redactor.Redact(inSlice)
		redactedCount += n
		outSlice, n = redactor.Redact(outSlice)
		redactedCount += n
		errSlice, n = redactor.Redact(errSlice)
		redactedCount += n
		metaSlice, n = redactor.Redact(metaSlice)
		redactedCount += n
	}
	redactUs := time.Since(redactStart).Microseconds()

	inTotal := len(raw.Input)
	if inTotal == 0 {
		inTotal = len(sig.Input)
	}
	outTotal := len(raw.Output)
	if outTotal == 0 {
		outTotal = len(sig.Output)
	}

	ps := PayloadSlice{
		SpanID:           raw.SpanID,
		ThinkingSlice:    thinkSlice,
		InputSlice:       inSlice,
		OutputSlice:      outSlice,
		ErrorSlice:       errSlice,
		MetadataSlice:    metaSlice,
		InputTruncated:   inTrunc,
		OutputTruncated:  outTrunc,
		InputTotalBytes:  inTotal,
		OutputTotalBytes: outTotal,
		RedactedCount:    redactedCount,
		Redacted:         redacted,
		ExtractedPaths:   sig.Paths,
	}

	if !ps.HasContent() && len(raw.RawJSON) > 0 {
		ps.Note = detectUnloadedPayloadNote(raw.RawJSON)
	}

	ps.Timing = &SliceTiming{
		ExtractUs: extractUs,
		RedactUs:  redactUs,
		TokensEst: estimateSliceTokens(ps),
	}
	return ps
}

// SliceWindow slices an ordered window of spans with header context, aggregate byte budget, and prompt dedup.
func SliceWindow(headers []model.SpanHeader, payloads map[string]RawPayload, fetchErrs map[string]error, opts SliceOptions) PayloadWindow {
	start := time.Now()

	sorted := append([]model.SpanHeader(nil), headers...)
	sort.SliceStable(sorted, func(i, j int) bool {
		if !sorted[i].StartTime.Equal(sorted[j].StartTime) {
			return sorted[i].StartTime.Before(sorted[j].StartTime)
		}
		if !sorted[i].EndTime.Equal(sorted[j].EndTime) {
			return sorted[i].EndTime.Before(sorted[j].EndTime)
		}
		return sorted[i].SpanID < sorted[j].SpanID
	})

	maxBytes := opts.MaxBytes
	if maxBytes <= 0 {
		maxBytes = SliceDefaultMaxBytes
	}
	maxLines := opts.MaxLines
	if maxLines <= 0 {
		maxLines = SliceDefaultMaxLines
	}
	offset := opts.OffsetBytes
	if offset < 0 {
		offset = 0
	}
	maxTotal := opts.MaxTotalBytes
	if maxTotal <= 0 {
		maxTotal = SliceDefaultMaxTotalBytes
	}
	if maxTotal > SliceHardMaxTotalBytes {
		maxTotal = SliceHardMaxTotalBytes
	}

	redacted := !opts.NoRedact
	var redactor *redact.Redactor
	if redacted {
		redactor = opts.Redactor
		if redactor == nil {
			redactor = redact.Default()
		}
	}

	seenSysPrompts := make(map[string]string)
	remaining := maxTotal
	totalRedacted := 0
	var totalExtractUs, totalRedactUs int64
	windowTruncated := false

	slices := make([]PayloadSlice, 0, len(sorted))
	for _, h := range sorted {
		ps := PayloadSlice{
			SpanID:         h.SpanID,
			SpanName:       h.Name,
			SpanKind:       string(h.Kind),
			Status:         string(h.Status),
			ErrorSignature: h.ErrorSignature,
			DurationMs:     float64(h.Duration().Microseconds()) / 1000.0,
			Tokens:         h.Tokens.Total(),
			Redacted:       redacted,
		}

		if err := fetchErrs[h.SpanID]; err != nil {
			ps.FetchError = err.Error()
			slices = append(slices, ps)
			continue
		}

		raw, ok := payloads[h.SpanID]
		if !ok {
			if !h.Payload.Loaded && h.Payload.Backend != "" {
				ps.Note = fmt.Sprintf("header-only span; payload not loaded (backend=%s)", h.Payload.Backend)
			} else {
				ps.Note = "no payload available"
			}
			if h.ErrorSignature != "" {
				errTxt := h.ErrorSignature
				if redacted {
					var n int
					errTxt, n = redactor.Redact(errTxt)
					ps.RedactedCount += n
					totalRedacted += n
				}
				ps.ErrorSlice = errTxt
			}
			slices = append(slices, ps)
			continue
		}

		if remaining <= 0 {
			windowTruncated = true
			ps.Note = "omitted: window byte budget exhausted"
			slices = append(slices, ps)
			continue
		}

		extractStart := time.Now()
		var sig ExtractedSignal
		if needsExtraction(raw) {
			sig = ExtractSignal(raw)
		} else {
			sig = ExtractedSignal{Input: raw.Input, Output: raw.Output}
		}
		if sig.SystemPromptHash != "" {
			if firstID, seen := seenSysPrompts[sig.SystemPromptHash]; seen {
				sig.Input = replaceSystemPromptInInput(sig.Input, firstID, sig.SystemPromptBytes)
			} else {
				seenSysPrompts[sig.SystemPromptHash] = h.SpanID
			}
		}
		extractUs := time.Since(extractStart).Microseconds()
		totalExtractUs += extractUs

		ps.InputTotalBytes = len(raw.Input)
		if ps.InputTotalBytes == 0 {
			ps.InputTotalBytes = len(sig.Input)
		}
		ps.OutputTotalBytes = len(raw.Output)
		if ps.OutputTotalBytes == 0 {
			ps.OutputTotalBytes = len(sig.Output)
		}
		ps.ExtractedPaths = sig.Paths

		// Bound each slot against both per-span maxBytes and remaining aggregate window budget.
		boundSlot := func(text string, off int) (string, bool) {
			if text == "" || remaining <= 0 {
				if text != "" && remaining <= 0 {
					windowTruncated = true
				}
				return "", text != "" && remaining <= 0
			}
			capBytes := maxBytes
			if remaining < capBytes {
				capBytes = remaining
			}
			out, trunc := sliceBoundText(text, off, maxLines, capBytes)
			if trunc && capBytes == remaining && len(text) > capBytes {
				windowTruncated = true
			}
			remaining -= len(out)
			if remaining < 0 {
				remaining = 0
			}
			return out, trunc
		}

		ps.ErrorSlice, _ = boundSlot(sig.Error, 0)
		ps.InputSlice, ps.InputTruncated = boundSlot(sig.Input, offset)
		ps.OutputSlice, ps.OutputTruncated = boundSlot(sig.Output, offset)
		ps.ThinkingSlice, _ = boundSlot(sig.Thinking, 0)
		ps.MetadataSlice, _ = boundSlot(sig.Extra, 0)

		redactStart := time.Now()
		if redacted {
			var n int
			ps.ThinkingSlice, n = redactor.Redact(ps.ThinkingSlice)
			ps.RedactedCount += n
			ps.InputSlice, n = redactor.Redact(ps.InputSlice)
			ps.RedactedCount += n
			ps.OutputSlice, n = redactor.Redact(ps.OutputSlice)
			ps.RedactedCount += n
			ps.ErrorSlice, n = redactor.Redact(ps.ErrorSlice)
			ps.RedactedCount += n
			ps.MetadataSlice, n = redactor.Redact(ps.MetadataSlice)
			ps.RedactedCount += n
			totalRedacted += ps.RedactedCount
		}
		redactUs := time.Since(redactStart).Microseconds()
		totalRedactUs += redactUs

		if !ps.HasContent() && len(raw.RawJSON) > 0 {
			ps.Note = detectUnloadedPayloadNote(raw.RawJSON)
		}

		ps.Timing = &SliceTiming{
			ExtractUs: extractUs,
			RedactUs:  redactUs,
			TokensEst: estimateSliceTokens(ps),
		}
		slices = append(slices, ps)
	}

	w := PayloadWindow{
		Spans:         slices,
		TotalMatched:  len(sorted),
		Truncated:     windowTruncated,
		Redacted:      redacted,
		RedactedCount: totalRedacted,
		Timing: SliceTiming{
			ExtractUs:    totalExtractUs,
			RedactUs:     totalRedactUs,
			TotalMs:      time.Since(start).Milliseconds(),
			SpansFetched: len(payloads),
		},
	}
	w.Timing.TokensEst = estimateWindowTokens(w)
	return w
}

// FormatSliceCompact renders a single PayloadSlice in a compact, readable format without JSON noise.
func FormatSliceCompact(s PayloadSlice) string {
	var b strings.Builder
	formatSliceCompactIndent(&b, s, 0)
	return strings.TrimRight(b.String(), "\n")
}

// FormatWindowCompact renders a PayloadWindow with cursor/timing header and indented span slices.
func FormatWindowCompact(w PayloadWindow) string {
	var b strings.Builder
	b.WriteString("window")
	if w.AnchorSpanID != "" {
		fmt.Fprintf(&b, " anchor=%s", w.AnchorSpanID)
	}
	if w.ToSpanID != "" {
		fmt.Fprintf(&b, " to=%s", w.ToSpanID)
	}
	total := w.TotalMatched
	if total == 0 {
		total = len(w.Spans)
	}
	fmt.Fprintf(&b, " spans=%d/%d", len(w.Spans), total)
	if w.Truncated {
		b.WriteString(" truncated")
	}
	if w.PrevSpanID != "" {
		fmt.Fprintf(&b, " prev=%s", w.PrevSpanID)
	}
	if w.NextSpanID != "" {
		fmt.Fprintf(&b, " next=%s", w.NextSpanID)
	}

	var tparts []string
	if w.Timing.TotalMs > 0 {
		tparts = append(tparts, fmt.Sprintf("total=%dms", w.Timing.TotalMs))
	}
	if w.Timing.FetchMs > 0 {
		tparts = append(tparts, fmt.Sprintf("fetch=%dms", w.Timing.FetchMs))
	}
	if w.Timing.CacheHits > 0 || w.Timing.CacheMisses > 0 {
		tparts = append(tparts, fmt.Sprintf("cache=%d/%d", w.Timing.CacheHits, w.Timing.CacheHits+w.Timing.CacheMisses))
	}
	tokEst := w.Timing.TokensEst
	if tokEst == 0 {
		tokEst = estimateWindowTokens(w)
	}
	if tokEst > 0 {
		tparts = append(tparts, fmt.Sprintf("~%dtok", tokEst))
	}
	if w.RedactedCount > 0 {
		tparts = append(tparts, fmt.Sprintf("redacted=%d", w.RedactedCount))
	}
	if len(tparts) > 0 {
		b.WriteString(" | ")
		b.WriteString(strings.Join(tparts, " "))
	}
	b.WriteByte('\n')

	for _, sp := range w.Spans {
		formatSliceCompactIndent(&b, sp, 0)
	}
	return strings.TrimRight(b.String(), "\n")
}

func formatSliceCompactIndent(b *strings.Builder, s PayloadSlice, depth int) {
	indent := strings.Repeat("  ", depth)
	b.WriteString(indent)
	fmt.Fprintf(b, "[%s]", s.SpanID)
	if s.SpanName != "" {
		b.WriteByte(' ')
		b.WriteString(s.SpanName)
	}

	var meta []string
	if s.SpanKind != "" {
		meta = append(meta, s.SpanKind)
	}
	if s.Status != "" {
		meta = append(meta, s.Status)
	}
	if s.DurationMs > 0 {
		meta = append(meta, fmt.Sprintf("%.1fms", s.DurationMs))
	}
	if s.Tokens > 0 {
		meta = append(meta, fmt.Sprintf("%dtok", s.Tokens))
	}
	if len(meta) > 0 {
		b.WriteString(" (")
		b.WriteString(strings.Join(meta, ", "))
		b.WriteByte(')')
	}
	if s.Timing != nil && depth == 0 {
		tok := s.Timing.TokensEst
		if tok == 0 {
			tok = estimateSliceTokens(s)
		}
		fmt.Fprintf(b, " | ext=%dus red=%dus ~%dtok", s.Timing.ExtractUs, s.Timing.RedactUs, tok)
	}
	b.WriteByte('\n')

	bodyIndent := indent + "  "
	if s.FetchError != "" {
		writeCompactField(b, bodyIndent, "fetch_error", s.FetchError)
	}
	if s.ThinkingSlice != "" {
		writeCompactField(b, bodyIndent, "thinking", s.ThinkingSlice)
	}
	if s.InputSlice != "" {
		label := "in"
		if s.InputTruncated {
			label = fmt.Sprintf("in[%d/%dB]", len(s.InputSlice), s.InputTotalBytes)
		}
		writeCompactField(b, bodyIndent, label, s.InputSlice)
	}
	if s.OutputSlice != "" {
		label := "out"
		if s.OutputTruncated {
			label = fmt.Sprintf("out[%d/%dB]", len(s.OutputSlice), s.OutputTotalBytes)
		}
		writeCompactField(b, bodyIndent, label, s.OutputSlice)
	}
	if s.ErrorSlice != "" {
		writeCompactField(b, bodyIndent, "err", s.ErrorSlice)
	}
	if s.MetadataSlice != "" {
		writeCompactField(b, bodyIndent, "extra", s.MetadataSlice)
	}
	if s.Note != "" {
		writeCompactField(b, bodyIndent, "note", s.Note)
	}
	if s.Redacted && s.RedactedCount > 0 {
		fmt.Fprintf(b, "%sredacted: %d items masked\n", bodyIndent, s.RedactedCount)
	}
	for _, child := range s.Descendants {
		formatSliceCompactIndent(b, child, depth+1)
	}
}

func writeCompactField(b *strings.Builder, indent, label, val string) {
	lines := strings.Split(val, "\n")
	if len(lines) == 1 {
		fmt.Fprintf(b, "%s%s: %s\n", indent, label, lines[0])
		return
	}
	fmt.Fprintf(b, "%s%s: %s\n", indent, label, lines[0])
	cont := indent + "  "
	for _, line := range lines[1:] {
		b.WriteString(cont)
		b.WriteString(line)
		b.WriteByte('\n')
	}
}

func needsExtraction(raw RawPayload) bool {
	return raw.StatusMessage != "" || len(raw.RawJSON) > 0 || len(raw.Metadata) > 0 || looksLikeJSON(raw.Input) || looksLikeJSON(raw.Output)
}

func detectUnloadedPayloadNote(rawJSON json.RawMessage) string {
	var probe struct {
		Payload *struct {
			Loaded  bool   `json:"loaded"`
			Backend string `json:"backend"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(rawJSON, &probe); err == nil && probe.Payload != nil {
		if !probe.Payload.Loaded && probe.Payload.Backend != "" {
			return fmt.Sprintf("header-only span; payload not loaded (backend=%s, use remote connector to fetch)", probe.Payload.Backend)
		}
	}
	return ""
}

func estimateSliceTokens(s PayloadSlice) int {
	chars := len(s.SpanID) + len(s.SpanName) + len(s.ThinkingSlice) + len(s.InputSlice) + len(s.OutputSlice) + len(s.ErrorSlice) + len(s.MetadataSlice) + len(s.Note) + len(s.FetchError)
	for _, d := range s.Descendants {
		chars += estimateSliceTokens(d) * 4
	}
	if chars == 0 {
		return 0
	}
	return (chars + 3) / 4
}

func estimateWindowTokens(w PayloadWindow) int {
	total := 16
	for _, s := range w.Spans {
		total += estimateSliceTokens(s)
	}
	return total
}

func sliceBoundText(s string, offset, maxLines, maxBytes int) (string, bool) {
	if s == "" {
		return "", false
	}
	if offset >= len(s) {
		return "", false
	}

	sub := s[offset:]
	truncated := false

	if maxLines > 0 {
		lines := strings.Split(sub, "\n")
		if len(lines) > maxLines {
			sub = strings.Join(lines[:maxLines], "\n")
			truncated = true
		}
	}

	if maxBytes > 0 && len(sub) > maxBytes {
		cut := maxBytes
		for cut > 0 && !utf8.RuneStart(sub[cut]) {
			cut--
		}
		sub = sub[:cut]
		truncated = true
	}

	return sub, truncated
}

type fileIndexKey struct {
	path    string
	modUnix int64
	size    int64
}

type lineSpan struct {
	offset int64
	length int
}

type indexedJSONL struct {
	key     fileIndexKey
	offsets map[string]lineSpan
}

// PayloadFileIndex caches sparse span-ID byte offsets for fast O(1) ReadAt on JSONL files.
type PayloadFileIndex struct {
	mu    sync.RWMutex
	files map[string]*indexedJSONL
	order []string
}

// NewPayloadFileIndex creates an empty thread-safe JSONL byte-offset index.
func NewPayloadFileIndex() *PayloadFileIndex {
	return &PayloadFileIndex{
		files: make(map[string]*indexedJSONL),
	}
}

var (
	defaultFileIdxOnce sync.Once
	defaultFileIdx     *PayloadFileIndex
)

// DefaultFileIndex returns the shared process-wide PayloadFileIndex.
func DefaultFileIndex() *PayloadFileIndex {
	defaultFileIdxOnce.Do(func() {
		defaultFileIdx = NewPayloadFileIndex()
	})
	return defaultFileIdx
}

// LoadPayloadFromFile extracts payload fields for spanID from a local trace file.
func LoadPayloadFromFile(path, spanID string) (RawPayload, error) {
	if strings.TrimSpace(path) == "" {
		return RawPayload{}, errors.New("trace file path is required")
	}
	if strings.TrimSpace(spanID) == "" {
		return RawPayload{}, errors.New("span_id is required")
	}
	found, err := DefaultFileIndex().LoadPayloads(path, []string{spanID})
	if err != nil {
		return RawPayload{}, err
	}
	p, ok := found[spanID]
	if !ok {
		return RawPayload{}, fmt.Errorf("span %q not found in %q", spanID, path)
	}
	return p, nil
}

// LoadPayloadsFromFile extracts payloads for all requested spanIDs from a local trace file.
func LoadPayloadsFromFile(path string, spanIDs []string) (map[string]RawPayload, error) {
	return DefaultFileIndex().LoadPayloads(path, spanIDs)
}

// LoadPayloads reads payloads for spanIDs using the JSONL byte-offset index or single-pass JSON scan.
func (idx *PayloadFileIndex) LoadPayloads(path string, spanIDs []string) (map[string]RawPayload, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("trace file path is required")
	}
	targets := make(map[string]struct{}, len(spanIDs))
	for _, id := range spanIDs {
		if id = strings.TrimSpace(id); id != "" {
			targets[id] = struct{}{}
		}
	}
	if len(targets) == 0 {
		return map[string]RawPayload{}, nil
	}

	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat trace file %q: %w", path, err)
	}
	key := fileIndexKey{
		path:    path,
		modUnix: info.ModTime().UnixNano(),
		size:    info.Size(),
	}

	if cached := idx.lookup(key); cached != nil {
		return readIndexedPayloads(path, cached, targets)
	}

	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open trace file %q: %w", path, err)
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, 64*1024)
	first, err := slicePeekNonSpace(br)
	if errors.Is(err, io.EOF) {
		return map[string]RawPayload{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read trace file %q: %w", path, err)
	}

	if first == '{' && isLikelyJSONL(br) {
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return nil, fmt.Errorf("seek trace file %q: %w", path, err)
		}
		built, err := buildJSONLIndex(f, key)
		if err != nil {
			return nil, fmt.Errorf("index jsonl %q: %w", path, err)
		}
		if len(built.offsets) > 0 {
			idx.store(built)
			return readIndexedPayloadsFromFile(f, built, targets)
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return nil, fmt.Errorf("seek trace file %q: %w", path, err)
		}
		br.Reset(f)
	}

	return loadPayloadsSinglePass(br, path, first, targets)
}

func (idx *PayloadFileIndex) lookup(key fileIndexKey) *indexedJSONL {
	if idx == nil {
		return nil
	}
	idx.mu.RLock()
	entry := idx.files[key.path]
	idx.mu.RUnlock()
	if entry != nil && entry.key == key {
		return entry
	}
	return nil
}

func (idx *PayloadFileIndex) store(entry *indexedJSONL) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if _, exists := idx.files[entry.key.path]; !exists {
		if len(idx.order) >= fileIndexMaxCachedFiles {
			evict := idx.order[0]
			idx.order = idx.order[1:]
			delete(idx.files, evict)
		}
		idx.order = append(idx.order, entry.key.path)
	}
	idx.files[entry.key.path] = entry
}

// isLikelyJSONL peeks ahead to distinguish JSONL lines from wrapped single JSON objects.
func isLikelyJSONL(br *bufio.Reader) bool {
	peek, _ := br.Peek(4096)
	nl := bytes.IndexByte(peek, '\n')
	if nl < 0 {
		// Single line: treat as JSONL only if it does not contain a wrapper key.
		return !containsWrapperKey(peek)
	}
	firstLine := bytes.TrimSpace(peek[:nl])
	if len(firstLine) > 1 && firstLine[0] == '{' && firstLine[len(firstLine)-1] == '}' {
		return !containsWrapperKey(firstLine)
	}
	return false
}

func containsWrapperKey(b []byte) bool {
	depth := 0
	inStr := false
	esc := false
	for i := 0; i < len(b); i++ {
		c := b[i]
		if inStr {
			if esc {
				esc = false
				continue
			}
			if c == '\\' {
				esc = true
				continue
			}
			if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '{', '[':
			depth++
		case '}', ']':
			depth--
		case '"':
			if depth == 1 {
				end := i + 1
				for end < len(b) && b[end] != '"' {
					if b[end] == '\\' {
						end++
					}
					end++
				}
				if end < len(b) {
					key := string(b[i+1 : end])
					j := end + 1
					for j < len(b) && (b[j] == ' ' || b[j] == '\t') {
						j++
					}
					if j < len(b) && b[j] == ':' {
						switch key {
						case "resourceSpans", "batches", "spans", "data":
							return true
						}
					}
					i = end
					continue
				}
			}
			inStr = true
		}
	}
	return false
}

func buildJSONLIndex(f *os.File, key fileIndexKey) (*indexedJSONL, error) {
	br := bufio.NewReaderSize(f, 256*1024)
	offsets := make(map[string]lineSpan, 256)
	var offset int64

	for {
		line, err := br.ReadBytes('\n')
		lineLen := len(line)
		if lineLen > 0 {
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 && trimmed[0] == '{' {
				if id := scanLineSpanID(trimmed); id != "" {
					offsets[id] = lineSpan{offset: offset, length: lineLen}
				}
			}
			offset += int64(lineLen)
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	return &indexedJSONL{key: key, offsets: offsets}, nil
}

var (
	keySpanIDBytes = []byte(`"span_id"`)
	keySpanIdCamel = []byte(`"spanId"`)
	keyIDBytes     = []byte(`"id"`)
)

func scanLineSpanID(line []byte) string {
	if id, ok := scanJSONStringField(line, keySpanIDBytes); ok {
		return id
	}
	if id, ok := scanJSONStringField(line, keySpanIdCamel); ok {
		return id
	}
	if id, ok := scanJSONStringField(line, keyIDBytes); ok {
		return id
	}
	return ""
}

func scanJSONStringField(line, key []byte) (string, bool) {
	pos := 0
	for {
		idx := bytes.Index(line[pos:], key)
		if idx < 0 {
			return "", false
		}
		i := pos + idx + len(key)
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		if i >= len(line) || line[i] != ':' {
			pos += idx + len(key)
			continue
		}
		i++
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		if i >= len(line) || line[i] != '"' {
			pos += idx + len(key)
			continue
		}
		start := i + 1
		end := start
		for end < len(line) {
			if line[end] == '\\' {
				end += 2
				continue
			}
			if line[end] == '"' {
				return string(line[start:end]), true
			}
			end++
		}
		return "", false
	}
}

func readIndexedPayloads(path string, idx *indexedJSONL, targets map[string]struct{}) (map[string]RawPayload, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open trace file %q: %w", path, err)
	}
	defer f.Close()
	return readIndexedPayloadsFromFile(f, idx, targets)
}

func readIndexedPayloadsFromFile(f *os.File, idx *indexedJSONL, targets map[string]struct{}) (map[string]RawPayload, error) {
	out := make(map[string]RawPayload, len(targets))
	for id := range targets {
		loc, ok := idx.offsets[id]
		if !ok {
			continue
		}
		buf := make([]byte, loc.length)
		n, err := f.ReadAt(buf, loc.offset)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("read span %q at offset %d: %w", id, loc.offset, err)
		}
		buf = bytes.TrimSpace(buf[:n])
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(buf, &obj); err != nil {
			return nil, fmt.Errorf("decode span %q: %w", id, err)
		}
		if p, matched := extractRawPayloadFromObject(obj, buf, targets); matched {
			out[p.SpanID] = p
		}
	}
	return out, nil
}

func loadPayloadsSinglePass(br *bufio.Reader, path string, first byte, targets map[string]struct{}) (map[string]RawPayload, error) {
	out := make(map[string]RawPayload, len(targets))
	dec := json.NewDecoder(br)

	if first == '[' {
		var items []json.RawMessage
		if err := dec.Decode(&items); err != nil {
			return nil, fmt.Errorf("decode trace array %q: %w", path, err)
		}
		if err := collectFromRawSlice(items, targets, out); err != nil {
			return nil, err
		}
		return out, nil
	}

	if first != '{' {
		return nil, fmt.Errorf("unexpected leading character %q in %q", first, path)
	}

	for len(out) < len(targets) {
		var rawDoc json.RawMessage
		err := dec.Decode(&rawDoc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("decode trace object in %q: %w", path, err)
		}

		var obj map[string]json.RawMessage
		if err := json.Unmarshal(rawDoc, &obj); err != nil {
			return nil, fmt.Errorf("decode trace object in %q: %w", path, err)
		}

		if spansRaw, ok := obj["spans"]; ok && obj["span_id"] == nil && obj["spanId"] == nil {
			var items []json.RawMessage
			if err := json.Unmarshal(spansRaw, &items); err != nil {
				return nil, fmt.Errorf("decode wrapped spans in %q: %w", path, err)
			}
			if err := collectFromRawSlice(items, targets, out); err != nil {
				return nil, err
			}
			continue
		}

		if dataRaw, ok := obj["data"]; ok && obj["span_id"] == nil && obj["spanId"] == nil {
			var items []json.RawMessage
			if err := json.Unmarshal(dataRaw, &items); err == nil {
				if err := collectFromRawSlice(items, targets, out); err != nil {
					return nil, err
				}
				continue
			}
		}

		if rsRaw, ok := obj["resourceSpans"]; ok {
			collectFromOTLPBatches(rsRaw, targets, out)
			continue
		}
		if bRaw, ok := obj["batches"]; ok {
			collectFromOTLPBatches(bRaw, targets, out)
			continue
		}

		if p, ok := extractRawPayloadFromObject(obj, rawDoc, targets); ok {
			out[p.SpanID] = p
		}
	}
	return out, nil
}

func collectFromOTLPBatches(raw json.RawMessage, targets map[string]struct{}, out map[string]RawPayload) {
	var batches []struct {
		ScopeSpans []struct {
			Spans []json.RawMessage `json:"spans"`
		} `json:"scopeSpans"`
		InstrumentationLibrarySpans []struct {
			Spans []json.RawMessage `json:"spans"`
		} `json:"instrumentationLibrarySpans"`
	}
	if err := json.Unmarshal(raw, &batches); err != nil {
		return
	}
	for _, b := range batches {
		for _, ss := range b.ScopeSpans {
			_ = collectFromRawSlice(ss.Spans, targets, out)
			if len(out) >= len(targets) {
				return
			}
		}
		for _, ils := range b.InstrumentationLibrarySpans {
			_ = collectFromRawSlice(ils.Spans, targets, out)
			if len(out) >= len(targets) {
				return
			}
		}
	}
}

func collectFromRawSlice(items []json.RawMessage, targets map[string]struct{}, out map[string]RawPayload) error {
	for _, raw := range items {
		if len(out) >= len(targets) {
			return nil
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil {
			return fmt.Errorf("decode span entry: %w", err)
		}
		if p, ok := extractRawPayloadFromObject(obj, raw, targets); ok {
			out[p.SpanID] = p
		}
	}
	return nil
}

func slicePeekNonSpace(br *bufio.Reader) (byte, error) {
	for {
		b, err := br.ReadByte()
		if err != nil {
			return 0, err
		}
		switch b {
		case ' ', '\t', '\r', '\n':
			continue
		default:
			if err := br.UnreadByte(); err != nil {
				return 0, err
			}
			return b, nil
		}
	}
}

var (
	attrInputKeys = []string{
		"input.value", "gen_ai.prompt", "gen_ai.input.messages",
		"llm.prompts", "llm.input_messages", "mlflow.spanInputs",
		"gcp.vertex.agent.llm_request", "gcp.vertex.agent.tool_call_args",
		"traceloop.entity.input",
	}
	attrOutputKeys = []string{
		"output.value", "gen_ai.completion", "gen_ai.output.messages",
		"llm.completions", "llm.output_messages", "mlflow.spanOutputs",
		"gcp.vertex.agent.llm_response", "gcp.vertex.agent.tool_response",
		"traceloop.entity.output",
	}
	attrErrorKeys = []string{
		"exception.message", "error.message", "otel.status_description",
	}
)

func extractRawPayloadFromObject(obj map[string]json.RawMessage, rawBytes []byte, targets map[string]struct{}) (RawPayload, bool) {
	id := firstStringField(obj, "span_id", "spanId", "id")
	if id == "" {
		return RawPayload{}, false
	}
	if _, want := targets[id]; !want {
		return RawPayload{}, false
	}

	input := firstRawField(obj, "input", "inputs", "prompt", "request", "messages")
	output := firstRawField(obj, "output", "outputs", "completion", "response")
	statusMsg := firstRawField(obj, "status_message", "statusMessage", "error", "error_signature")

	// Check OTLP status object: {"status": {"message": "..."}}.
	if statusMsg == "" {
		if stRaw, ok := obj["status"]; ok {
			var st struct {
				Message string `json:"message"`
			}
			if err := json.Unmarshal(stRaw, &st); err == nil && st.Message != "" {
				statusMsg = st.Message
			}
		}
	}

	if attrsRaw, ok := obj["attributes"]; ok {
		var parsed any
		if err := json.Unmarshal(attrsRaw, &parsed); err == nil {
			attrs := flattenAnyAttributes(parsed)
			if input == "" {
				input = firstAttr(attrs, attrInputKeys...)
			}
			if output == "" {
				output = firstAttr(attrs, attrOutputKeys...)
			}
			if statusMsg == "" {
				statusMsg = firstAttr(attrs, attrErrorKeys...)
			}
		}
	}

	if eventsRaw, ok := obj["events"]; ok && (input == "" || output == "" || statusMsg == "") {
		var events []map[string]any
		if err := json.Unmarshal(eventsRaw, &events); err == nil {
			for _, ev := range events {
				evName, _ := ev["name"].(string)
				attrs := flattenAnyAttributes(ev["attributes"])
				switch evName {
				case "gen_ai.content.prompt", "gen_ai.user.message":
					if input == "" {
						input = firstAttr(attrs, "gen_ai.prompt", "content", "message")
					}
				case "gen_ai.content.completion", "gen_ai.assistant.message":
					if output == "" {
						output = firstAttr(attrs, "gen_ai.completion", "content", "message")
					}
				case "exception":
					if statusMsg == "" {
						statusMsg = firstAttr(attrs, "exception.message", "exception.type")
					}
				}
			}
		}
	}

	var meta map[string]string
	if metaRaw, ok := obj["metadata"]; ok {
		var parsed map[string]any
		if err := json.Unmarshal(metaRaw, &parsed); err == nil && len(parsed) > 0 {
			meta = make(map[string]string, len(parsed))
			for k, v := range parsed {
				if s := compactScalar(v); s != "" {
					meta[k] = s
				}
			}
		}
	}

	rawCopy := append([]byte(nil), rawBytes...)
	return RawPayload{
		SpanID:        id,
		Input:         input,
		Output:        output,
		Metadata:      meta,
		StatusMessage: statusMsg,
		RawJSON:       rawCopy,
	}, true
}

func firstStringField(obj map[string]json.RawMessage, keys ...string) string {
	for _, k := range keys {
		raw, ok := obj[k]
		if !ok {
			continue
		}
		var s string
		if err := json.Unmarshal(raw, &s); err == nil && s != "" {
			return s
		}
	}
	return ""
}

func firstRawField(obj map[string]json.RawMessage, keys ...string) string {
	for _, k := range keys {
		raw, ok := obj[k]
		if !ok {
			continue
		}
		if s := sliceRawToString(raw); s != "" {
			return s
		}
	}
	return ""
}

func sliceRawToString(raw json.RawMessage) string {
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
