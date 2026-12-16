package profiler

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

	"github.com/Medhansh404/seismo/internal/model"
)

const (
	initialScanBuffer = 64 * 1024
	maxScanTokenSize  = 4 * 1024 * 1024 // 4MB max JSONL line length
)

type wrappedTrace struct {
	TraceID string             `json:"trace_id"`
	Source  string             `json:"source"`
	Spans   []model.SpanHeader `json:"spans"`
}

// NewTrace validates all SpanHeaders, copies and sorts them chronologically
// (by StartTime, then EndTime, then SpanID), and builds O(1) lookup indices.
func NewTrace(traceID, source string, spans []model.SpanHeader) (*Trace, error) {
	copied := make([]model.SpanHeader, len(spans))
	for i, sp := range spans {
		if err := sp.Validate(); err != nil {
			return nil, fmt.Errorf("invalid span at index %d (span_id=%q): %w", i, sp.SpanID, err)
		}
		copied[i] = sp
	}

	sortSpansChronologically(copied)

	if traceID == "" && len(copied) > 0 {
		traceID = copied[0].TraceID
	}

	byID := make(map[string]int, len(copied))
	children := make(map[string][]int)
	for i, sp := range copied {
		byID[sp.SpanID] = i
		if sp.ParentSpanID != "" {
			children[sp.ParentSpanID] = append(children[sp.ParentSpanID], i)
		}
	}

	return &Trace{
		TraceID:  traceID,
		Source:   source,
		Spans:    copied,
		byID:     byID,
		children: children,
	}, nil
}

// LoadJSONL reads Header-First spans from r in any of three supported formats:
//  1. JSONL (one model.SpanHeader JSON object per non-empty line),
//  2. JSON array ([]model.SpanHeader),
//  3. Wrapped JSON object ({"trace_id": "...", "source": "...", "spans": [...]}).
func LoadJSONL(r io.Reader, source string) (*Trace, error) {
	if r == nil {
		return nil, errors.New("reader is nil")
	}

	br := bufio.NewReaderSize(r, initialScanBuffer)
	firstByte, err := peekFirstNonWhitespace(br)
	if errors.Is(err, io.EOF) {
		return NewTrace("", source, nil)
	}
	if err != nil {
		return nil, fmt.Errorf("read trace input: %w", err)
	}

	// Format (b): JSON array ([]model.SpanHeader).
	if firstByte == '[' {
		var spans []model.SpanHeader
		dec := json.NewDecoder(br)
		if err := dec.Decode(&spans); err != nil {
			return nil, fmt.Errorf("decode span JSON array: %w", err)
		}
		return NewTrace("", source, spans)
	}

	if firstByte != '{' {
		return nil, fmt.Errorf("unexpected leading character %q in trace input", firstByte)
	}

	scanner := bufio.NewScanner(br)
	scanner.Buffer(make([]byte, initialScanBuffer), maxScanTokenSize)

	var firstLine string
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		trimmed := strings.TrimSpace(scanner.Text())
		if trimmed != "" {
			firstLine = trimmed
			break
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan trace input: %w", err)
	}
	if firstLine == "" {
		return NewTrace("", source, nil)
	}

	// Check whether the first non-empty line is a complete JSON object.
	var firstObj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(firstLine), &firstObj); err == nil {
		// Format (c): single-line wrapped JSON object.
		if _, hasSpans := firstObj["spans"]; hasSpans {
			return decodeWrappedObject([]byte(firstLine), source)
		}

		// Format (a): JSONL (one SpanHeader per non-empty line).
		var firstSpan model.SpanHeader
		if err := json.Unmarshal([]byte(firstLine), &firstSpan); err != nil {
			return nil, fmt.Errorf("decode span at line %d: %w", lineNum, err)
		}
		spans := []model.SpanHeader{firstSpan}

		for scanner.Scan() {
			lineNum++
			trimmed := strings.TrimSpace(scanner.Text())
			if trimmed == "" {
				continue
			}
			var sp model.SpanHeader
			if err := json.Unmarshal([]byte(trimmed), &sp); err != nil {
				return nil, fmt.Errorf("decode span at line %d: %w", lineNum, err)
			}
			spans = append(spans, sp)
		}
		if err := scanner.Err(); err != nil {
			return nil, fmt.Errorf("scan trace input: %w", err)
		}
		return NewTrace("", source, spans)
	}

	// Pretty-printed multi-line JSON object (format (c) wrapped trace).
	var buf bytes.Buffer
	buf.WriteString(firstLine)
	for scanner.Scan() {
		buf.WriteByte('\n')
		buf.WriteString(scanner.Text())
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan trace input: %w", err)
	}

	return decodeWrappedObject(buf.Bytes(), source)
}

// LoadFile opens path and loads its spans using LoadJSONL.
func LoadFile(path string) (*Trace, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open trace file %q: %w", path, err)
	}
	defer f.Close()

	return LoadJSONL(f, path)
}

func decodeWrappedObject(data []byte, fallbackSource string) (*Trace, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("decode wrapped trace JSON: %w", err)
	}
	if _, hasSpans := raw["spans"]; !hasSpans {
		return nil, errors.New("decode wrapped trace JSON: missing \"spans\" field")
	}
	var wt wrappedTrace
	if err := json.Unmarshal(data, &wt); err != nil {
		return nil, fmt.Errorf("decode wrapped trace JSON: %w", err)
	}
	effSource := fallbackSource
	if wt.Source != "" {
		effSource = wt.Source
	}
	return NewTrace(wt.TraceID, effSource, wt.Spans)
}

func peekFirstNonWhitespace(br *bufio.Reader) (byte, error) {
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

func sortSpansChronologically(spans []model.SpanHeader) {
	sort.Slice(spans, func(i, j int) bool {
		if !spans[i].StartTime.Equal(spans[j].StartTime) {
			return spans[i].StartTime.Before(spans[j].StartTime)
		}
		if !spans[i].EndTime.Equal(spans[j].EndTime) {
			return spans[i].EndTime.Before(spans[j].EndTime)
		}
		return spans[i].SpanID < spans[j].SpanID
	})
}
