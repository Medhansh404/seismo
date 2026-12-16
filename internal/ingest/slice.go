package ingest

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode/utf8"

	"github.com/Medhansh404/seismo/internal/redact"
)

const (
	sliceDefaultMaxBytes = 4096
	sliceDefaultMaxLines = 80
)

// SlicePayload bounds and redacts raw Zoom 3 input/output payloads according to opts.
func SlicePayload(raw RawPayload, opts SliceOptions) PayloadSlice {
	maxBytes := opts.MaxBytes
	if maxBytes <= 0 {
		maxBytes = sliceDefaultMaxBytes
	}
	maxLines := opts.MaxLines
	if maxLines <= 0 {
		maxLines = sliceDefaultMaxLines
	}
	offset := opts.OffsetBytes
	if offset < 0 {
		offset = 0
	}

	inSlice, inTrunc := sliceBoundText(raw.Input, offset, maxLines, maxBytes)
	outSlice, outTrunc := sliceBoundText(raw.Output, offset, maxLines, maxBytes)

	redactedCount := 0
	redacted := !opts.NoRedact
	if redacted {
		redactor := opts.Redactor
		if redactor == nil {
			redactor = redact.Default()
		}
		var n int
		inSlice, n = redactor.Redact(inSlice)
		redactedCount += n
		outSlice, n = redactor.Redact(outSlice)
		redactedCount += n
	}

	return PayloadSlice{
		SpanID:           raw.SpanID,
		InputSlice:       inSlice,
		OutputSlice:      outSlice,
		InputTruncated:   inTrunc,
		OutputTruncated:  outTrunc,
		InputTotalBytes:  len(raw.Input),
		OutputTotalBytes: len(raw.Output),
		RedactedCount:    redactedCount,
		Redacted:         redacted,
	}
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

// LoadPayloadFromFile extracts input/output payload fields for spanID from a local trace file.
func LoadPayloadFromFile(path, spanID string) (RawPayload, error) {
	if strings.TrimSpace(path) == "" {
		return RawPayload{}, errors.New("trace file path is required")
	}
	if strings.TrimSpace(spanID) == "" {
		return RawPayload{}, errors.New("span_id is required")
	}

	f, err := os.Open(path)
	if err != nil {
		return RawPayload{}, fmt.Errorf("open trace file %q: %w", path, err)
	}
	defer f.Close()

	br := bufio.NewReader(f)
	first, err := slicePeekNonSpace(br)
	if errors.Is(err, io.EOF) {
		return RawPayload{}, fmt.Errorf("span %q not found in %q", spanID, path)
	}
	if err != nil {
		return RawPayload{}, fmt.Errorf("read trace file %q: %w", path, err)
	}

	dec := json.NewDecoder(br)
	if first == '[' {
		var items []json.RawMessage
		if err := dec.Decode(&items); err != nil {
			return RawPayload{}, fmt.Errorf("decode trace array %q: %w", path, err)
		}
		if payload, ok, err := sliceFindInRawSlice(items, spanID); err != nil {
			return RawPayload{}, err
		} else if ok {
			return payload, nil
		}
		return RawPayload{}, fmt.Errorf("span %q not found in %q", spanID, path)
	}

	if first != '{' {
		return RawPayload{}, fmt.Errorf("unexpected leading character %q in %q", first, path)
	}

	for {
		var obj map[string]json.RawMessage
		err := dec.Decode(&obj)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return RawPayload{}, fmt.Errorf("decode trace object in %q: %w", path, err)
		}

		if spansRaw, hasSpans := obj["spans"]; hasSpans && obj["span_id"] == nil {
			var items []json.RawMessage
			if err := json.Unmarshal(spansRaw, &items); err != nil {
				return RawPayload{}, fmt.Errorf("decode wrapped spans in %q: %w", path, err)
			}
			if payload, ok, err := sliceFindInRawSlice(items, spanID); err != nil {
				return RawPayload{}, err
			} else if ok {
				return payload, nil
			}
			continue
		}

		if payload, ok := sliceExtractFromObject(obj, spanID); ok {
			return payload, nil
		}
	}

	return RawPayload{}, fmt.Errorf("span %q not found in %q", spanID, path)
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

func sliceFindInRawSlice(items []json.RawMessage, spanID string) (RawPayload, bool, error) {
	for _, raw := range items {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil {
			return RawPayload{}, false, fmt.Errorf("decode span entry: %w", err)
		}
		if payload, ok := sliceExtractFromObject(obj, spanID); ok {
			return payload, true, nil
		}
	}
	return RawPayload{}, false, nil
}

func sliceExtractFromObject(obj map[string]json.RawMessage, spanID string) (RawPayload, bool) {
	rawID, ok := obj["span_id"]
	if !ok {
		return RawPayload{}, false
	}
	var id string
	if err := json.Unmarshal(rawID, &id); err != nil || id != spanID {
		return RawPayload{}, false
	}

	input := sliceRawToString(obj["input"])
	output := sliceRawToString(obj["output"])

	if input == "" || output == "" {
		if attrsRaw, ok := obj["attributes"]; ok {
			var attrs map[string]string
			if err := json.Unmarshal(attrsRaw, &attrs); err == nil {
				if input == "" {
					input = firstAttr(attrs, "input.value", "gen_ai.prompt", "llm.prompts")
				}
				if output == "" {
					output = firstAttr(attrs, "output.value", "gen_ai.completion", "llm.completions")
				}
			}
		}
	}

	return RawPayload{
		SpanID: id,
		Input:  input,
		Output: output,
	}, true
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
