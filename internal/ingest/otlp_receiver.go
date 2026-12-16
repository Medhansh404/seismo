package ingest

import (
	"compress/gzip"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

const (
	otlpDefaultAddr         = "127.0.0.1:4318"
	otlpDefaultMaxBodyBytes = 10 << 20
	otlpProtobufHint        = "unsupported media type: set OTEL_EXPORTER_OTLP_PROTOCOL=http/json"
)

// OTLPConfig configures the local OTLP/HTTP trace receiver and its security guards.
type OTLPConfig struct {
	Addr         string
	AuthToken    string
	BehindProxy  bool
	AllowedHost  string
	MaxBodyBytes int64
	Store        *MemoryStore
}

// OTLPReceiver accepts OTLP/HTTP JSON traces into a MemoryStore with ADR-0002 guards.
type OTLPReceiver struct {
	addr         string
	authToken    string
	allowedHost  string
	maxBodyBytes int64
	store        *MemoryStore
	handler      http.Handler

	mu         sync.RWMutex
	listenAddr string
}

// NewOTLPReceiver validates security invariants and constructs an OTLPReceiver.
func NewOTLPReceiver(cfg OTLPConfig) (*OTLPReceiver, error) {
	if cfg.Addr == "" {
		cfg.Addr = otlpDefaultAddr
	}
	if !IsLoopbackAddr(cfg.Addr) && cfg.AuthToken == "" && !cfg.BehindProxy {
		return nil, fmt.Errorf("refusing to bind non-loopback address %q without auth token or behind-proxy", cfg.Addr)
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = otlpDefaultMaxBodyBytes
	}
	if cfg.Store == nil {
		cfg.Store = NewMemoryStore(0, 0)
	}

	r := &OTLPReceiver{
		addr:         cfg.Addr,
		authToken:    cfg.AuthToken,
		allowedHost:  strings.TrimSpace(cfg.AllowedHost),
		maxBodyBytes: cfg.MaxBodyBytes,
		store:        cfg.Store,
		listenAddr:   cfg.Addr,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/traces", r.otlpHandleTraces)
	mux.HandleFunc("/healthz", r.otlpHandleHealthz)
	r.handler = r.otlpMiddleware(mux)
	return r, nil
}

// Handler returns the security-wrapped HTTP handler for the receiver.
func (r *OTLPReceiver) Handler() http.Handler {
	return r.handler
}

// Addr returns the bound listener address once started, or the configured address.
func (r *OTLPReceiver) Addr() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.listenAddr
}

// Start listens on the configured address and shuts down gracefully when ctx ends.
func (r *OTLPReceiver) Start(ctx context.Context) error {
	ln, err := net.Listen("tcp", r.addr)
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.listenAddr = ln.Addr().String()
	r.mu.Unlock()

	srv := &http.Server{
		Handler:           r.handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		return <-errCh
	}
}

func (r *OTLPReceiver) otlpMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !otlpHostAllowed(req.Host, r.allowedHost) {
			otlpWriteJSONError(w, http.StatusForbidden, "forbidden host")
			return
		}
		if r.authToken != "" && !otlpAuthValid(req.Header.Get("Authorization"), r.authToken) {
			otlpWriteJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next.ServeHTTP(w, req)
	})
}

func (r *OTLPReceiver) otlpHandleHealthz(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		otlpWriteJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (r *OTLPReceiver) otlpHandleTraces(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		otlpWriteJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	mediaType := otlpParseMediaType(req.Header.Get("Content-Type"))
	if mediaType == "application/x-protobuf" || mediaType == "application/protobuf" {
		otlpWriteJSONError(w, http.StatusUnsupportedMediaType, otlpProtobufHint)
		return
	}
	if mediaType != "application/json" {
		otlpWriteJSONError(w, http.StatusUnsupportedMediaType, otlpProtobufHint)
		return
	}

	body, statusCode, err := otlpReadBody(req, r.maxBodyBytes)
	if err != nil {
		otlpWriteJSONError(w, statusCode, err.Error())
		return
	}

	var payload otlpExportRequest
	if err := json.Unmarshal(body, &payload); err != nil {
		otlpWriteJSONError(w, http.StatusBadRequest, "invalid OTLP JSON payload")
		return
	}

	r.otlpIngestRequest(&payload)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"partialSuccess":{}}`))
}

func (r *OTLPReceiver) otlpIngestRequest(req *otlpExportRequest) {
	headersByTrace := make(map[string][]model.SpanHeader)
	payloadsByTrace := make(map[string]map[string]RawPayload)

	for _, rs := range req.ResourceSpans {
		resAttrs := otlpExtractAttrs(rs.Resource.Attributes)
		for _, ss := range rs.ScopeSpans {
			for _, sp := range ss.Spans {
				if sp.TraceID == "" || sp.SpanID == "" {
					continue
				}
				merged := make(map[string]string, len(resAttrs)+len(sp.Attributes)+1)
				for k, v := range resAttrs {
					merged[k] = v
				}
				if ss.Scope.Name != "" {
					merged["otel.scope.name"] = ss.Scope.Name
				}
				for k, v := range otlpExtractAttrs(sp.Attributes) {
					merged[k] = v
				}

				headerAttrs, rawPayload, hasPayload := otlpSplitPayloadAttrs(sp.SpanID, merged)
				kind, modelName, provider, workflowNode, tokens, costUSD, ttftMs := NormalizeOTelAttributes(headerAttrs, sp.Name)
				status, errSig := otlpParseStatus(sp.Status, headerAttrs)

				header := model.SpanHeader{
					SpanID:         sp.SpanID,
					TraceID:        sp.TraceID,
					ParentSpanID:   sp.ParentSpanID,
					Name:           sp.Name,
					Kind:           kind,
					Model:          modelName,
					Provider:       provider,
					StartTime:      otlpParseUnixNano(sp.StartTimeUnixNano),
					EndTime:        otlpParseUnixNano(sp.EndTimeUnixNano),
					TTFTMs:         ttftMs,
					Tokens:         tokens,
					CostUSD:        costUSD,
					Status:         status,
					ErrorSignature: errSig,
					WorkflowNode:   workflowNode,
					Attributes:     headerAttrs,
					Payload: model.PayloadRef{
						Backend:     "memory",
						TraceID:     sp.TraceID,
						SpanID:      sp.SpanID,
						InputBytes:  int64(len(rawPayload.Input)),
						OutputBytes: int64(len(rawPayload.Output)),
						Loaded:      false,
					},
				}

				headersByTrace[sp.TraceID] = append(headersByTrace[sp.TraceID], header)
				if hasPayload {
					if payloadsByTrace[sp.TraceID] == nil {
						payloadsByTrace[sp.TraceID] = make(map[string]RawPayload)
					}
					payloadsByTrace[sp.TraceID][sp.SpanID] = rawPayload
				}
			}
		}
	}

	for traceID, headers := range headersByTrace {
		r.store.AddSpans(traceID, headers, payloadsByTrace[traceID])
	}
}

func otlpHostAllowed(host, allowedHost string) bool {
	host = strings.TrimSpace(host)
	if host == "" {
		return false
	}
	if IsLoopbackAddr(host) {
		return true
	}
	if allowedHost == "" {
		return false
	}
	if strings.EqualFold(host, allowedHost) {
		return true
	}
	reqHost, _, err := net.SplitHostPort(host)
	if err != nil {
		reqHost = strings.Trim(host, "[]")
	}
	return strings.EqualFold(reqHost, allowedHost)
}

func otlpAuthValid(header, expected string) bool {
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return false
	}
	token := header[len(prefix):]
	return subtle.ConstantTimeCompare([]byte(token), []byte(expected)) == 1
}

func otlpParseMediaType(contentType string) string {
	if contentType == "" {
		return ""
	}
	mt, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return strings.ToLower(strings.TrimSpace(contentType))
	}
	return strings.ToLower(mt)
}

func otlpReadBody(req *http.Request, maxBytes int64) ([]byte, int, error) {
	encoding := strings.ToLower(strings.TrimSpace(req.Header.Get("Content-Encoding")))
	rawReader := io.LimitReader(req.Body, maxBytes+1)

	var reader io.Reader = rawReader
	if encoding == "gzip" {
		gz, err := gzip.NewReader(rawReader)
		if err != nil {
			return nil, http.StatusBadRequest, errors.New("invalid gzip body")
		}
		defer gz.Close()
		reader = io.LimitReader(gz, maxBytes+1)
	} else if encoding != "" && encoding != "identity" {
		return nil, http.StatusUnsupportedMediaType, errors.New("unsupported content encoding")
	}

	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, http.StatusBadRequest, errors.New("failed to read request body")
	}
	if int64(len(data)) > maxBytes {
		return nil, http.StatusRequestEntityTooLarge, errors.New("request body exceeds limit")
	}
	return data, http.StatusOK, nil
}

func otlpWriteJSONError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func otlpSplitPayloadAttrs(spanID string, attrs map[string]string) (map[string]string, RawPayload, bool) {
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	headerAttrs := make(map[string]string, len(attrs))
	var inputs []string
	var outputs []string
	var meta map[string]string

	for _, k := range keys {
		v := attrs[k]
		switch otlpPayloadAttrRole(k) {
		case 1:
			inputs = append(inputs, v)
			if meta == nil {
				meta = make(map[string]string)
			}
			meta[k] = v
		case 2:
			outputs = append(outputs, v)
			if meta == nil {
				meta = make(map[string]string)
			}
			meta[k] = v
		default:
			headerAttrs[k] = v
		}
	}

	if len(inputs) == 0 && len(outputs) == 0 {
		return headerAttrs, RawPayload{SpanID: spanID}, false
	}

	return headerAttrs, RawPayload{
		SpanID:   spanID,
		Input:    strings.Join(inputs, "\n"),
		Output:   strings.Join(outputs, "\n"),
		Metadata: meta,
	}, true
}

func otlpPayloadAttrRole(key string) int {
	switch key {
	case "gen_ai.prompt", "input.value", "llm.prompts":
		return 1
	case "gen_ai.completion", "output.value", "llm.completions":
		return 2
	}
	if strings.HasPrefix(key, "gen_ai.prompt.") || strings.HasPrefix(key, "llm.prompts.") {
		return 1
	}
	if strings.HasPrefix(key, "gen_ai.completion.") || strings.HasPrefix(key, "llm.completions.") {
		return 2
	}
	return 0
}

func otlpExtractAttrs(kvs []otlpKeyValue) map[string]string {
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		if kv.Key == "" {
			continue
		}
		if val, ok := otlpAnyValueString(kv.Value); ok {
			out[kv.Key] = val
		}
	}
	return out
}

func otlpAnyValueString(v otlpAnyValue) (string, bool) {
	switch {
	case v.StringValue != nil:
		return *v.StringValue, true
	case len(v.IntValue) > 0:
		return otlpRawScalar(v.IntValue), true
	case v.DoubleValue != nil:
		return strconv.FormatFloat(*v.DoubleValue, 'f', -1, 64), true
	case v.BoolValue != nil:
		return strconv.FormatBool(*v.BoolValue), true
	case len(v.ArrayValue) > 0:
		return string(v.ArrayValue), true
	case len(v.KVListValue) > 0:
		return string(v.KVListValue), true
	case v.BytesValue != nil:
		return *v.BytesValue, true
	default:
		return "", false
	}
}

func otlpRawScalar(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if unq, err := strconv.Unquote(s); err == nil {
		return unq
	}
	return s
}

func otlpParseUnixNano(raw json.RawMessage) time.Time {
	s := otlpRawScalar(raw)
	if s == "" {
		return time.Time{}
	}
	ns, err := strconv.ParseInt(s, 10, 64)
	if err != nil || ns <= 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

func otlpParseStatus(st otlpStatus, attrs map[string]string) (model.SpanStatus, string) {
	code := strings.ToUpper(otlpRawScalar(st.Code))
	switch code {
	case "2", "STATUS_CODE_ERROR", "ERROR":
		sig := strings.TrimSpace(st.Message)
		if sig == "" {
			sig = firstAttr(attrs, "exception.message", "error.type")
		}
		return model.SpanStatusError, sig
	case "1", "STATUS_CODE_OK", "OK":
		return model.SpanStatusOK, ""
	default:
		return model.SpanStatusUnset, ""
	}
}

type otlpExportRequest struct {
	ResourceSpans []otlpResourceSpan `json:"resourceSpans"`
}

type otlpResourceSpan struct {
	Resource   otlpResource    `json:"resource"`
	ScopeSpans []otlpScopeSpan `json:"scopeSpans"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes"`
}

type otlpScopeSpan struct {
	Scope otlpScope  `json:"scope"`
	Spans []otlpSpan `json:"spans"`
}

type otlpScope struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type otlpSpan struct {
	TraceID           string          `json:"traceId"`
	SpanID            string          `json:"spanId"`
	ParentSpanID      string          `json:"parentSpanId"`
	Name              string          `json:"name"`
	StartTimeUnixNano json.RawMessage `json:"startTimeUnixNano"`
	EndTimeUnixNano   json.RawMessage `json:"endTimeUnixNano"`
	Attributes        []otlpKeyValue  `json:"attributes"`
	Status            otlpStatus      `json:"status"`
}

type otlpStatus struct {
	Code    json.RawMessage `json:"code"`
	Message string          `json:"message"`
}

type otlpKeyValue struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue *string         `json:"stringValue,omitempty"`
	IntValue    json.RawMessage `json:"intValue,omitempty"`
	DoubleValue *float64        `json:"doubleValue,omitempty"`
	BoolValue   *bool           `json:"boolValue,omitempty"`
	ArrayValue  json.RawMessage `json:"arrayValue,omitempty"`
	KVListValue json.RawMessage `json:"kvlistValue,omitempty"`
	BytesValue  *string         `json:"bytesValue,omitempty"`
}
