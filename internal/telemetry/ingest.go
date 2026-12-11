package telemetry

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/spec"
)

var _ core.TelemetryFactory = StartIngest

// MaxRequestBytes bounds a request body, compressed and decompressed alike.
const MaxRequestBytes = 64 << 20

const (
	contentProtobuf = "application/x-protobuf"
	contentJSON     = "application/json"
	tracesPath      = "/v1/traces"
)

// Ingest is the OTLP/HTTP trace receiver. It implements core.Telemetry.
//
// It speaks the OTLP/HTTP trace protocol (POST /v1/traces) with protobuf or
// JSON bodies, optionally gzip-compressed, and answers in the encoding of the
// request. A request is journaled synchronously, before the response is
// written, so an exporter that flushed and got its 200 can rely on the spans
// being in the journal.
//
// Spans are matched to trials by trace id. A span whose trace id nobody
// registered is counted and otherwise ignored (the response is still 200: the
// agent's exporter must not retry spans Crucible has no use for). A span with
// a malformed id, or one the sink refused, is reported in partial_success as
// rejected.
type Ingest struct {
	srv  *http.Server
	ln   net.Listener
	base string

	mu     sync.RWMutex
	routes map[string][]*route

	closeOnce sync.Once
	closed    chan struct{}
	served    chan struct{}

	received atomic.Int64
	routed   atomic.Int64
	unrouted atomic.Int64
	rejected atomic.Int64
}

// Stats counts spans since the receiver started.
type Stats struct {
	// Received is every span in an accepted request.
	Received int64
	// Routed spans reached a sink.
	Routed int64
	// Unrouted spans belonged to a trace nobody registered.
	Unrouted int64
	// Rejected spans had an invalid id or were refused by their sink.
	Rejected int64
}

// Stats returns the counters.
func (i *Ingest) Stats() Stats {
	return Stats{i.received.Load(), i.routed.Load(), i.unrouted.Load(), i.rejected.Load()}
}

var _ core.Telemetry = (*Ingest)(nil)

// StartIngest starts the receiver configured by env.spec.telemetry.ingest. It
// returns (nil, nil) when ingest is not configured. The receiver stops when
// ctx ends or when Close is called.
func StartIngest(ctx context.Context, env *spec.Environment) (core.Telemetry, error) {
	if env == nil {
		return nil, errs.New(errs.KindInternal, "telemetry.ingest", "no environment")
	}
	cfg := env.Spec.Telemetry.Ingest
	if cfg == nil {
		return nil, nil
	}
	addr := cfg.Listen
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, &errs.Error{Kind: errs.KindUnavailable, Op: "telemetry.ingest", Msg: fmt.Sprintf("cannot listen on %s", addr), Err: err,
			Hint: "choose another address in spec.telemetry.ingest.listen, or omit it to use 127.0.0.1 with a free port"}
	}
	tcp, _ := ln.Addr().(*net.TCPAddr)
	if tcp != nil && !tcp.IP.IsLoopback() {
		slog.Warn("the telemetry receiver is listening on a non-loopback address and accepts unauthenticated spans", "addr", ln.Addr().String())
	}
	i := &Ingest{ln: ln, base: baseURL(ln.Addr()), routes: map[string][]*route{}, closed: make(chan struct{}), served: make(chan struct{})}
	mux := http.NewServeMux()
	mux.HandleFunc(tracesPath, i.handleTraces)
	i.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       2 * time.Minute,
		WriteTimeout:      time.Minute,
		IdleTimeout:       time.Minute,
		ErrorLog:          slog.NewLogLogger(slog.Default().Handler(), slog.LevelDebug),
	}
	go func() {
		defer close(i.served)
		if err := i.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("telemetry receiver stopped", "error", err)
		}
	}()
	go func() {
		select {
		case <-ctx.Done():
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = i.Close(sctx)
		case <-i.closed:
		}
	}()
	return i, nil
}

// baseURL is the URL a client on this machine reaches the listener at: an
// unspecified bind address is reached through loopback.
func baseURL(a net.Addr) string {
	tcp, ok := a.(*net.TCPAddr)
	if !ok {
		return "http://" + a.String()
	}
	ip := tcp.IP
	if ip == nil || ip.IsUnspecified() {
		ip = net.IPv4(127, 0, 0, 1)
	}
	return "http://" + net.JoinHostPort(ip.String(), fmt.Sprint(tcp.Port))
}

// Endpoint implements core.Telemetry: the base URL for
// OTEL_EXPORTER_OTLP_ENDPOINT. Exporters append /v1/traces themselves.
func (i *Ingest) Endpoint() string { return i.base }

// Close implements core.Telemetry. It stops accepting requests, waits for
// those in flight (until ctx ends, then drops them) and forgets all routes.
func (i *Ingest) Close(ctx context.Context) error {
	var err error
	i.closeOnce.Do(func() {
		close(i.closed)
		err = i.srv.Shutdown(ctx)
		if err != nil {
			_ = i.srv.Close()
		}
		<-i.served
		i.mu.Lock()
		i.routes = map[string][]*route{}
		i.mu.Unlock()
	})
	return err
}

// route is one registration of a trace.
type route struct {
	session string
	sink    journal.Sink
	red     journal.Redactor

	mu     sync.RWMutex // held for reading while delivering
	closed bool
}

// Route implements core.Telemetry: every string of a span (name, status
// message, attribute and resource values) passes through red.Text before it
// is journaled. A nil red records spans as received.
//
// The returned function stops delivery and waits for deliveries in progress,
// so once it returns the sink is no longer used. It is idempotent. Spans that
// arrive after it are counted as unrouted.
func (i *Ingest) Route(traceID, session string, sink journal.Sink, red journal.Redactor) (unroute func()) {
	id := strings.ToLower(strings.TrimSpace(traceID))
	r := &route{session: session, sink: sink, red: red}
	i.mu.Lock()
	i.routes[id] = append(i.routes[id], r)
	i.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			i.mu.Lock()
			l := i.routes[id]
			for k, x := range l {
				if x == r {
					l = append(l[:k:k], l[k+1:]...)
					break
				}
			}
			if len(l) == 0 {
				delete(i.routes, id)
			} else {
				i.routes[id] = l
			}
			i.mu.Unlock()
			r.mu.Lock()
			r.closed = true
			r.mu.Unlock()
		})
	}
}

func (i *Ingest) routesFor(traceID string) []*route {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return append([]*route(nil), i.routes[traceID]...)
}

// HTTP

func (i *Ingest) handleTraces(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		i.fail(w, r, http.StatusMethodNotAllowed, codeInvalidArgument, "the OTLP trace endpoint accepts POST")
		return
	}
	ct := mediaType(r.Header.Get("Content-Type"))
	if ct != contentProtobuf && ct != contentJSON && ct != "application/protobuf" {
		i.fail(w, r, http.StatusUnsupportedMediaType, codeInvalidArgument, fmt.Sprintf("unsupported Content-Type %q; use application/x-protobuf or application/json", r.Header.Get("Content-Type")))
		return
	}
	asJSON := ct == contentJSON

	body, status, msg := readBody(w, r)
	if status != 0 {
		code := codeInvalidArgument
		if status == http.StatusRequestEntityTooLarge {
			code = codeResourceExhausted
		}
		i.fail(w, r, status, code, msg)
		return
	}
	var req collector.ExportTraceServiceRequest
	var derr error
	if asJSON {
		derr = decodeJSON(body, &req)
	} else {
		derr = proto.Unmarshal(body, &req)
	}
	if derr != nil {
		i.fail(w, r, http.StatusBadRequest, codeInvalidArgument, "malformed request body: "+derr.Error())
		return
	}

	rejected, firstErr := i.deliver(r.Context(), &req)
	resp := &collector.ExportTraceServiceResponse{}
	if rejected > 0 {
		resp.PartialSuccess = &collector.ExportTracePartialSuccess{RejectedSpans: rejected, ErrorMessage: firstErr}
	}
	i.respond(w, r, http.StatusOK, asJSON, resp)
}

func mediaType(h string) string {
	if k := strings.IndexByte(h, ';'); k >= 0 {
		h = h[:k]
	}
	return strings.ToLower(strings.TrimSpace(h))
}

// readBody reads the request body, undoing gzip, within MaxRequestBytes on
// both sides of the decompression.
func readBody(w http.ResponseWriter, r *http.Request) (body []byte, status int, msg string) {
	var src io.Reader = http.MaxBytesReader(w, r.Body, MaxRequestBytes)
	switch enc := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding"))); enc {
	case "", "identity":
	case "gzip":
		gz, err := gzip.NewReader(src)
		if err != nil {
			return nil, tooLargeOr(err, http.StatusBadRequest), "invalid gzip body: " + err.Error()
		}
		defer gz.Close()
		src = &limitError{r: gz, left: MaxRequestBytes}
	default:
		return nil, http.StatusUnsupportedMediaType, fmt.Sprintf("unsupported Content-Encoding %q; only gzip is accepted", enc)
	}
	b, err := io.ReadAll(src)
	if err != nil {
		return nil, tooLargeOr(err, http.StatusBadRequest), "cannot read the request body: " + err.Error()
	}
	return b, 0, ""
}

var errTooLarge = errors.New("request body too large")

// limitError is a reader that fails with errTooLarge past its limit, so that
// the decompressed size is bounded and distinguishable from a corrupt stream.
type limitError struct {
	r    io.Reader
	left int64
}

func (l *limitError) Read(p []byte) (int, error) {
	if l.left <= 0 {
		// Distinguish "exactly at the limit" from "over it".
		var one [1]byte
		n, err := l.r.Read(one[:])
		if n > 0 {
			return 0, errTooLarge
		}
		return 0, err
	}
	if int64(len(p)) > l.left {
		p = p[:l.left]
	}
	n, err := l.r.Read(p)
	l.left -= int64(n)
	return n, err
}

func tooLargeOr(err error, def int) int {
	var mbe *http.MaxBytesError
	if errors.As(err, &mbe) || errors.Is(err, errTooLarge) {
		return http.StatusRequestEntityTooLarge
	}
	return def
}

// google.rpc.Code values used in error bodies.
const (
	codeInvalidArgument   = 3
	codeResourceExhausted = 8
)

// fail writes an error response: a google.rpc.Status in the request's
// encoding. The Status message is encoded by hand (code = field 1, message =
// field 2), which avoids a dependency on the generated rpc package.
func (i *Ingest) fail(w http.ResponseWriter, r *http.Request, httpStatus, rpcCode int, msg string) {
	asJSON := mediaType(r.Header.Get("Content-Type")) == contentJSON
	var b []byte
	ct := contentProtobuf
	if asJSON {
		ct = contentJSON
		b, _ = json.Marshal(map[string]any{"code": rpcCode, "message": msg})
	} else {
		b = protowire.AppendTag(nil, 1, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(rpcCode))
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendString(b, msg)
	}
	w.Header().Set("Content-Type", ct)
	w.WriteHeader(httpStatus)
	_, _ = w.Write(b)
}

func (i *Ingest) respond(w http.ResponseWriter, r *http.Request, status int, asJSON bool, msg proto.Message) {
	var b []byte
	var err error
	ct := contentProtobuf
	if asJSON {
		ct = contentJSON
		b, err = protojson.MarshalOptions{UseProtoNames: false}.Marshal(msg)
	} else {
		b, err = proto.Marshal(msg)
	}
	if err != nil {
		http.Error(w, "cannot encode the response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", ct)
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

// JSON decoding. OTLP/JSON is the protobuf JSON mapping with one deviation:
// trace and span ids are hex strings, not base64. They are converted before
// protojson parses the document; everything else (camelCase or snake_case
// names, numeric or string int64, enums as numbers or names) is accepted by
// protojson as is.

func decodeJSON(b []byte, out *collector.ExportTraceServiceRequest) error {
	var doc map[string]any
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("unexpected data after the JSON document")
	}
	if err := convertIDs(doc); err != nil {
		return err
	}
	conv, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	return protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(conv, out)
}

func field(m map[string]any, camel, snake string) any {
	if v, ok := m[camel]; ok {
		return v
	}
	return m[snake]
}

func list(v any) []any {
	l, _ := v.([]any)
	return l
}

func convertIDs(doc map[string]any) error {
	for _, rs := range list(field(doc, "resourceSpans", "resource_spans")) {
		rsm, _ := rs.(map[string]any)
		for _, ss := range list(field(rsm, "scopeSpans", "scope_spans")) {
			ssm, _ := ss.(map[string]any)
			for _, sp := range list(ssm["spans"]) {
				spm, _ := sp.(map[string]any)
				if spm == nil {
					continue
				}
				for _, f := range [][2]string{{"traceId", "trace_id"}, {"spanId", "span_id"}, {"parentSpanId", "parent_span_id"}} {
					if err := hexToBase64(spm, f[0], f[1]); err != nil {
						return err
					}
				}
				for _, l := range list(spm["links"]) {
					lm, _ := l.(map[string]any)
					if lm == nil {
						continue
					}
					for _, f := range [][2]string{{"traceId", "trace_id"}, {"spanId", "span_id"}} {
						if err := hexToBase64(lm, f[0], f[1]); err != nil {
							return err
						}
					}
				}
			}
		}
	}
	return nil
}

func hexToBase64(m map[string]any, camel, snake string) error {
	for _, k := range []string{camel, snake} {
		v, ok := m[k]
		if !ok {
			continue
		}
		s, ok := v.(string)
		if !ok {
			return fmt.Errorf("%s must be a hex string", k)
		}
		raw, err := hex.DecodeString(s)
		if err != nil {
			return fmt.Errorf("%s is not valid hex: %v", k, err)
		}
		m[k] = base64.StdEncoding.EncodeToString(raw)
	}
	return nil
}

// Delivery.

// deliver routes every span of the request in order and returns the number
// rejected and the first reason.
func (i *Ingest) deliver(ctx context.Context, req *collector.ExportTraceServiceRequest) (rejected int64, firstErr string) {
	reject := func(why string) {
		rejected++
		i.rejected.Add(1)
		if firstErr == "" {
			firstErr = why
		}
	}
	for _, rs := range req.GetResourceSpans() {
		resource := attrMap(rs.GetResource().GetAttributes())
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				i.received.Add(1)
				tid, sid := sp.GetTraceId(), sp.GetSpanId()
				if len(tid) != 16 || allZero(tid) {
					reject("a span has an invalid trace id (must be 16 non-zero bytes)")
					continue
				}
				if len(sid) != 8 || allZero(sid) {
					reject("a span has an invalid span id (must be 8 non-zero bytes)")
					continue
				}
				if p := sp.GetParentSpanId(); len(p) != 0 && len(p) != 8 {
					reject("a span has an invalid parent span id (must be empty or 8 bytes)")
					continue
				}
				routes := i.routesFor(hex.EncodeToString(tid))
				if len(routes) == 0 {
					i.unrouted.Add(1)
					continue
				}
				span := toSpan(sp, resource)
				delivered := false
				for _, rt := range routes {
					ok, err := rt.deliver(ctx, span)
					if err != nil {
						reject("the journal refused a span: " + err.Error())
						continue
					}
					delivered = delivered || ok
				}
				if delivered {
					i.routed.Add(1)
				} else {
					i.unrouted.Add(1)
				}
			}
		}
	}
	return rejected, firstErr
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// deliver appends the span unless the route was closed meanwhile.
func (r *route) deliver(ctx context.Context, sp journal.Span) (bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return false, nil
	}
	if r.red != nil {
		sp = RedactSpan(r.red, sp)
	}
	// The request context ends when the exporter gives up; the journal write
	// of a span already read should not depend on that.
	_, err := r.sink.Append(context.WithoutCancel(ctx), journal.Event{Kind: journal.KindSpan, Session: r.session, Span: &sp})
	return err == nil, err
}

// Conversion.

func toSpan(sp *tracepb.Span, resource map[string]any) journal.Span {
	out := journal.Span{
		TraceID: hex.EncodeToString(sp.GetTraceId()),
		SpanID:  hex.EncodeToString(sp.GetSpanId()),
		Name:    sp.GetName(),
		Kind:    int(sp.GetKind()),
		Start:   time.Unix(0, int64(sp.GetStartTimeUnixNano())).UTC(),
		End:     time.Unix(0, int64(sp.GetEndTimeUnixNano())).UTC(),
	}
	if p := sp.GetParentSpanId(); len(p) > 0 {
		out.ParentSpanID = hex.EncodeToString(p)
	}
	if st := sp.GetStatus(); st != nil {
		out.StatusCode = int(st.GetCode())
		out.StatusMsg = st.GetMessage()
	}
	if len(sp.GetAttributes()) > 0 {
		out.Attributes = attrMap(sp.GetAttributes())
	}
	if len(resource) > 0 {
		out.Resource = cloneMap(resource)
	}
	return out
}

func cloneMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneValue(v)
	}
	return out
}

func cloneValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return cloneMap(x)
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = cloneValue(e)
		}
		return out
	}
	return v
}

func attrMap(kvs []*commonpb.KeyValue) map[string]any {
	out := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		out[kv.GetKey()] = anyValue(kv.GetValue())
	}
	return out
}

// anyValue converts an OTLP AnyValue to the JSON-compatible set used by the
// journal: strings, bool, int64, float64, base64 strings for bytes, lists and
// maps. Integers are int64 and doubles float64.
func anyValue(v *commonpb.AnyValue) any {
	if v == nil {
		return nil
	}
	switch x := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return x.StringValue
	case *commonpb.AnyValue_BoolValue:
		return x.BoolValue
	case *commonpb.AnyValue_IntValue:
		return x.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return x.DoubleValue
	case *commonpb.AnyValue_BytesValue:
		return base64.StdEncoding.EncodeToString(x.BytesValue)
	case *commonpb.AnyValue_ArrayValue:
		out := make([]any, len(x.ArrayValue.GetValues()))
		for i, e := range x.ArrayValue.GetValues() {
			out[i] = anyValue(e)
		}
		return out
	case *commonpb.AnyValue_KvlistValue:
		return attrMap(x.KvlistValue.GetValues())
	}
	return nil
}

// RedactSpan returns a copy of sp with every string passed through red.Text.
// Attribute and resource keys are kept.
func RedactSpan(red journal.Redactor, sp journal.Span) journal.Span {
	sp.Name = red.Text(sp.Name)
	sp.StatusMsg = red.Text(sp.StatusMsg)
	sp.Attributes = redactMap(red, sp.Attributes)
	sp.Resource = redactMap(red, sp.Resource)
	return sp
}

func redactMap(red journal.Redactor, m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = redactValue(red, v)
	}
	return out
}

func redactValue(red journal.Redactor, v any) any {
	switch x := v.(type) {
	case string:
		return red.Text(x)
	case map[string]any:
		return redactMap(red, x)
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = redactValue(red, e)
		}
		return out
	}
	return v
}
