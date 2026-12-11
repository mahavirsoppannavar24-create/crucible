package telemetry

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
)

// sink records events in order.
type sink struct {
	mu     sync.Mutex
	events []journal.Event
	fail   error
	block  chan struct{} // when set, Append waits for it to close
	in     chan struct{} // receives a value when Append starts
}

func (s *sink) Append(_ context.Context, e journal.Event) (journal.Event, error) {
	if s.in != nil {
		s.in <- struct{}{}
	}
	if s.block != nil {
		<-s.block
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		return journal.Event{}, s.fail
	}
	e.Seq = uint64(len(s.events) + 1)
	s.events = append(s.events, e)
	return e, nil
}

func (s *sink) spans() []journal.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]journal.Event(nil), s.events...)
}

func startIngest(t *testing.T, listen string) *Ingest {
	t.Helper()
	env := &spec.Environment{Spec: spec.EnvironmentSpec{Telemetry: spec.Telemetry{Ingest: &spec.Ingest{Listen: listen}}}}
	tel, err := StartIngest(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tel.Close(context.Background()) })
	return tel.(*Ingest)
}

func tid(b byte) trace.TraceID {
	var id trace.TraceID
	for i := range id {
		id[i] = b + byte(i)
	}
	return id
}

// exporterProvider is a tracer provider that exports to the receiver with
// the real OTLP/HTTP exporter, synchronously.
func exporterProvider(t *testing.T, endpoint string, opts ...otlptracehttp.Option) *sdktrace.TracerProvider {
	t.Helper()
	// WithEndpoint (host:port) keeps the default /v1/traces path, exactly as
	// OTEL_EXPORTER_OTLP_ENDPOINT does for a real agent.
	exp, err := otlptracehttp.New(context.Background(), append([]otlptracehttp.Option{otlptracehttp.WithEndpoint(strings.TrimPrefix(endpoint, "http://")), otlptracehttp.WithInsecure(), otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: false})}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	res := resource.NewSchemaless(attribute.String("service.name", "test-agent"), attribute.String("deployment.environment", "ci"))
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp), sdktrace.WithResource(res))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return tp
}

// inTrace returns a context whose spans belong to trace id.
func inTrace(id trace.TraceID, parent trace.SpanID) context.Context {
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: id, SpanID: parent, TraceFlags: trace.FlagsSampled, Remote: true})
	return trace.ContextWithRemoteSpanContext(context.Background(), sc)
}

func TestStartIngestReturnsNilWithoutConfiguration(t *testing.T) {
	tel, err := StartIngest(context.Background(), &spec.Environment{})
	if err != nil || tel != nil {
		t.Fatalf("tel=%v err=%v", tel, err)
	}
	if _, err := StartIngest(context.Background(), nil); errs.KindOf(err) != errs.KindInternal {
		t.Fatalf("nil env: %v", err)
	}
}

func TestRealExporterSpansAreRoutedToTheTrialJournal(t *testing.T) {
	in := startIngest(t, "")
	if !strings.HasPrefix(in.Endpoint(), "http://127.0.0.1:") {
		t.Fatalf("endpoint = %q", in.Endpoint())
	}
	s := &sink{}
	id := tid(0x10)
	unroute := in.Route(id.String(), "booker#0", s, nil)
	defer unroute()

	tp := exporterProvider(t, in.Endpoint())
	tracer := tp.Tracer("agent")
	parent := trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8}
	ctx, root := tracer.Start(inTrace(id, parent), "agent.handle", trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(
			attribute.String("http.url", "https://api.example/x?k=1"), attribute.Int64("n", 42), attribute.Float64("f", 0.25),
			attribute.Bool("ok", true), attribute.StringSlice("tags", []string{"a", "b"}), attribute.Int64Slice("ids", []int64{1, 2}),
		))
	_, child := tracer.Start(ctx, "llm.call", trace.WithSpanKind(trace.SpanKindClient))
	child.SetStatus(codes.Error, "model overloaded")
	child.End()
	root.SetStatus(codes.Ok, "")
	root.End()

	ev := s.spans()
	if len(ev) != 2 {
		t.Fatalf("spans journaled = %d", len(ev))
	}
	// Syncer exports each span on End: the child first.
	c, r := ev[0], ev[1]
	for _, e := range ev {
		if e.Kind != journal.KindSpan || e.Span == nil || e.Session != "booker#0" || e.Span.TraceID != id.String() {
			t.Fatalf("event = %+v", e)
		}
	}
	if c.Span.Name != "llm.call" || c.Span.Kind != 3 || c.Span.StatusCode != 2 || c.Span.StatusMsg != "model overloaded" {
		t.Fatalf("child = %+v", c.Span)
	}
	if c.Span.ParentSpanID != r.Span.SpanID {
		t.Fatalf("child parent %s, root %s", c.Span.ParentSpanID, r.Span.SpanID)
	}
	if r.Span.Name != "agent.handle" || r.Span.Kind != 2 || r.Span.StatusCode != 1 || r.Span.ParentSpanID != hex.EncodeToString(parent[:]) {
		t.Fatalf("root = %+v", r.Span)
	}
	a := r.Span.Attributes
	if a["http.url"] != "https://api.example/x?k=1" || a["n"] != int64(42) || a["f"] != 0.25 || a["ok"] != true {
		t.Fatalf("attributes = %#v", a)
	}
	if tags, _ := a["tags"].([]any); len(tags) != 2 || tags[1] != "b" {
		t.Fatalf("tags = %#v", a["tags"])
	}
	if ids, _ := a["ids"].([]any); len(ids) != 2 || ids[0] != int64(1) {
		t.Fatalf("ids = %#v", a["ids"])
	}
	if r.Span.Resource["service.name"] != "test-agent" || r.Span.Resource["deployment.environment"] != "ci" {
		t.Fatalf("resource = %#v", r.Span.Resource)
	}
	if !r.Span.End.After(r.Span.Start) || r.Span.Start.Location() != time.UTC || time.Since(r.Span.End) > time.Minute {
		t.Fatalf("times = %v .. %v", r.Span.Start, r.Span.End)
	}
	st := in.Stats()
	if st.Received != 2 || st.Routed != 2 || st.Unrouted != 0 || st.Rejected != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestGzipExporterAndManualGzip(t *testing.T) {
	in := startIngest(t, "")
	s := &sink{}
	id := tid(0x20)
	defer in.Route(id.String(), "s#0", s, nil)()

	tp := exporterProvider(t, in.Endpoint(), otlptracehttp.WithCompression(otlptracehttp.GzipCompression))
	_, sp := tp.Tracer("a").Start(inTrace(id, trace.SpanID{9}), "gz")
	sp.End()
	if ev := s.spans(); len(ev) != 1 || ev[0].Span.Name != "gz" {
		t.Fatalf("spans = %+v", ev)
	}

	// Gzip of a protobuf body with an explicit header, and of a JSON body.
	req := requestWith(tid(0x20), 0x31, "manual-gz-pb")
	resp := post(t, in, contentProtobuf, "gzip", gz(t, marshal(t, req)))
	if resp.status != 200 || resp.ctype != contentProtobuf {
		t.Fatalf("gzip protobuf: %+v", resp)
	}
	jb := fmt.Sprintf(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":%q,"spanId":"0000000000000032","name":"manual-gz-json","startTimeUnixNano":"1","endTimeUnixNano":"2"}]}]}]}`, tid(0x20).String())
	resp = post(t, in, contentJSON, "gzip", gz(t, []byte(jb)))
	if resp.status != 200 || resp.ctype != contentJSON {
		t.Fatalf("gzip json: %+v", resp)
	}
	names := []string{}
	for _, e := range s.spans() {
		names = append(names, e.Span.Name)
	}
	if strings.Join(names, ",") != "gz,manual-gz-pb,manual-gz-json" {
		t.Fatalf("names = %v", names)
	}
}

func TestJSONEncoding(t *testing.T) {
	in := startIngest(t, "")
	s := &sink{}
	id := tid(0x30)
	defer in.Route(strings.ToUpper(id.String()), "j#0", s, nil)() // registration is case-insensitive

	body := fmt.Sprintf(`{
	  "resourceSpans": [{
	    "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "json-agent"}}]},
	    "scopeSpans": [{
	      "scope": {"name": "x"},
	      "spans": [{
	        "traceId": %q, "spanId": "00f067aa0ba902b7", "parentSpanId": "b7ad6b7169203331",
	        "name": "from-json", "kind": 3,
	        "startTimeUnixNano": "1700000000000000000", "endTimeUnixNano": 1700000000500000000,
	        "attributes": [
	          {"key": "s", "value": {"stringValue": "v"}},
	          {"key": "i", "value": {"intValue": "9007199254740993"}},
	          {"key": "i2", "value": {"intValue": 7}},
	          {"key": "d", "value": {"doubleValue": 1.5}},
	          {"key": "b", "value": {"boolValue": true}},
	          {"key": "bytes", "value": {"bytesValue": "AQID"}},
	          {"key": "arr", "value": {"arrayValue": {"values": [{"stringValue": "x"}, {"intValue": "2"}]}}},
	          {"key": "map", "value": {"kvlistValue": {"values": [{"key": "k", "value": {"stringValue": "w"}}]}}}
	        ],
	        "status": {"code": "STATUS_CODE_ERROR", "message": "bad"},
	        "futureField": {"ignored": true}
	      }]
	    }]
	  }]}`, id.String())
	resp := post(t, in, "application/json; charset=utf-8", "", []byte(body))
	if resp.status != 200 || resp.ctype != contentJSON || strings.TrimSpace(string(resp.body)) != "{}" {
		t.Fatalf("response = %+v (%s)", resp, resp.body)
	}
	ev := s.spans()
	if len(ev) != 1 {
		t.Fatalf("spans = %d", len(ev))
	}
	sp := ev[0].Span
	if sp.Name != "from-json" || sp.TraceID != id.String() || sp.SpanID != "00f067aa0ba902b7" || sp.ParentSpanID != "b7ad6b7169203331" || sp.Kind != 3 {
		t.Fatalf("span = %+v", sp)
	}
	if sp.Start.UnixNano() != 1700000000000000000 || sp.End.UnixNano() != 1700000000500000000 || sp.StatusCode != 2 || sp.StatusMsg != "bad" {
		t.Fatalf("times/status = %+v", sp)
	}
	a := sp.Attributes
	if a["s"] != "v" || a["i"] != int64(9007199254740993) || a["i2"] != int64(7) || a["d"] != 1.5 || a["b"] != true || a["bytes"] != "AQID" {
		t.Fatalf("attributes = %#v", a)
	}
	if arr, _ := a["arr"].([]any); len(arr) != 2 || arr[0] != "x" || arr[1] != int64(2) {
		t.Fatalf("arr = %#v", a["arr"])
	}
	if m, _ := a["map"].(map[string]any); m["k"] != "w" {
		t.Fatalf("map = %#v", a["map"])
	}
	if sp.Resource["service.name"] != "json-agent" {
		t.Fatalf("resource = %#v", sp.Resource)
	}
}

func TestSnakeCaseJSONNames(t *testing.T) {
	in := startIngest(t, "")
	s := &sink{}
	id := tid(0x38)
	defer in.Route(id.String(), "j#0", s, nil)()
	body := fmt.Sprintf(`{"resource_spans":[{"scope_spans":[{"spans":[{"trace_id":%q,"span_id":"0000000000000001","name":"snake","start_time_unix_nano":"5"}]}]}]}`, id.String())
	if r := post(t, in, contentJSON, "", []byte(body)); r.status != 200 {
		t.Fatalf("%+v", r)
	}
	if ev := s.spans(); len(ev) != 1 || ev[0].Span.Name != "snake" {
		t.Fatalf("spans = %+v", ev)
	}
}

func TestRoutingByTraceID(t *testing.T) {
	in := startIngest(t, "")
	a, b, both := &sink{}, &sink{}, &sink{}
	ida, idb := tid(0x40), tid(0x50)
	unA := in.Route(ida.String(), "a#0", a, nil)
	unB := in.Route(idb.String(), "b#0", b, nil)
	unBoth := in.Route(ida.String(), "a#1", both, nil) // two registrations of one trace

	req := &collector.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{
		span(ida, 1, "a1"), span(idb, 2, "b1"), span(tid(0x60), 3, "nobody"), span(ida, 4, "a2"),
	}}}}}}
	if r := post(t, in, contentProtobuf, "", marshal(t, req)); r.status != 200 {
		t.Fatalf("%+v", r)
	}
	names := func(s *sink) string {
		var n []string
		for _, e := range s.spans() {
			n = append(n, e.Span.Name+"@"+e.Session)
		}
		return strings.Join(n, ",")
	}
	if got := names(a); got != "a1@a#0,a2@a#0" {
		t.Fatalf("a = %s", got)
	}
	if got := names(b); got != "b1@b#0" {
		t.Fatalf("b = %s", got)
	}
	if got := names(both); got != "a1@a#1,a2@a#1" {
		t.Fatalf("both = %s", got)
	}
	st := in.Stats()
	if st.Received != 4 || st.Routed != 3 || st.Unrouted != 1 || st.Rejected != 0 {
		t.Fatalf("stats = %+v", st)
	}

	// After unroute nothing more arrives; the other registration is unaffected.
	unA()
	unA() // idempotent
	post(t, in, contentProtobuf, "", marshal(t, requestWith(ida, 5, "late")))
	if len(a.spans()) != 2 {
		t.Fatal("a span was delivered after unroute")
	}
	if len(both.spans()) != 3 {
		t.Fatalf("the remaining route lost a span: %s", names(both))
	}
	unBoth()
	unB()
	post(t, in, contentProtobuf, "", marshal(t, requestWith(idb, 6, "later")))
	if len(b.spans()) != 1 {
		t.Fatal("a span was delivered after unroute")
	}
	if st := in.Stats(); st.Routed != 4 || st.Unrouted != 2 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestUnrouteWaitsForDeliveriesInProgress(t *testing.T) {
	in := startIngest(t, "")
	s := &sink{block: make(chan struct{}), in: make(chan struct{}, 1)}
	id := tid(0x70)
	un := in.Route(id.String(), "s#0", s, nil)

	posted := make(chan struct{})
	go func() {
		post(t, in, contentProtobuf, "", marshal(t, requestWith(id, 1, "slow")))
		close(posted)
	}()
	<-s.in // the sink is now inside Append
	unrouted := make(chan struct{})
	go func() { un(); close(unrouted) }()
	select {
	case <-unrouted:
		t.Fatal("unroute returned while a delivery was still using the sink")
	case <-time.After(150 * time.Millisecond):
	}
	close(s.block)
	select {
	case <-unrouted:
	case <-time.After(5 * time.Second):
		t.Fatal("unroute never returned")
	}
	<-posted
	if len(s.spans()) != 1 {
		t.Fatal("the delivery in progress must complete")
	}
}

func TestPartialSuccess(t *testing.T) {
	in := startIngest(t, "")
	s := &sink{}
	id := tid(0x80)
	defer in.Route(id.String(), "s#0", s, nil)()
	bad1 := span(id, 1, "zero-span-id")
	bad1.SpanId = make([]byte, 8)
	bad2 := span(id, 2, "short-trace-id")
	bad2.TraceId = []byte{1, 2, 3}
	req := &collector.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{
		span(id, 3, "good-1"), bad1, bad2, span(id, 4, "good-2"),
	}}}}}}
	r := post(t, in, contentProtobuf, "", marshal(t, req))
	if r.status != 200 {
		t.Fatalf("%+v", r)
	}
	var resp collector.ExportTraceServiceResponse
	if err := proto.Unmarshal(r.body, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.GetPartialSuccess().GetRejectedSpans() != 2 || !strings.Contains(resp.GetPartialSuccess().GetErrorMessage(), "invalid") {
		t.Fatalf("partial success = %v", resp.GetPartialSuccess())
	}
	if ev := s.spans(); len(ev) != 2 || ev[0].Span.Name != "good-1" || ev[1].Span.Name != "good-2" {
		t.Fatalf("valid spans must still be journaled in order: %+v", ev)
	}

	// The same through JSON.
	r = post(t, in, contentJSON, "", []byte(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"00000000000000000000000000000000","spanId":"0000000000000001","name":"x"}]}]}]}`))
	if r.status != 200 || !strings.Contains(string(r.body), `"rejectedSpans":"1"`) {
		t.Fatalf("json partial success: %+v %s", r, r.body)
	}

	// A sink that refuses is a rejection, not a failed request.
	bad := &sink{fail: errors.New("disk full")}
	defer in.Route(tid(0x90).String(), "x#0", bad, nil)()
	r = post(t, in, contentProtobuf, "", marshal(t, requestWith(tid(0x90), 1, "refused")))
	_ = proto.Unmarshal(r.body, &resp)
	if r.status != 200 || resp.GetPartialSuccess().GetRejectedSpans() != 1 || !strings.Contains(resp.GetPartialSuccess().GetErrorMessage(), "disk full") {
		t.Fatalf("sink failure: %+v %v", r, resp.GetPartialSuccess())
	}
}

func TestMalformedAndUnsupportedRequests(t *testing.T) {
	in := startIngest(t, "")
	valid := marshal(t, requestWith(tid(1), 1, "x"))

	statusOf := func(b []byte) (code uint64, msg string) {
		for len(b) > 0 {
			num, typ, n := protowire.ConsumeTag(b)
			b = b[n:]
			switch {
			case num == 1 && typ == protowire.VarintType:
				v, n := protowire.ConsumeVarint(b)
				code, b = v, b[n:]
			case num == 2 && typ == protowire.BytesType:
				v, n := protowire.ConsumeString(b)
				msg, b = v, b[n:]
			default:
				t.Fatalf("unexpected field %d in the status body", num)
			}
		}
		return
	}

	t.Run("garbage protobuf", func(t *testing.T) {
		r := post(t, in, contentProtobuf, "", []byte{0xff, 0xff, 0xff, 0x01, 0x02})
		code, msg := statusOf(r.body)
		if r.status != 400 || r.ctype != contentProtobuf || code != 3 || !strings.Contains(msg, "malformed") {
			t.Fatalf("%+v code=%d msg=%q", r, code, msg)
		}
	})
	t.Run("truncated protobuf", func(t *testing.T) {
		if r := post(t, in, contentProtobuf, "", valid[:len(valid)-3]); r.status != 400 {
			t.Fatalf("%+v", r)
		}
	})
	t.Run("invalid JSON", func(t *testing.T) {
		r := post(t, in, contentJSON, "", []byte(`{"resourceSpans": [`))
		var st struct {
			Code    int
			Message string
		}
		if err := json.Unmarshal(r.body, &st); err != nil || r.status != 400 || r.ctype != contentJSON || st.Code != 3 || st.Message == "" {
			t.Fatalf("%+v st=%+v err=%v", r, st, err)
		}
	})
	t.Run("JSON with a non-hex id", func(t *testing.T) {
		r := post(t, in, contentJSON, "", []byte(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"zz","spanId":"01","name":"x"}]}]}]}`))
		if r.status != 400 || !strings.Contains(string(r.body), "hex") {
			t.Fatalf("%+v %s", r, r.body)
		}
	})
	t.Run("JSON with a wrongly typed field", func(t *testing.T) {
		if r := post(t, in, contentJSON, "", []byte(`{"resourceSpans":"nope"}`)); r.status != 400 {
			t.Fatalf("%+v", r)
		}
	})
	t.Run("trailing JSON", func(t *testing.T) {
		if r := post(t, in, contentJSON, "", []byte(`{} {}`)); r.status != 400 {
			t.Fatalf("%+v", r)
		}
	})
	t.Run("invalid gzip", func(t *testing.T) {
		if r := post(t, in, contentProtobuf, "gzip", []byte("not gzip")); r.status != 400 {
			t.Fatalf("%+v", r)
		}
	})
	t.Run("truncated gzip", func(t *testing.T) {
		z := gz(t, valid)
		if r := post(t, in, contentProtobuf, "gzip", z[:len(z)-6]); r.status != 400 {
			t.Fatalf("%+v", r)
		}
	})
	t.Run("unsupported content encoding", func(t *testing.T) {
		if r := post(t, in, contentProtobuf, "br", valid); r.status != 415 {
			t.Fatalf("%+v", r)
		}
	})
	t.Run("unsupported content type", func(t *testing.T) {
		for _, ct := range []string{"text/plain", ""} {
			if r := post(t, in, ct, "", valid); r.status != 415 {
				t.Fatalf("content type %q: %+v", ct, r)
			}
		}
	})
	t.Run("methods and paths", func(t *testing.T) {
		resp, err := http.Get(in.Endpoint() + "/v1/traces")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 405 || resp.Header.Get("Allow") != "POST" {
			t.Fatalf("GET: %d %v", resp.StatusCode, resp.Header)
		}
		for _, p := range []string{"/v1/metrics", "/v1/logs", "/", "/v1/traces/x"} {
			resp, err := http.Post(in.Endpoint()+p, contentProtobuf, bytes.NewReader(valid))
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 404 {
				t.Fatalf("POST %s: %d", p, resp.StatusCode)
			}
		}
	})
	t.Run("an empty request is a success", func(t *testing.T) {
		if r := post(t, in, contentProtobuf, "", nil); r.status != 200 {
			t.Fatalf("%+v", r)
		}
	})
	if st := in.Stats(); st.Received != 0 {
		t.Fatalf("malformed requests must not count spans: %+v", st)
	}
}

func TestOversizedBodiesAreRejected(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates 64 MiB")
	}
	in := startIngest(t, "")
	big := make([]byte, MaxRequestBytes+1)
	if r := post(t, in, contentProtobuf, "", big); r.status != 413 {
		t.Fatalf("plain: %+v", r)
	}
	// A small gzip body that inflates beyond the limit.
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	chunk := make([]byte, 1<<20)
	for i := 0; i < 65; i++ {
		_, _ = zw.Write(chunk)
	}
	_ = zw.Close()
	if buf.Len() > 1<<20 {
		t.Fatalf("test body is not small: %d", buf.Len())
	}
	if r := post(t, in, contentProtobuf, "gzip", buf.Bytes()); r.status != 413 {
		t.Fatalf("gzip bomb: %+v", r)
	}
	// The receiver still serves.
	if r := post(t, in, contentProtobuf, "", marshal(t, requestWith(tid(1), 1, "x"))); r.status != 200 {
		t.Fatalf("after: %+v", r)
	}
}

func TestRouteMasksStrings(t *testing.T) {
	in := startIngest(t, "")
	s := &sink{}
	id := tid(0xa0)
	defer in.Route(id.String(), "s#0", s, mask{"SECRET-9"})()
	sp := span(id, 1, "call SECRET-9")
	sp.Status = &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "denied SECRET-9"}
	sp.Attributes = []*commonpb.KeyValue{
		kv("http.url", str("https://x/?token=SECRET-9")),
		kv("list", &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: []*commonpb.AnyValue{str("a SECRET-9")}}}}),
		kv("n", &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 5}}),
	}
	req := &collector.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		Resource:   &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kv("host", str("SECRET-9.internal"))}},
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{sp}}},
	}}}
	post(t, in, contentProtobuf, "", marshal(t, req))
	ev := s.spans()
	if len(ev) != 1 {
		t.Fatalf("spans = %d", len(ev))
	}
	b, _ := json.Marshal(ev[0])
	if strings.Contains(string(b), "SECRET-9") {
		t.Fatalf("secret journaled: %s", b)
	}
	got := ev[0].Span
	if got.Name != "call [R]" || got.StatusMsg != "denied [R]" || got.Attributes["n"] != int64(5) || got.Attributes["http.url"] != "https://x/?token=[R]" {
		t.Fatalf("span = %+v", got)
	}
}

type mask struct{ w string }

func (m mask) Header(h http.Header) http.Header       { return h }
func (m mask) Body(_ string, b []byte) ([]byte, bool) { return b, false }
func (m mask) Text(s string) string                   { return strings.ReplaceAll(s, m.w, "[R]") }
func (m mask) Rows(r []state.Row) []state.Row         { return r }

func TestEndpointForUnspecifiedBindAndLifecycle(t *testing.T) {
	in := startIngest(t, "0.0.0.0:0")
	if !strings.HasPrefix(in.Endpoint(), "http://127.0.0.1:") {
		t.Fatalf("endpoint = %q", in.Endpoint())
	}
	if r := post(t, in, contentProtobuf, "", marshal(t, requestWith(tid(1), 1, "x"))); r.status != 200 {
		t.Fatalf("%+v", r)
	}
	if err := in.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := in.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := http.Post(in.Endpoint()+"/v1/traces", contentProtobuf, bytes.NewReader(nil)); err == nil {
		t.Fatal("the receiver still accepts connections after Close")
	}
	var _ core.Telemetry = in
}

func TestListenFailureAndContextCancellation(t *testing.T) {
	first := startIngest(t, "")
	addr := strings.TrimPrefix(first.Endpoint(), "http://")
	_, err := StartIngest(context.Background(), &spec.Environment{Spec: spec.EnvironmentSpec{Telemetry: spec.Telemetry{Ingest: &spec.Ingest{Listen: addr}}}})
	if errs.KindOf(err) != errs.KindUnavailable || !strings.Contains(err.Error(), addr) {
		t.Fatalf("err = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	tel, err := StartIngest(ctx, &spec.Environment{Spec: spec.EnvironmentSpec{Telemetry: spec.Telemetry{Ingest: &spec.Ingest{}}}})
	if err != nil {
		t.Fatal(err)
	}
	ep := tel.Endpoint()
	cancel()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := http.Post(ep+"/v1/traces", contentProtobuf, bytes.NewReader(nil)); err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the receiver outlived its context")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := tel.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentExporters(t *testing.T) {
	in := startIngest(t, "")
	const n = 8
	sinks := make([]*sink, n)
	for i := range sinks {
		sinks[i] = &sink{}
		defer in.Route(tid(byte(0xb0+i)).String(), fmt.Sprintf("s#%d", i), sinks[i], nil)()
	}
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tp := exporterProvider(t, in.Endpoint())
			for k := 0; k < 10; k++ {
				_, sp := tp.Tracer("a").Start(inTrace(tid(byte(0xb0+i)), trace.SpanID{1}), fmt.Sprintf("span-%d", k))
				sp.End()
			}
		}()
	}
	wg.Wait()
	for i, s := range sinks {
		ev := s.spans()
		if len(ev) != 10 {
			t.Fatalf("sink %d has %d spans", i, len(ev))
		}
		for k, e := range ev {
			if e.Span.Name != fmt.Sprintf("span-%d", k) || e.Session != fmt.Sprintf("s#%d", i) {
				t.Fatalf("sink %d event %d = %+v", i, k, e)
			}
		}
	}
}

// helpers

type httpResult struct {
	status int
	ctype  string
	body   []byte
}

func post(t *testing.T, in *Ingest, ctype, encoding string, body []byte) httpResult {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, in.Endpoint()+"/v1/traces", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if ctype != "" {
		req.Header.Set("Content-Type", ctype)
	}
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return httpResult{resp.StatusCode, mediaType(resp.Header.Get("Content-Type")), b}
}

func gz(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write(b)
	_ = w.Close()
	return buf.Bytes()
}

func marshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func span(id trace.TraceID, n byte, name string) *tracepb.Span {
	return &tracepb.Span{TraceId: id[:], SpanId: []byte{0, 0, 0, 0, 0, 0, 0, n}, Name: name, StartTimeUnixNano: 1, EndTimeUnixNano: 2}
}

func requestWith(id trace.TraceID, n byte, name string) *collector.ExportTraceServiceRequest {
	return &collector.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{span(id, n, name)}}}}}}
}

func kv(k string, v *commonpb.AnyValue) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: v}
}
func str(s string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
}
