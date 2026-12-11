package telemetry

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/seed"
)

// resetOTel restores the global no-op provider after a test that installed
// one. Tests in this file do not run in parallel.
func resetOTel(t *testing.T) {
	t.Helper()
	for _, k := range []string{envEndpoint, envTracesEndpoint, envProtocol, envTracesProtocol, envSDKDisabled, envTracesExporter, "OTEL_SERVICE_NAME", "OTEL_RESOURCE_ATTRIBUTES"} {
		t.Setenv(k, "")
	}
	otel.SetTracerProvider(noop.NewTracerProvider())
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })
}

func isSDK(tp trace.TracerProvider) bool {
	_, ok := tp.(*sdktrace.TracerProvider)
	return ok
}

func TestSetupWithoutEndpointLeavesTheNoopProvider(t *testing.T) {
	resetOTel(t)
	shutdown, err := Setup(context.Background(), "v0.0.1")
	if err != nil || shutdown == nil {
		t.Fatalf("shutdown=%v err=%v", shutdown != nil, err)
	}
	if isSDK(otel.GetTracerProvider()) {
		t.Fatal("an SDK provider was installed without an endpoint")
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The helpers work and produce non-recording spans.
	ctx, sp := StartRun(context.Background(), "r1")
	if sp.IsRecording() || TraceParent(ctx) != "" {
		t.Fatal("no-op spans must not record or yield a traceparent")
	}
	End(sp, errors.New("ignored"))
}

func TestSetupDisabledByEnvironment(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"sdk disabled":    {envSDKDisabled: "true", envEndpoint: "http://127.0.0.1:1"},
		"exporter none":   {envTracesExporter: "none", envEndpoint: "http://127.0.0.1:1"},
		"empty endpoint":  {envEndpoint: "  "},
		"disabled, mixed": {envSDKDisabled: "TRUE", envTracesEndpoint: "http://127.0.0.1:1/v1/traces"},
	} {
		t.Run(name, func(t *testing.T) {
			resetOTel(t)
			for k, v := range env {
				t.Setenv(k, v)
			}
			shutdown, err := Setup(context.Background(), "v")
			if err != nil || isSDK(otel.GetTracerProvider()) {
				t.Fatalf("err=%v sdk=%v", err, isSDK(otel.GetTracerProvider()))
			}
			_ = shutdown(context.Background())
		})
	}
}

func TestSetupRejectsUnsupportedProtocols(t *testing.T) {
	for _, p := range []string{"grpc", "http/json"} {
		resetOTel(t)
		t.Setenv(envEndpoint, "http://127.0.0.1:1")
		t.Setenv(envProtocol, p)
		shutdown, err := Setup(context.Background(), "v")
		if errs.KindOf(err) != errs.KindConfig || !strings.Contains(err.Error(), p) {
			t.Fatalf("protocol %s: %v", p, err)
		}
		if shutdown == nil || isSDK(otel.GetTracerProvider()) {
			t.Fatal("a failed setup must leave the no-op provider and a usable shutdown")
		}
	}
	resetOTel(t)
	t.Setenv(envEndpoint, "http://127.0.0.1:1")
	t.Setenv(envTracesProtocol, "grpc") // the traces-specific variable wins
	t.Setenv(envProtocol, "http/protobuf")
	if _, err := Setup(context.Background(), "v"); err == nil {
		t.Fatal("the traces-specific protocol must be honoured")
	}
}

func TestSetupExportsCrucibleSpansToTheEndpoint(t *testing.T) {
	resetOTel(t)
	in := startIngest(t, "")
	t.Setenv(envEndpoint, in.Endpoint())
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment=ci,service.version=overridden")
	shutdown, err := Setup(context.Background(), "v1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	if !isSDK(otel.GetTracerProvider()) {
		t.Fatal("no SDK provider was installed")
	}

	ctx, run := StartRun(context.Background(), "20261210T161900Z-7f3a9c21")
	ctx, scen := StartScenario(ctx, "booking")
	ctx, tr := StartTrial(ctx, "booking", 3, 1)
	st := SessionTraceOf(seed.Seed(1))
	sctx, sess := StartSession(ctx, st, "booker#0", "booker", 0)
	if tp := TraceParent(sctx); tp != st.TraceParent() {
		t.Fatalf("traceparent of the session span = %q, want the derived %q", tp, st.TraceParent())
	}
	id := run.SpanContext().TraceID()
	if tr.SpanContext().TraceID() != id {
		t.Fatal("run, scenario and trial spans share a trace")
	}
	s := &sink{}
	defer in.Route(id.String(), "", s, nil)()
	ss := &sink{}
	defer in.Route(st.TraceIDHex(), "booker#0", ss, nil)()

	End(sess, nil)
	End(tr, errors.New("trial blew up"))
	End(scen, nil)
	End(run, nil)
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("second shutdown: %v", err)
	}

	byName := map[string]int{}
	ev := s.spans()
	for i, e := range ev {
		byName[e.Span.Name] = i
	}
	if len(ev) != 3 {
		t.Fatalf("exported spans in the run trace = %d, want 3", len(ev))
	}
	sv := ss.spans()
	if len(sv) != 1 {
		t.Fatalf("exported spans in the session trace = %d, want 1", len(sv))
	}
	sp := sv[0].Span
	if sp.Name != "crucible.session" || sp.SpanID != st.SpanID.String() || sp.ParentSpanID != "" ||
		sp.Attributes["crucible.session"] != "booker#0" || sp.Attributes["crucible.session.name"] != "booker" || sp.Attributes["crucible.session.replica"] != int64(0) {
		t.Fatalf("session span = %+v", sp)
	}
	trial := ev[byName["crucible.trial"]].Span
	if trial.StatusCode != 2 || trial.StatusMsg != "trial blew up" || trial.Attributes["crucible.trial.index"] != int64(3) || trial.Attributes["crucible.trial.attempt"] != int64(1) {
		t.Fatalf("trial span = %+v", trial)
	}
	root := ev[byName["crucible.run"]].Span
	if root.Attributes["crucible.run"] != "20261210T161900Z-7f3a9c21" || root.ParentSpanID != "" {
		t.Fatalf("run span = %+v", root)
	}
	if root.Resource["service.name"] != "crucible" || root.Resource["deployment.environment"] != "ci" || root.Resource["service.version"] != "overridden" {
		t.Fatalf("resource = %#v (the environment must override the defaults)", root.Resource)
	}
}

func TestSetupServiceVersionDefaultAndServiceNameOverride(t *testing.T) {
	resetOTel(t)
	in := startIngest(t, "")
	t.Setenv(envTracesEndpoint, in.Endpoint()+"/v1/traces")
	t.Setenv("OTEL_SERVICE_NAME", "crucible-ci")
	shutdown, err := Setup(context.Background(), "v9.9.9")
	if err != nil {
		t.Fatal(err)
	}
	_, run := StartRun(context.Background(), "r")
	s := &sink{}
	defer in.Route(run.SpanContext().TraceID().String(), "", s, nil)()
	End(run, nil)
	_ = shutdown(context.Background())
	ev := s.spans()
	if len(ev) != 1 || ev[0].Span.Resource["service.name"] != "crucible-ci" || ev[0].Span.Resource["service.version"] != "v9.9.9" {
		t.Fatalf("spans = %+v", ev)
	}
}

func TestSpanHelpersRecordStatus(t *testing.T) {
	resetOTel(t)
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	_, sp := StartTrial(context.Background(), "s", 0, 2)
	End(sp, errors.New("boom"))
	_, ok := StartSession(context.Background(), SessionTraceOf(7), "a#0", "a", 0)
	ok.End()
	got := rec.Ended()
	if len(got) != 2 || got[0].Status().Code != codes.Error || got[0].Status().Description != "boom" || len(got[0].Events()) != 1 {
		t.Fatalf("recorded = %+v", got)
	}
	if got[1].Status().Code != codes.Unset {
		t.Fatalf("a span ended without an error is unset: %v", got[1].Status())
	}
	if Tracer() == nil {
		t.Fatal("no tracer")
	}
}
