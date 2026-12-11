package telemetry

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/seed"
)

const testRun = ids.RunID("20261210T161900Z-7f3a9c21")

// recorder installs a fixed-id capable provider that records every ended span.
func recorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	resetOTel(t)
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	return rec
}

func ended(rec *tracetest.SpanRecorder, name string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Name() == name {
			out = append(out, s)
		}
	}
	return out
}

// The derivation is the one recorded runs carry in session.started events;
// the pinned value is the same one the runner's golden test pins.
func TestSessionTraceGolden(t *testing.T) {
	st := SessionTraceOf(seed.Seed(1))
	const want = "00-e246183fb64b7519e9d796cd712f3d5d-b2247f141703552a-01"
	if got := st.TraceParent(); got != want {
		t.Fatalf("session traceparent derivation changed: %s, pinned %s", got, want)
	}
	if st.TraceIDHex() != "e246183fb64b7519e9d796cd712f3d5d" {
		t.Fatalf("trace id = %s", st.TraceIDHex())
	}
	tp, id := Spans{}.SessionTrace(seed.Seed(1))
	if tp != want || id != st.TraceIDHex() {
		t.Fatalf("Spans.SessionTrace = %s %s", tp, id)
	}
	if SessionTraceOf(seed.Seed(2)) == st {
		t.Fatal("different seeds must give different traces")
	}
}

// The claim the package makes: an agent that continues the traceparent it is
// handed produces spans whose parent is Crucible's exported session span, in
// the same trace. Crucible exports to one receiver (the team's backend), the
// agent to another (the trial's ingest), both with the real OTLP exporter.
func TestAgentSpansAreChildrenOfTheExportedSessionSpan(t *testing.T) {
	resetOTel(t)
	backend := startIngest(t, "")
	t.Setenv(envEndpoint, backend.Endpoint())
	shutdown, err := Setup(context.Background(), "v")
	if err != nil {
		t.Fatal(err)
	}
	sessionSeed := seed.Session(seed.Trial(42, "booking", 0), "booker#0")
	st := SessionTraceOf(sessionSeed)
	crucibleSide := &sink{}
	defer backend.Route(st.TraceIDHex(), "", crucibleSide, nil)()

	ctx, endTrial := Spans{}.StartTrial(context.Background(), testRun, "booking", 0, 1)
	sctx, endSession := Spans{}.StartSession(ctx, sessionSeed, "booker#0", "booker", 0)
	handed, _ := Spans{}.SessionTrace(sessionSeed)
	if TraceParent(sctx) != handed {
		t.Fatalf("the context of the session span (%s) is not what the agent receives (%s)", TraceParent(sctx), handed)
	}

	// The agent, in its own process with its own SDK.
	trialIngest := startIngest(t, "")
	agentSide := &sink{}
	defer trialIngest.Route(st.TraceIDHex(), "booker#0", agentSide, nil)()
	agent := exporterProvider(t, trialIngest.Endpoint())
	actx := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": handed})
	_, call := agent.Tracer("agent").Start(actx, "llm.call")
	call.End()

	endSession(nil, map[string]string{"crucible.session.status": "completed"})
	endTrial(nil, map[string]string{"crucible.trial.verdict": "pass"})
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	cs := crucibleSide.spans()
	if len(cs) != 1 || cs[0].Span.Name != "crucible.session" {
		t.Fatalf("Crucible exported %+v to the session trace, want the session span", cs)
	}
	session := cs[0].Span
	if session.SpanID != st.SpanID.String() || session.Attributes["crucible.session.status"] != "completed" {
		t.Fatalf("session span = %+v", session)
	}
	as := agentSide.spans()
	if len(as) != 1 {
		t.Fatalf("agent spans = %+v", as)
	}
	if call := as[0].Span; call.TraceID != session.TraceID || call.ParentSpanID != session.SpanID {
		t.Fatalf("agent span %s/%s (parent %s) is not a child of the session span %s/%s",
			call.TraceID, call.SpanID, call.ParentSpanID, session.TraceID, session.SpanID)
	}
}

func TestSessionSpanLinksToItsTrial(t *testing.T) {
	rec := recorder(t)
	st := SessionTraceOf(9)
	ctx, trial := StartTrial(context.Background(), "s", 1, 1)
	sctx, sess := StartSession(ctx, st, "a#0", "a", 0)
	_, child := StartPhase(sctx, "inner")
	child.End()
	// A root started from the session context must not reuse the fixed ids.
	_, root := Tracer().Start(sctx, "unrelated", trace.WithNewRoot())
	root.End()
	sess.End()
	trial.End()

	s := ended(rec, "crucible.session")
	if len(s) != 1 {
		t.Fatalf("session spans = %d", len(s))
	}
	if s[0].SpanContext().TraceID() != st.TraceID || s[0].SpanContext().SpanID() != st.SpanID || s[0].Parent().IsValid() {
		t.Fatalf("session span %v (parent %v), want root %s/%s", s[0].SpanContext(), s[0].Parent(), st.TraceID, st.SpanID)
	}
	tr := ended(rec, "crucible.trial")[0]
	if l := s[0].Links(); len(l) != 1 || l[0].SpanContext.SpanID() != tr.SpanContext().SpanID() {
		t.Fatalf("session links = %+v, want the trial span", l)
	}
	if l := tr.Links(); len(l) != 1 || l[0].SpanContext.SpanID() != st.SpanID || l[0].SpanContext.TraceID() != st.TraceID {
		t.Fatalf("trial links = %+v, want the session span", l)
	}
	in := ended(rec, "crucible.trial.inner")[0]
	if in.SpanContext().TraceID() != st.TraceID || in.Parent().SpanID() != st.SpanID || in.SpanContext().SpanID() == st.SpanID {
		t.Fatalf("child of the session: %v parent %v", in.SpanContext(), in.Parent())
	}
	un := ended(rec, "unrelated")[0]
	if un.SpanContext().TraceID() == st.TraceID || un.SpanContext().SpanID() == st.SpanID {
		t.Fatal("the fixed ids leaked to a later root span")
	}
}

// Replaying a trial starts the session span with the same identity.
func TestSessionSpanIdentityIsStableAcrossTrials(t *testing.T) {
	rec := recorder(t)
	for range 2 {
		_, sp := Spans{}.StartSession(context.Background(), 77, "a#0", "a", 0)
		sp(nil, nil)
	}
	s := ended(rec, "crucible.session")
	if len(s) != 2 || s[0].SpanContext().SpanID() != s[1].SpanContext().SpanID() || s[0].SpanContext().TraceID() != s[1].SpanContext().TraceID() {
		t.Fatalf("session spans = %v", s)
	}
}

// Without a provider that honours fixed ids nothing is recorded for the
// session, but its context still carries the derived identity, so the
// traceparent handed to the agent does not depend on whether Crucible exports.
func TestSessionIdentityWithoutAFixedIDProvider(t *testing.T) {
	st := SessionTraceOf(5)
	resetOTel(t) // no-op
	ctx, sp := StartSession(context.Background(), st, "a#0", "a", 0)
	if sp.IsRecording() || TraceParent(ctx) != st.TraceParent() {
		t.Fatalf("no-op: recording=%v traceparent=%q", sp.IsRecording(), TraceParent(ctx))
	}

	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))) // not NewTracerProvider
	ctx, sp = StartSession(context.Background(), st, "a#0", "a", 0)
	sp.End()
	if TraceParent(ctx) != st.TraceParent() || len(rec.Ended()) != 0 {
		t.Fatalf("foreign provider: traceparent=%q spans=%d", TraceParent(ctx), len(rec.Ended()))
	}
	_, rs := StartRunTrace(context.Background(), testRun, "")
	rs.End()
	if len(rec.Ended()) != 0 {
		t.Fatal("a run span with random ids was recorded")
	}
}

// A worker never holds the run span; its trial span still lands in the run's
// trace, under the span the run's owner emits later with the same ids.
func TestTrialsJoinTheRunTraceAcrossProcesses(t *testing.T) {
	rec := recorder(t)
	rsc := RunSpanContext(testRun)
	if !rsc.IsValid() || !rsc.IsRemote() || !rsc.IsSampled() || RunSpanContext("other").Equal(rsc) {
		t.Fatalf("run span context = %v", rsc)
	}

	// Worker side: no span in ctx.
	tctx, endTrial := Spans{}.StartTrial(context.Background(), testRun, "booking", 4, 2)
	pctx, endSetup := Spans{}.StartPhase(tctx, PhaseSetup)
	endSetup(errors.New("setup step failed"), nil)
	endSetup(nil, nil) // second call is ignored
	_ = pctx
	endTrial(nil, map[string]string{"crucible.trial.verdict": "error"})

	// Coordinator side.
	_, endReap := Spans{}.StartOp(context.Background(), "crucible.coordinator.reap", testRun, map[string]string{"crucible.trial.key": "k"})
	endReap(nil, nil)

	// The run's owner, afterwards.
	started := time.Now().Add(-time.Minute)
	_, endRun := Spans{}.StartRun(context.Background(), testRun, "nightly", started)
	endRun(nil, nil)

	run := ended(rec, "crucible.run")[0]
	if run.SpanContext().TraceID() != rsc.TraceID() || run.SpanContext().SpanID() != rsc.SpanID() || !run.StartTime().Equal(started) {
		t.Fatalf("run span %v at %v", run.SpanContext(), run.StartTime())
	}
	tr := ended(rec, "crucible.trial")[0]
	if tr.SpanContext().TraceID() != rsc.TraceID() || tr.Parent().SpanID() != rsc.SpanID() {
		t.Fatalf("trial span %v parent %v is not under the run span", tr.SpanContext(), tr.Parent())
	}
	attrs := map[string]any{}
	for _, a := range tr.Attributes() {
		attrs[string(a.Key)] = a.Value.AsInterface()
	}
	if attrs["crucible.run.id"] != string(testRun) || attrs["crucible.trial.attempt"] != int64(2) || attrs["crucible.trial.verdict"] != "error" {
		t.Fatalf("trial attributes = %v", attrs)
	}
	setup := ended(rec, "crucible.trial.setup")
	if len(setup) != 1 || setup[0].Parent().SpanID() != tr.SpanContext().SpanID() || setup[0].Status().Code != codes.Error {
		t.Fatalf("setup span = %+v", setup)
	}
	reap := ended(rec, "crucible.coordinator.reap")[0]
	if reap.SpanContext().TraceID() != rsc.TraceID() || reap.Parent().SpanID() != rsc.SpanID() {
		t.Fatalf("reap span %v parent %v", reap.SpanContext(), reap.Parent())
	}

	// With a span already in ctx (the local runner under the run span), the
	// trial is its child and JoinRun changes nothing.
	ctx, local := Tracer().Start(context.Background(), "local-run")
	if JoinRun(ctx, testRun) != ctx {
		t.Fatal("JoinRun replaced an existing parent")
	}
	_, endLocal := Spans{}.StartTrial(ctx, testRun, "booking", 0, 1)
	endLocal(nil, nil)
	local.End()
	trials := ended(rec, "crucible.trial")
	if last := trials[len(trials)-1]; last.Parent().SpanID() != local.SpanContext().SpanID() {
		t.Fatalf("local trial parent = %v", last.Parent())
	}
}
