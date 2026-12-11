package telemetry

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/seed"
)

// Span identity.
//
// Two of Crucible's spans have identifiers that are fixed before the span
// exists, because other processes must be able to address them:
//
//   - The session span. Its trace id and span id are derived from the session
//     seed (SessionTraceOf), and the W3C traceparent built from them is what the
//     agent receives (TRACEPARENT, the traceparent header of the HTTP target,
//     the plugin session object). The agent's own spans are therefore children
//     of the session span, and the trace id doubles as the routing key of span
//     ingest and of header attribution in the proxy. Deriving it from the seed
//     keeps the traceparent, and with it the journal, identical when a trial is
//     replayed.
//   - The run span. Its ids are derived from the run id (RunSpanContext), so a
//     trial executed by a distributed worker, which never sees the run span,
//     still joins the run's trace (StartTrial), and the process that owns the
//     run can emit the run span itself after the fact with a start timestamp.
//
// The SDK assigns ids through an IDGenerator. The generator installed by
// NewTracerProvider returns the ids carried in the context by StartSession and
// StartRunTrace for that one root span, and random ids otherwise. A provider
// that was not built by NewTracerProvider cannot honour fixed ids; with such a
// provider (including the global no-op provider when no exporter is
// configured), the session and run spans are not recorded, and the returned
// context carries the derived span context so that everything downstream
// (TraceParent, children started under it) sees the same identity either way.

// SessionTrace is the derived trace identity of one agent session.
type SessionTrace struct {
	TraceID trace.TraceID
	SpanID  trace.SpanID
}

// SessionTraceOf derives the trace identity of the session with seed
// sessionSeed. The labels are part of the recorded-run contract: a change
// alters the traceparent of every recorded session and is caught by a golden
// test. Neither id may be all zeros (W3C Trace Context), hence the
// substitutions, which a seed hits with probability 2^-64.
func SessionTraceOf(sessionSeed seed.Seed) SessionTrace {
	hi := uint64(seed.Derive(sessionSeed, "traceparent", "trace-id", "hi"))
	lo := uint64(seed.Derive(sessionSeed, "traceparent", "trace-id", "lo"))
	if hi == 0 && lo == 0 {
		lo = 1
	}
	sp := uint64(seed.Derive(sessionSeed, "traceparent", "parent-id"))
	if sp == 0 {
		sp = 1
	}
	var st SessionTrace
	binary.BigEndian.PutUint64(st.TraceID[:8], hi)
	binary.BigEndian.PutUint64(st.TraceID[8:], lo)
	binary.BigEndian.PutUint64(st.SpanID[:], sp)
	return st
}

// TraceParent is the W3C traceparent (version 00, sampled) handed to the
// agent. It is always marked sampled: the agent's spans are wanted in the
// trial journal whether or not Crucible's own span is exported.
func (s SessionTrace) TraceParent() string {
	return fmt.Sprintf("00-%s-%s-01", s.TraceID, s.SpanID)
}

// TraceIDHex is the lowercase hex trace id, the routing key of span ingest.
func (s SessionTrace) TraceIDHex() string { return s.TraceID.String() }

// SpanContext is the session span's context as seen by the agent.
func (s SessionTrace) SpanContext() trace.SpanContext {
	return trace.NewSpanContext(trace.SpanContextConfig{TraceID: s.TraceID, SpanID: s.SpanID, TraceFlags: trace.FlagsSampled})
}

// RunSpanContext is the derived span context of run's root span, marked
// remote: it is the parent of trial spans started in a process that does not
// hold the run span. Run ids are unique (timestamp plus random suffix), so
// unlike a seed they cannot make two runs share a trace.
func RunSpanContext(run ids.RunID) trace.SpanContext {
	sum := sha256.Sum256([]byte("crucible.run.trace\x00" + string(run)))
	var tid trace.TraceID
	var sid trace.SpanID
	copy(tid[:], sum[:16])
	copy(sid[:], sum[16:24])
	if !tid.IsValid() {
		tid[15] = 1
	}
	if !sid.IsValid() {
		sid[7] = 1
	}
	return trace.NewSpanContext(trace.SpanContextConfig{TraceID: tid, SpanID: sid, TraceFlags: trace.FlagsSampled, Remote: true})
}

// fixedIDsKey carries the ids the next root span must take.
type fixedIDsKey struct{}

type fixedIDs struct {
	tid trace.TraceID
	sid trace.SpanID
}

// idGenerator implements sdktrace.IDGenerator.
type idGenerator struct{}

var _ sdktrace.IDGenerator = idGenerator{}

// NewIDs returns the fixed ids from ctx when present. The SDK calls it only
// for root spans; every fixed-id span is started with trace.WithNewRoot.
func (idGenerator) NewIDs(ctx context.Context) (trace.TraceID, trace.SpanID) {
	if f, ok := ctx.Value(fixedIDsKey{}).(*fixedIDs); ok && f != nil {
		return f.tid, f.sid
	}
	var tid trace.TraceID
	var sid trace.SpanID
	for !tid.IsValid() {
		binary.BigEndian.PutUint64(tid[:8], rand.Uint64())
		binary.BigEndian.PutUint64(tid[8:], rand.Uint64())
	}
	for !sid.IsValid() {
		binary.BigEndian.PutUint64(sid[:], rand.Uint64())
	}
	return tid, sid
}

// NewSpanID returns a random span id. A child never takes a fixed id: two
// spans with the same id in one trace would corrupt the tree.
func (idGenerator) NewSpanID(context.Context, trace.TraceID) trace.SpanID {
	var sid trace.SpanID
	for !sid.IsValid() {
		binary.BigEndian.PutUint64(sid[:], rand.Uint64())
	}
	return sid
}

// fixedCapable records the providers built by NewTracerProvider, the only
// ones known to honour fixed ids.
var fixedCapable sync.Map // trace.TracerProvider -> struct{}

// NewTracerProvider builds an SDK tracer provider with Crucible's id
// generator. Setup uses it; tests that install their own provider must use it
// too, or session and run spans are not recorded.
func NewTracerProvider(opts ...sdktrace.TracerProviderOption) *sdktrace.TracerProvider {
	tp := sdktrace.NewTracerProvider(append(opts, sdktrace.WithIDGenerator(idGenerator{}))...)
	fixedCapable.Store(trace.TracerProvider(tp), struct{}{})
	return tp
}

func globalHonoursFixedIDs() bool {
	_, ok := fixedCapable.Load(otel.GetTracerProvider())
	return ok
}

// startFixed starts a root span with the given ids, or, when the global
// provider cannot honour them, returns a non-recording span carrying sc.
func startFixed(ctx context.Context, name string, sc trace.SpanContext, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	if !globalHonoursFixedIDs() {
		local := trace.NewSpanContext(trace.SpanContextConfig{TraceID: sc.TraceID(), SpanID: sc.SpanID(), TraceFlags: sc.TraceFlags()})
		nctx := trace.ContextWithSpanContext(ctx, local)
		return nctx, trace.SpanFromContext(nctx)
	}
	fctx := context.WithValue(ctx, fixedIDsKey{}, &fixedIDs{tid: sc.TraceID(), sid: sc.SpanID()})
	nctx, span := Tracer().Start(fctx, name, append(opts, trace.WithNewRoot())...)
	// Children must not inherit the request for fixed ids.
	return context.WithValue(nctx, fixedIDsKey{}, (*fixedIDs)(nil)), span
}

// StartRunTrace starts the root span of run, with the ids of
// RunSpanContext(run). Because the ids are known in advance, the owner of the
// run may start it once the run id exists and pass
// trace.WithTimestamp(run start) to place it correctly; trial spans started
// elsewhere attach to it either way.
func StartRunTrace(ctx context.Context, run ids.RunID, label string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	attrs := []attribute.KeyValue{attribute.String("crucible.run.id", string(run))}
	if label != "" {
		attrs = append(attrs, attribute.String("crucible.run.label", label))
	}
	return startFixed(ctx, "crucible.run", RunSpanContext(run), append(opts, trace.WithAttributes(attrs...))...)
}

// JoinRun returns ctx unchanged when it already carries a span, and
// otherwise ctx with run's root span as the remote parent.
func JoinRun(ctx context.Context, run ids.RunID) context.Context {
	if run == "" || trace.SpanContextFromContext(ctx).IsValid() {
		return ctx
	}
	return trace.ContextWithRemoteSpanContext(ctx, RunSpanContext(run))
}

// StartSession starts the span of one agent session with the ids of st, as
// a new root linked to the span in ctx (normally the trial span), which is
// linked back. The session cannot be an ordinary child: every session needs
// a trace id of its own, because that id is what routes the agent's spans to
// the trial journal and attributes its requests in the proxy.
func StartSession(ctx context.Context, st SessionTrace, key, name string, replica int) (context.Context, trace.Span) {
	parent := trace.SpanFromContext(ctx)
	opts := []trace.SpanStartOption{trace.WithAttributes(
		attribute.String("crucible.session", key),
		attribute.String("crucible.session.name", name),
		attribute.Int("crucible.session.replica", replica),
	)}
	if psc := parent.SpanContext(); psc.IsValid() {
		opts = append(opts, trace.WithLinks(trace.Link{SpanContext: psc, Attributes: []attribute.KeyValue{attribute.String("crucible.link", "trial")}}))
	}
	sctx, span := startFixed(ctx, "crucible.session", st.SpanContext(), opts...)
	parent.AddLink(trace.Link{SpanContext: st.SpanContext(), Attributes: []attribute.KeyValue{
		attribute.String("crucible.link", "session"), attribute.String("crucible.session", key),
	}})
	return sctx, span
}

// Trial phases. Each is a child span of the trial span named
// "crucible.trial.<phase>", so a slow trial shows where its time went.
const (
	PhaseSetup        = "setup"
	PhaseProbesBefore = "probes.before"
	PhaseSessions     = "sessions"
	PhaseQuiesce      = "quiesce"
	PhaseProbesAfter  = "probes.after"
	PhaseEvaluate     = "evaluate"
	PhaseTeardown     = "teardown"
)

// StartPhase starts the span of one phase of the trial in ctx.
func StartPhase(ctx context.Context, phase string) (context.Context, trace.Span) {
	return Tracer().Start(ctx, "crucible.trial."+phase, trace.WithAttributes(attribute.String("crucible.phase", phase)))
}

// StartOp starts the span of a coordinator or worker operation (lease,
// heartbeat, complete, reap, cancel). With a run, the span joins the run's
// trace unless ctx already carries a span.
func StartOp(ctx context.Context, name string, run ids.RunID, attrs map[string]string) (context.Context, trace.Span) {
	return Tracer().Start(JoinRun(ctx, run), name, trace.WithAttributes(mapAttrs(run, attrs)...))
}

func mapAttrs(run ids.RunID, m map[string]string) []attribute.KeyValue {
	out := make([]attribute.KeyValue, 0, len(m)+1)
	if run != "" {
		out = append(out, attribute.String("crucible.run.id", string(run)))
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out = append(out, attribute.String(k, m[k]))
	}
	return out
}

// Spans adapts the span helpers to a component interface with plain types
// (no OpenTelemetry types cross it), for packages that may not import this
// one and receive their tracer through core.Components. Every method returns
// the context of the new span and a function that ends it, recording err as
// the span status and attrs as string attributes; the function is never nil
// and is safe to call once.
type Spans struct{}

// StartTrial starts the span of one trial attempt; without a span in ctx it
// joins the trace of run.
func (Spans) StartTrial(ctx context.Context, run ids.RunID, scenario string, index, attempt int) (context.Context, func(err error, attrs map[string]string)) {
	ctx, sp := StartTrial(JoinRun(ctx, run), scenario, index, attempt)
	if run != "" {
		sp.SetAttributes(attribute.String("crucible.run.id", string(run)))
	}
	return ctx, ender(sp)
}

// StartPhase starts a phase span (Phase* constants).
func (Spans) StartPhase(ctx context.Context, phase string) (context.Context, func(err error, attrs map[string]string)) {
	ctx, sp := StartPhase(ctx, phase)
	return ctx, ender(sp)
}

// SessionTrace returns the traceparent and routing trace id of the session
// with seed sessionSeed.
func (Spans) SessionTrace(sessionSeed seed.Seed) (traceParent, traceID string) {
	st := SessionTraceOf(sessionSeed)
	return st.TraceParent(), st.TraceIDHex()
}

// StartSession starts the session span whose identity SessionTrace returns.
func (Spans) StartSession(ctx context.Context, sessionSeed seed.Seed, key, name string, replica int) (context.Context, func(err error, attrs map[string]string)) {
	ctx, sp := StartSession(ctx, SessionTraceOf(sessionSeed), key, name, replica)
	return ctx, ender(sp)
}

// StartOp starts a coordinator or worker operation span.
func (Spans) StartOp(ctx context.Context, name string, run ids.RunID, attrs map[string]string) (context.Context, func(err error, attrs map[string]string)) {
	ctx, sp := StartOp(ctx, name, run, attrs)
	return ctx, ender(sp)
}

// StartRun starts the run span (see StartRunTrace); started is the run's
// start time, or zero for now.
func (Spans) StartRun(ctx context.Context, run ids.RunID, label string, started time.Time) (context.Context, func(err error, attrs map[string]string)) {
	var opts []trace.SpanStartOption
	if !started.IsZero() {
		opts = append(opts, trace.WithTimestamp(started))
	}
	ctx, sp := StartRunTrace(ctx, run, label, opts...)
	return ctx, ender(sp)
}

func ender(sp trace.Span) func(error, map[string]string) {
	var once sync.Once
	return func(err error, attrs map[string]string) {
		once.Do(func() {
			if len(attrs) > 0 {
				sp.SetAttributes(mapAttrs("", attrs)...)
			}
			End(sp, err)
		})
	}
}
