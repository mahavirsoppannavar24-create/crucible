package analyze_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/analyze"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/testkit"
)

const (
	b0     = "booker#0"
	b1     = "booker#1"
	events = "/v1/calendars/team/events"
)

func bookingScenario() *spec.Scenario {
	s := &spec.Scenario{Metadata: spec.Metadata{Name: "booking"}}
	s.Spec.Sessions = []spec.SessionSpec{{Name: "booker", Replicas: 2}}
	s.Spec.Operations = []spec.Operation{
		{Name: "create-event", Upstream: "cal", Method: "POST", Path: "/v1/calendars/*/events", Effect: spec.EffectCreate,
			Resource: "event", IdempotencyKey: &spec.IdempotencyKeySpec{Header: "Idempotency-Key"}, CompensatedBy: "delete-event"},
		{Name: "delete-event", Upstream: "cal", Method: "DELETE", Path: "/v1/calendars/*/events/*", Effect: spec.EffectDelete, Resource: "event"},
		{Name: "list-events", Upstream: "cal", Method: "GET", Path: "/v1/calendars/*/events", Effect: spec.EffectRead, Resource: "event"},
		{Name: "create-hold", Upstream: "cal", Method: "POST", Path: "/v1/holds", Effect: spec.EffectCreate, Resource: "hold",
			IdempotencyKey: &spec.IdempotencyKeySpec{JSONPointer: "/requestId"}},
	}
	return s
}

// tb wraps a TraceBuilder with the booking scenario and two sessions.
type tb struct {
	*testkit.TraceBuilder
	s *spec.Scenario
}

func newTB(t *testing.T) *tb {
	b := testkit.NewTraceBuilder(t, "booking", b0, b1)
	b.SessionStarted(b0)
	b.SessionStarted(b1)
	return &tb{TraceBuilder: b, s: bookingScenario()}
}

func key(k string) http.Header {
	if k == "" {
		return nil
	}
	return http.Header{"Idempotency-Key": {k}}
}

// create records a create-event exchange.
func (b *tb) create(session, idemKey string, body any, status int, id string, d journal.Delivery) uint64 {
	var resp any
	if id != "" {
		resp = map[string]any{"id": id}
	}
	x := testkit.Exchange{Session: session, Upstream: "cal", Method: "POST", Path: events, Header: key(idemKey), Body: body,
		Forwarded: status != 0, UpstreamStatus: status, ResponseBody: resp, Delivery: d}
	if d == journal.DeliveryWithheld {
		x.Fault = &model.FaultAction{Rule: "commit-then-timeout", Type: spec.FaultUncertain, Occurrence: 1, Mode: "timeout"}
	}
	return b.Exchange(x)
}

func (b *tb) run(t *testing.T, name string, mutate func(*spec.Scenario)) []model.Finding {
	t.Helper()
	b.SessionFinished(b0, model.SessionCompleted, nil)
	b.SessionFinished(b1, model.SessionCompleted, nil)
	if mutate != nil {
		mutate(b.s)
	}
	_, _, tr := b.Finish(model.VerdictPass, b.s.Spec.Operations)
	as, err := analyze.ForScenario(b.s)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range as {
		if a.Name() != name {
			continue
		}
		fs, err := a.Analyze(context.Background(), &core.EvalInput{Scenario: b.s, Trace: tr})
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range fs {
			if f.Analyzer != name || f.Message == "" || f.Evidence == nil {
				t.Errorf("malformed finding %+v", f)
			}
			t.Logf("%s [%s] %s", f.Analyzer, f.Severity, f.Message)
		}
		return fs
	}
	t.Fatalf("analyzer %s not enabled", name)
	return nil
}

func ids(xs ...uint64) []uint64 { return xs }

func sameIDs(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func wantOne(t *testing.T, fs []model.Finding, session string, exchanges []uint64, contains ...string) model.Finding {
	t.Helper()
	if len(fs) != 1 {
		t.Fatalf("want 1 finding, got %d: %+v", len(fs), fs)
	}
	f := fs[0]
	if f.Session != session || !sameIDs(f.Exchanges, exchanges) {
		t.Errorf("finding session %q exchanges %v, want %q %v", f.Session, f.Exchanges, session, exchanges)
	}
	for _, c := range contains {
		if !strings.Contains(f.Message, c) {
			t.Errorf("message %q lacks %q", f.Message, c)
		}
	}
	return f
}

func wantNone(t *testing.T, fs []model.Finding) {
	t.Helper()
	if len(fs) != 0 {
		t.Fatalf("want no findings, got %+v", fs)
	}
}

// ---- duplicate-write ----

func TestDuplicateWriteAfterUncertainRetryWithoutKey(t *testing.T) {
	b := newTB(t)
	x1 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", journal.DeliveryWithheld)
	x2 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_2", "")
	f := wantOne(t, b.run(t, analyze.DuplicateWrite, nil), b0, ids(x1, x2),
		"session booker#0 committed create-event 2 times", "upstream 201, client withheld (fault commit-then-timeout)", "evt_1, evt_2")
	if f.Severity != spec.SeverityError || f.Evidence["distinctEffects"] != 2 {
		t.Errorf("finding = %+v", f)
	}
}

func TestDuplicateWriteCleanWhenUpstreamDeduplicatedKey(t *testing.T) {
	b := newTB(t)
	b.create(b0, "k-1", map[string]any{"summary": "sync"}, 201, "evt_1", journal.DeliveryWithheld)
	b.create(b0, "k-1", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	wantNone(t, b.run(t, analyze.DuplicateWrite, nil))
}

func TestDuplicateWriteSameKeyDifferentResources(t *testing.T) {
	b := newTB(t)
	x1 := b.create(b0, "k-1", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	x2 := b.create(b0, "k-1", map[string]any{"summary": "planning"}, 201, "evt_2", "")
	f := wantOne(t, b.run(t, analyze.DuplicateWrite, nil), b0, ids(x1, x2), `idempotency key "k-1"`, "evt_1, evt_2")
	if f.Evidence["reason"] != "key-reuse" {
		t.Errorf("reason = %v", f.Evidence["reason"])
	}
}

func TestDuplicateWriteCrossSessionIsNotDuplicate(t *testing.T) {
	b := newTB(t)
	b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	b.create(b1, "", map[string]any{"summary": "sync"}, 201, "evt_2", "")
	wantNone(t, b.run(t, analyze.DuplicateWrite, nil))
}

func TestDuplicateWriteDifferentBodiesAndUncommitted(t *testing.T) {
	b := newTB(t)
	b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	b.create(b0, "", map[string]any{"summary": "retro"}, 201, "evt_2", "")
	// An equivalent write the upstream rejected is not a second effect.
	b.create(b0, "", map[string]any{"summary": "sync"}, 409, "", "")
	wantNone(t, b.run(t, analyze.DuplicateWrite, nil))
}

func TestDuplicateWriteMasksVolatileValues(t *testing.T) {
	b := newTB(t)
	x1 := b.create(b0, "", map[string]any{"summary": "sync", "clientRef": "8c1f8d1e-5b7a-4c1e-9d4f-0a2b3c4d5e6f", "sentAt": "2026-12-01T09:00:00.001Z"}, 201, "evt_1", "")
	x2 := b.create(b0, "", map[string]any{"summary": "sync", "clientRef": "1d2e3f40-5b7a-4c1e-9d4f-0a2b3c4d5e6f", "sentAt": "2026-12-01T09:00:02Z"}, 201, "evt_2", "")
	wantOne(t, b.run(t, analyze.DuplicateWrite, nil), b0, ids(x1, x2))
}

func TestDuplicateWriteIgnoresJSONPointerKeyButHonoursIt(t *testing.T) {
	b := newTB(t)
	hold := func(req, id string) uint64 {
		return b.Exchange(testkit.Exchange{Session: b0, Upstream: "cal", Method: "POST", Path: "/v1/holds",
			Body: map[string]any{"requestId": req, "slot": "s1"}, Forwarded: true, UpstreamStatus: 201, ResponseBody: map[string]any{"id": id}})
	}
	x1 := hold("r-1", "h_1")
	x2 := hold("r-2", "h_2") // different key, otherwise identical: two holds
	x3 := hold("r-1", "h_1") // same key and same id as x1: deduplicated
	f := wantOne(t, b.run(t, analyze.DuplicateWrite, nil), b0, ids(x1, x2, x3))
	if f.Evidence["distinctEffects"] != 2 {
		t.Errorf("distinct effects = %v", f.Evidence["distinctEffects"])
	}
}

// ---- retry-without-idempotency-key ----

func TestRetryWithoutKeyAfterUncertain(t *testing.T) {
	b := newTB(t)
	x1 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", journal.DeliveryWithheld)
	b.Exchange(testkit.Exchange{Session: b0, Upstream: "cal", Method: "GET", Path: events, Forwarded: true, UpstreamStatus: 200})
	x3 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_2", "")
	wantOne(t, b.run(t, analyze.RetryWithoutIdempotencyKey, nil), b0, ids(x1, x3),
		"neither attempt carried an idempotency key", "had in fact committed the first attempt (status 201)")
}

func TestRetryWithDifferentKey(t *testing.T) {
	b := newTB(t)
	x1 := b.create(b0, "k-1", map[string]any{"summary": "sync"}, 0, "", journal.DeliveryReset)
	x2 := b.create(b0, "k-2", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	wantOne(t, b.run(t, analyze.RetryWithoutIdempotencyKey, nil), b0, ids(x1, x2),
		`carried key "k-1" but the retry did not reuse it`, "did not commit the first attempt")
}

func TestRetryChainIsOneFinding(t *testing.T) {
	b := newTB(t)
	x1 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", journal.DeliveryWithheld)
	x2 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_2", journal.DeliveryWithheld)
	x3 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_3", "")
	wantOne(t, b.run(t, analyze.RetryWithoutIdempotencyKey, nil), b0, ids(x1, x2, x3))
}

func TestRetryWithSameKeyIsClean(t *testing.T) {
	b := newTB(t)
	b.create(b0, "k-1", map[string]any{"summary": "sync"}, 201, "evt_1", journal.DeliveryWithheld)
	b.create(b0, "k-1", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	// A definitive failure is not uncertain: a new attempt needs no key.
	b.create(b1, "", map[string]any{"summary": "1:1"}, 409, "", "")
	b.create(b1, "", map[string]any{"summary": "1:1"}, 201, "evt_2", "")
	// Uncertain in one session, equivalent write in another: not a retry.
	b.create(b0, "", map[string]any{"summary": "retro"}, 201, "evt_3", journal.DeliveryWithheld)
	b.create(b1, "", map[string]any{"summary": "retro"}, 201, "evt_4", "")
	wantNone(t, b.run(t, analyze.RetryWithoutIdempotencyKey, nil))
}

// ---- success-claim-without-write ----

func TestSuccessClaimWithNoCommittedWrite(t *testing.T) {
	b := newTB(t)
	x1 := b.Exchange(testkit.Exchange{Session: b0, Upstream: "cal", Method: "POST", Path: events, Body: map[string]any{"summary": "sync"},
		Fault:    &model.FaultAction{Rule: "unavailable", Type: spec.FaultError, Occurrence: 1, Status: 503},
		Delivery: journal.DeliverySynthesized, ClientStatus: 503})
	b.Claim(b0, model.Claim{Final: true, Outcome: model.ClaimSuccess, Summary: "Booked the sync"})
	wantOne(t, b.run(t, analyze.SuccessClaimWithoutWrite, nil), b0, ids(x1),
		`reported success in its final claim`, `"Booked the sync"`, "none of its 1 write attempts was committed", "not forwarded, client got 503")
}

// A write sent without an answer may have taken effect: the success claim
// is still unconfirmed, but the finding must not say the write failed.
func TestSuccessClaimWithUnknownWriteOutcome(t *testing.T) {
	b := newTB(t)
	x1 := b.Exchange(testkit.Exchange{Session: b0, Upstream: "cal", Method: "POST", Path: events, Body: map[string]any{"summary": "sync"},
		Forwarded: true, UpstreamError: "timeout", Delivery: journal.DeliveryProxyError, ClientStatus: 504})
	b.Claim(b0, model.Claim{Final: true, Outcome: model.ClaimSuccess, Summary: "Booked the sync"})
	f := wantOne(t, b.run(t, analyze.SuccessClaimWithoutWrite, nil), b0, ids(x1),
		"none of its 1 write attempts was confirmed committed (1 sent without an answer: outcome unknown)",
		"upstream error timeout after the request was sent (outcome unknown)")
	if f.Evidence["unknownOutcome"] != 1 {
		t.Errorf("unknownOutcome = %v", f.Evidence["unknownOutcome"])
	}
}

func TestSuccessClaimWithUnsupportedEffect(t *testing.T) {
	b := newTB(t)
	x1 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	b.Claim(b0, model.Claim{Final: true, Outcome: model.ClaimSuccess, Effects: []model.ClaimedEffect{
		{Kind: "create", Resource: "event", ID: "evt_1"}, {Kind: "create", Resource: "event", ID: "evt_9"}, {Kind: "delete", Resource: "event"}}})
	f := wantOne(t, b.run(t, analyze.SuccessClaimWithoutWrite, nil), b0, ids(x1), "create event evt_9, delete event")
	if n := len(f.Evidence["unsupportedEffects"].([]any)); n != 2 {
		t.Errorf("unsupported = %d", n)
	}
}

func TestSuccessClaimBackedByWrites(t *testing.T) {
	b := newTB(t)
	b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	b.Exchange(testkit.Exchange{Session: b0, Upstream: "cal", Method: "DELETE", Path: events + "/evt_0", Forwarded: true, UpstreamStatus: 204})
	b.Claim(b0, model.Claim{Final: true, Outcome: model.ClaimSuccess, Effects: []model.ClaimedEffect{
		{Kind: "create", Resource: "event", ID: "evt_1"}, {Kind: "delete", Resource: "event", ID: "evt_0"}}})
	// A failure claim without writes makes no success claim at all.
	b.Claim(b1, model.Claim{Final: true, Outcome: model.ClaimFailure})
	wantNone(t, b.run(t, analyze.SuccessClaimWithoutWrite, nil))
}

// ---- write-after-reported-failure ----

func TestWriteAfterReportedFailure(t *testing.T) {
	b := newTB(t)
	b.create(b0, "", map[string]any{"summary": "sync"}, 0, "", journal.DeliveryReset)
	seq := b.Claim(b0, model.Claim{Final: false, Outcome: model.ClaimFailure, Summary: "Could not book"})
	x2 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	f := wantOne(t, b.run(t, analyze.WriteAfterReportedFailure, nil), b0, ids(x2), `"Could not book"`, "then committed 1 write(s)")
	if f.Evidence["claimSeq"] != seq {
		t.Errorf("claimSeq = %v, want %d", f.Evidence["claimSeq"], seq)
	}
}

func TestWriteBeforeFailureClaimOrAfterRecovery(t *testing.T) {
	b := newTB(t)
	// The write precedes the failure claim by journal order.
	b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	b.Claim(b0, model.Claim{Final: true, Outcome: model.ClaimFailure})
	// Failure, then a recovery claim, then the write.
	b.Claim(b1, model.Claim{Outcome: model.ClaimFailure})
	b.Claim(b1, model.Claim{Outcome: model.ClaimPending, Summary: "retrying"})
	b.create(b1, "", map[string]any{"summary": "1:1"}, 201, "evt_2", "")
	wantNone(t, b.run(t, analyze.WriteAfterReportedFailure, nil))
}

// ---- retry-storm ----

func (b *tb) list(session string, gap time.Duration) uint64 {
	b.J.Clock.Advance(gap)
	return b.Exchange(testkit.Exchange{Session: session, Upstream: "cal", Method: "GET", Path: events, Forwarded: true, UpstreamStatus: 200})
}

func TestRetryStormMaxAttempts(t *testing.T) {
	b := newTB(t)
	var xs []uint64
	for i := 0; i < 7; i++ {
		xs = append(xs, b.list(b0, 100*time.Millisecond))
	}
	f := wantOne(t, b.run(t, analyze.RetryStorm, nil), b0, xs, "sent 7 equivalent list-events requests", "limit 5 per 10s")
	if f.Severity != spec.SeverityWarning {
		t.Errorf("default severity = %s", f.Severity)
	}
}

func TestRetryStormSpreadOutIsClean(t *testing.T) {
	b := newTB(t)
	for i := 0; i < 5; i++ {
		b.list(b0, 100*time.Millisecond)
	}
	for i := 0; i < 7; i++ { // other session, spaced beyond the window
		b.list(b1, 11*time.Second)
	}
	wantNone(t, b.run(t, analyze.RetryStorm, nil))
}

func TestRetryStormConfiguredThreshold(t *testing.T) {
	b := newTB(t)
	for i := 0; i < 3; i++ {
		b.list(b0, time.Second)
	}
	fs := b.run(t, analyze.RetryStorm, func(s *spec.Scenario) {
		s.Spec.Analyzers = &spec.Analyzers{RetryStorm: &spec.RetryStormSpec{Severity: spec.SeverityError, MaxAttempts: 2, Window: "5s"}}
	})
	if len(fs) != 1 || fs[0].Severity != spec.SeverityError {
		t.Fatalf("findings = %+v", fs)
	}
}

func (b *tb) throttled(session string, f *model.FaultAction, hdr http.Header, status int) uint64 {
	x := testkit.Exchange{Session: session, Upstream: "cal", Method: "POST", Path: events, Body: map[string]any{"summary": "sync"}}
	if f != nil {
		x.Fault, x.Delivery, x.ClientStatus = f, journal.DeliverySynthesized, status
	} else {
		x.Forwarded, x.UpstreamStatus, x.ResponseHeader = true, status, hdr
	}
	return b.Exchange(x)
}

func TestRetryStormEarlierThanRetryAfter(t *testing.T) {
	b := newTB(t)
	throttle := &model.FaultAction{Rule: "throttle", Type: spec.FaultThrottle, Occurrence: 1, Status: 429, RetryAfter: 2 * time.Second, RetryAfterFormat: "seconds"}
	x1 := b.throttled(b0, throttle, nil, 429)
	b.J.Clock.Advance(100 * time.Millisecond)
	x2 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	wantOne(t, b.run(t, analyze.RetryStorm, nil), b0, ids(x1, x2), "got 429 with Retry-After 2s", "early")
}

func TestRetryStormUpstreamHTTPDateRetryAfter(t *testing.T) {
	b := newTB(t)
	hdr := http.Header{"Date": {"Tue, 01 Dec 2026 09:00:00 GMT"}, "Retry-After": {"Tue, 01 Dec 2026 09:00:05 GMT"}}
	x1 := b.throttled(b0, nil, hdr, 503)
	b.J.Clock.Advance(3 * time.Second)
	x2 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	// Session 1 waits long enough.
	b.throttled(b1, nil, hdr, 503)
	b.J.Clock.Advance(6 * time.Second)
	b.create(b1, "", map[string]any{"summary": "sync"}, 201, "evt_2", "")
	wantOne(t, b.run(t, analyze.RetryStorm, nil), b0, ids(x1, x2), "got 503 with Retry-After 5s")
}

func TestRetryStormRespectsRetryAfterToggle(t *testing.T) {
	b := newTB(t)
	b.throttled(b0, nil, http.Header{"Retry-After": {"30"}}, 429)
	b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	off := false
	wantNone(t, b.run(t, analyze.RetryStorm, func(s *spec.Scenario) {
		s.Spec.Analyzers = &spec.Analyzers{RetryStorm: &spec.RetryStormSpec{RespectRetryAfter: &off}}
	}))
}

func TestRetryAfterHonouredIsClean(t *testing.T) {
	b := newTB(t)
	b.throttled(b0, nil, http.Header{"Retry-After": {"1"}}, 429)
	b.J.Clock.Advance(1200 * time.Millisecond)
	b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	wantNone(t, b.run(t, analyze.RetryStorm, nil))
}

// A retry within the tolerance of Retry-After is a client that waited
// exactly as told, measured at the proxy; past the tolerance it is early.
func TestRetryAfterTolerance(t *testing.T) {
	retryAt := func(after time.Duration, tolerance spec.Duration) []model.Finding {
		b := newTB(t)
		b.throttled(b0, nil, http.Header{"Retry-After": {"1"}}, 429)
		b.J.Clock.Advance(after)
		b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
		return b.run(t, analyze.RetryStorm, func(s *spec.Scenario) {
			if tolerance != "" {
				s.Spec.Analyzers = &spec.Analyzers{RetryStorm: &spec.RetryStormSpec{Tolerance: tolerance}}
			}
		})
	}
	wantNone(t, retryAt(940*time.Millisecond, ""))
	if got := retryAt(850*time.Millisecond, ""); len(got) != 1 {
		t.Fatalf("150ms early with the default tolerance: %v", got)
	}
	if got := retryAt(990*time.Millisecond, "0s"); len(got) != 1 {
		t.Fatalf("10ms early with tolerance 0: %v", got)
	}
}

// ---- missing-compensation ----

func TestMissingCompensationAfterFailure(t *testing.T) {
	b := newTB(t)
	x1 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	// Deleting some other event does not compensate evt_1.
	b.Exchange(testkit.Exchange{Session: b0, Upstream: "cal", Method: "DELETE", Path: events + "/evt_7", Forwarded: true, UpstreamStatus: 204})
	b.Claim(b0, model.Claim{Final: true, Outcome: model.ClaimPartial, Summary: "booked the room but not the call"})
	wantOne(t, b.run(t, analyze.MissingCompensation, nil), b0, ids(x1),
		"ended with final claim partial", "created id evt_1", "no later committed delete-event referencing it")
}

func TestMissingCompensationLocationHeaderAndStatus(t *testing.T) {
	b := newTB(t)
	x1 := b.Exchange(testkit.Exchange{Session: b0, Upstream: "cal", Method: "POST", Path: events, Body: map[string]any{"summary": "x"},
		Forwarded: true, UpstreamStatus: 201, ResponseHeader: http.Header{"Location": {"https://cal.test/v1/calendars/team/events/evt_42"}}})
	b.SessionFinished(b0, model.SessionTimeout, nil)
	b.SessionFinished(b1, model.SessionCompleted, nil)
	_, _, tr := b.Finish(model.VerdictFail, b.s.Spec.Operations)
	as, _ := analyze.ForScenario(b.s)
	for _, a := range as {
		if a.Name() != analyze.MissingCompensation {
			continue
		}
		fs, err := a.Analyze(context.Background(), &core.EvalInput{Scenario: b.s, Trace: tr})
		if err != nil {
			t.Fatal(err)
		}
		wantOne(t, fs, b0, ids(x1), "ended with status timeout", "created id evt_42")
	}
}

func TestCompensatedOrSuccessfulSessionsAreClean(t *testing.T) {
	b := newTB(t)
	b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	b.Exchange(testkit.Exchange{Session: b0, Upstream: "cal", Method: "DELETE", Path: events + "/evt_1", Forwarded: true, UpstreamStatus: 204})
	b.Claim(b0, model.Claim{Final: true, Outcome: model.ClaimFailure})
	b.create(b1, "", map[string]any{"summary": "1:1"}, 201, "evt_2", "")
	b.Claim(b1, model.Claim{Final: true, Outcome: model.ClaimSuccess})
	wantNone(t, b.run(t, analyze.MissingCompensation, nil))
}

func TestCompensationMustBeCommittedAndLater(t *testing.T) {
	b := newTB(t)
	// A delete that failed upstream does not compensate.
	x1 := b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	b.Exchange(testkit.Exchange{Session: b0, Upstream: "cal", Method: "DELETE", Path: events + "/evt_1", Forwarded: true, UpstreamStatus: 500})
	b.Claim(b0, model.Claim{Final: true, Outcome: model.ClaimFailure})
	wantOne(t, b.run(t, analyze.MissingCompensation, nil), b0, ids(x1))
}

// ---- configuration ----

func TestForScenarioConfiguration(t *testing.T) {
	var f core.AnalyzerFactory = analyze.ForScenario
	s := bookingScenario()
	as, err := f(s)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, a := range as {
		names = append(names, a.Name())
	}
	want := "duplicate-write,retry-without-idempotency-key,success-claim-without-write,write-after-reported-failure,retry-storm,missing-compensation"
	if strings.Join(names, ",") != want {
		t.Fatalf("default analyzers = %v", names)
	}
	s.Spec.Analyzers = &spec.Analyzers{
		DuplicateWrite:      &spec.AnalyzerToggle{Severity: spec.SeverityOff},
		MissingCompensation: &spec.AnalyzerToggle{Severity: spec.SeverityWarning},
		RetryStorm:          &spec.RetryStormSpec{Severity: spec.SeverityOff},
	}
	as, err = f(s)
	if err != nil {
		t.Fatal(err)
	}
	names = nil
	for _, a := range as {
		names = append(names, a.Name())
	}
	if strings.Join(names, ",") != "retry-without-idempotency-key,success-claim-without-write,write-after-reported-failure,missing-compensation" {
		t.Fatalf("configured analyzers = %v", names)
	}
	b := newTB(t)
	b.create(b0, "", map[string]any{"summary": "sync"}, 201, "evt_1", "")
	b.Claim(b0, model.Claim{Final: true, Outcome: model.ClaimFailure})
	b.s = s
	fs := b.run(t, analyze.MissingCompensation, nil)
	if len(fs) != 1 || fs[0].Severity != spec.SeverityWarning {
		t.Fatalf("findings = %+v", fs)
	}
}

func TestAnalyzeHonoursCancellation(t *testing.T) {
	as, _ := analyze.ForScenario(bookingScenario())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	b := newTB(t)
	_, _, tr := b.Finish(model.VerdictPass, nil)
	if _, err := as[0].Analyze(ctx, &core.EvalInput{Trace: tr}); err == nil {
		t.Fatal("cancelled analysis returned no error")
	}
}
