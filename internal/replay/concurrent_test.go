package replay

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/testkit"
)

// overlapBuilder journals exchanges whose requests and responses interleave,
// the way the proxy records a session that has several requests to one
// upstream outstanding at once.
type overlapBuilder struct {
	t    *testing.T
	b    *testkit.TraceBuilder
	next uint64
	seqs map[string]int
}

func newOverlap(t *testing.T, sessions ...string) *overlapBuilder {
	return &overlapBuilder{t: t, b: testkit.NewTraceBuilder(t, "replay-test", sessions...), next: 1000, seqs: map[string]int{}}
}

// request journals an http.request and returns its exchange id.
func (o *overlapBuilder) request(session, upstream, method, path string, body any) uint64 {
	o.next++
	k := session + "@" + upstream
	seq := o.seqs[k]
	o.seqs[k] = seq + 1
	var b *journal.Body
	if body != nil {
		b = o.b.JSON(body)
	}
	appendRaw(o.t, o.b, journal.Event{Kind: journal.KindHTTPRequest, Session: session, Upstream: upstream, Exchange: o.next,
		Request: &journal.HTTPRequest{Method: method, Path: path, Body: b, SessionSeq: seq}})
	return o.next
}

// respond journals the http.response of exchange id.
func (o *overlapBuilder) respond(session, upstream string, id uint64, status int, body any) {
	appendRaw(o.t, o.b, journal.Event{Kind: journal.KindHTTPResponse, Session: session, Upstream: upstream, Exchange: id,
		Response: &journal.HTTPResponse{Forwarded: true, UpstreamStatus: status, UpstreamBody: o.b.JSON(body),
			Delivery: journal.DeliveryDelivered, ClientStatus: status}})
}

func (o *overlapBuilder) recording() *core.Recording { return recording(o.t, o.b, core.PacingFast) }

// A session issued GET /a and GET /b concurrently, then GET /c after both
// answers. The replayed agent issues /b first: its arrival order (and hence
// its SessionSeq numbering) differs from the recording, which is not a
// divergence. Each request is answered with its own recorded response.
func TestConcurrentRequestsInOneStreamReplayInEitherOrder(t *testing.T) {
	o := newOverlap(t, "agent#0")
	a := o.request("agent#0", "svc", "GET", "/a", nil)
	b := o.request("agent#0", "svc", "GET", "/b", nil)
	o.respond("agent#0", "svc", b, 200, map[string]any{"from": "b"})
	o.respond("agent#0", "svc", a, 200, map[string]any{"from": "a"})
	c := o.request("agent#0", "svc", "GET", "/c", nil)
	o.respond("agent#0", "svc", c, 200, map[string]any{"from": "c"})
	rec := o.recording()

	for _, order := range [][]string{{"/a", "/b", "/c"}, {"/b", "/a", "/c"}} {
		lt := newLive(nil, nil)
		r := lt.replayer(t, rec)
		for seq, path := range order {
			_, status, _, body, err := roundTrip(t, r, live("agent#0", "svc", seq, "GET", path, nil, nil))
			if err != nil {
				t.Fatalf("order %v: %s: %v", order, path, err)
			}
			if want := `{"from":"` + strings.TrimPrefix(path, "/") + `"}`; status != 200 || string(body) != want {
				t.Fatalf("order %v: %s answered %d %s, want %s", order, path, status, body, want)
			}
		}
		if divs, err := r.Finish(context.Background()); err != nil || len(divs) != 0 || len(lt.divergenceEvents()) != 0 {
			t.Fatalf("order %v: divergences %+v err %v", order, divs, err)
		}
	}
}

// The recording's happens-before order is still enforced: /c was issued only
// after /a and /b were answered, so a /c that overtakes /b diverges, and a
// sequential recording does not admit reordering.
func TestHappensBeforeIsEnforcedWithinAStream(t *testing.T) {
	o := newOverlap(t, "agent#0")
	a := o.request("agent#0", "svc", "GET", "/a", nil)
	b := o.request("agent#0", "svc", "GET", "/b", nil)
	o.respond("agent#0", "svc", a, 200, map[string]any{"from": "a"})
	o.respond("agent#0", "svc", b, 200, map[string]any{"from": "b"})
	c := o.request("agent#0", "svc", "GET", "/c", nil)
	o.respond("agent#0", "svc", c, 200, map[string]any{"from": "c"})
	rec := o.recording()

	lt := newLive(nil, nil)
	r := lt.replayer(t, rec)
	if _, _, _, _, err := roundTrip(t, r, live("agent#0", "svc", 0, "GET", "/a", nil, nil)); err != nil {
		t.Fatal(err)
	}
	_, _, _, _, err := roundTrip(t, r, live("agent#0", "svc", 1, "GET", "/c", nil, nil))
	if !errs.Is(err, errs.KindDivergence) {
		t.Fatalf("/c before /b: err = %v, want divergence", err)
	}
	evs := lt.divergenceEvents()
	if len(evs) != 1 || evs[0].Divergence.Kind != journal.DivergenceUnexpected {
		t.Fatalf("divergences = %+v", evs)
	}
}

// Concurrent requests with identical content are matched in recorded order,
// so each gets the recorded response of its own position.
func TestIdenticalConcurrentRequestsMatchInRecordedOrder(t *testing.T) {
	o := newOverlap(t, "agent#0")
	first := o.request("agent#0", "svc", "POST", "/v1/items", map[string]any{"n": 1})
	second := o.request("agent#0", "svc", "POST", "/v1/items", map[string]any{"n": 1})
	o.respond("agent#0", "svc", second, 409, map[string]any{"error": "duplicate"})
	o.respond("agent#0", "svc", first, 201, map[string]any{"id": "it_1"})
	lt := newLive(nil, nil)
	r := lt.replayer(t, o.recording())
	for seq, want := range []int{201, 409} {
		_, status, _, _, err := roundTrip(t, r, live("agent#0", "svc", seq, "POST", "/v1/items", nil, map[string]any{"n": 1}))
		if err != nil || status != want {
			t.Fatalf("request %d: status %d err %v, want %d", seq, status, err, want)
		}
	}
}

// Overlapping requests whose recorded volatile values conflict with an
// earlier binding are reported as alias conflicts, not unexpected requests.
func TestAliasConflictAmongConcurrentCandidates(t *testing.T) {
	o := newOverlap(t, "agent#0")
	create := o.request("agent#0", "svc", "POST", "/v1/events", map[string]any{"id": uuidA})
	o.respond("agent#0", "svc", create, 201, map[string]any{"id": uuidA})
	x := o.request("agent#0", "svc", "GET", "/v1/events/"+uuidA, nil)
	y := o.request("agent#0", "svc", "GET", "/v1/other", nil)
	o.respond("agent#0", "svc", x, 200, map[string]any{})
	o.respond("agent#0", "svc", y, 200, map[string]any{})
	lt := newLive(nil, nil)
	r := lt.replayer(t, o.recording())
	if _, _, _, _, err := roundTrip(t, r, live("agent#0", "svc", 0, "POST", "/v1/events", nil, map[string]any{"id": uuidB})); err != nil {
		t.Fatal(err)
	}
	// uuidA is bound to uuidB; the agent asks for uuidC.
	_, _, _, _, err := roundTrip(t, r, live("agent#0", "svc", 1, "GET", "/v1/events/"+uuidC, nil, nil))
	if !errs.Is(err, errs.KindDivergence) {
		t.Fatalf("err = %v, want divergence", err)
	}
	if evs := lt.divergenceEvents(); len(evs) != 1 || evs[0].Divergence.Kind != journal.DivergenceAlias || evs[0].Divergence.RecordedExchange != x {
		t.Fatalf("divergences = %+v, want alias_conflict against exchange %d", evs, x)
	}
}

func TestRecordingWithStreamOutOfJournalOrderIsRejected(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	appendRaw(t, b, journal.Event{Kind: journal.KindHTTPRequest, Session: "agent#0", Upstream: "api", Exchange: 1, Request: &journal.HTTPRequest{Method: "GET", Path: "/", SessionSeq: 1}})
	appendRaw(t, b, journal.Event{Kind: journal.KindHTTPRequest, Session: "agent#0", Upstream: "api", Exchange: 2, Request: &journal.HTTPRequest{Method: "GET", Path: "/", SessionSeq: 0}})
	if _, err := New(context.Background(), newLive(nil, nil).env, recording(t, b, core.PacingFast)); !errs.Is(err, errs.KindStore) {
		t.Fatalf("err = %v, want inconsistent recording", err)
	}
}

// Every run redacts under a fresh key, so a redacted credential's tag never
// equals the recorded one. volatile off disables UUID and timestamp
// aliasing only; credentials must still match.
func TestVolatileOffStillAliasesRedactionTags(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	for i := 0; i < 2; i++ {
		b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "api", Method: "GET", Path: "/v1/me",
			Header: http.Header{"Authorization": {"[REDACTED:authorization:aaaaaaaa]"}}, Forwarded: true, UpstreamStatus: 200})
	}
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "api", Method: "GET", Path: "/v1/events/" + uuidA,
		Header: http.Header{"Authorization": {"[REDACTED:authorization:aaaaaaaa]"}}, Forwarded: true, UpstreamStatus: 200})
	rec := recording(t, b, core.PacingFast)
	off := func(rs *spec.ReplaySpec) { rs.Volatile = spec.VolatileOff }

	lt := newLive(off, tagRedactor{tag: "0123abcd"})
	r := lt.replayer(t, rec)
	for i := 0; i < 2; i++ {
		if _, _, _, _, err := roundTrip(t, r, live("agent#0", "api", i, "GET", "/v1/me", http.Header{"Authorization": {"Bearer live-secret"}}, nil)); err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
	// UUIDs are still compared byte for byte under volatile off.
	_, _, _, _, err := roundTrip(t, r, live("agent#0", "api", 2, "GET", "/v1/events/"+uuidB, http.Header{"Authorization": {"Bearer live-secret"}}, nil))
	if !errs.Is(err, errs.KindDivergence) {
		t.Fatalf("err = %v, want divergence on the UUID", err)
	}
	if d := lt.divergenceEvents()[0].Divergence.Diffs; len(d) != 1 || d[0].Field != "path" {
		t.Fatalf("diffs = %+v, want only the path", d)
	}
}
