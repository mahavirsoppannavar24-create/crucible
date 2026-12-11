package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/testkit"
)

const (
	uuidA = "6f1c2a9e-3b4d-4e5f-8a7b-9c0d1e2f3a4b"
	uuidB = "0b7e8f9a-1c2d-4e3f-9a8b-7c6d5e4f3a2b"
	uuidC = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	uuidD = "11111111-2222-4333-8444-555555555555"
)

// recording finishes a TraceBuilder journal into a Recording.
func recording(t *testing.T, b *testkit.TraceBuilder, pacing string) *core.Recording {
	t.Helper()
	events, _, _ := b.Finish(model.VerdictPass, nil)
	return &core.Recording{Events: events, Blobs: b.J.Blobs, Pacing: pacing}
}

// appendRaw appends an event to a TraceBuilder journal directly, for shapes
// the builder does not produce (queries, chunks, incomplete exchanges).
func appendRaw(t *testing.T, b *testkit.TraceBuilder, e journal.Event) {
	t.Helper()
	b.J.Clock.Advance(time.Millisecond)
	if _, err := b.J.Recorder.Append(context.Background(), e); err != nil {
		t.Fatal(err)
	}
}

type liveTrial struct {
	env *core.TrialEnv
	j   *testkit.Journal
}

func newLive(mut func(*spec.ReplaySpec), redactor journal.Redactor) *liveTrial {
	j := testkit.NewJournal()
	rs := &spec.ReplaySpec{Volatile: spec.VolatileAuto}
	if mut != nil {
		mut(rs)
	}
	if redactor == nil {
		redactor = testkit.NopRedactor{}
	}
	sc := &spec.Scenario{Metadata: spec.Metadata{Name: "replay-test"}, Spec: spec.ScenarioSpec{Replay: rs}}
	return &liveTrial{env: &core.TrialEnv{Scenario: sc, Mode: model.ModeReplay, Journal: j.Recorder, Blobs: j.Blobs, Redactor: redactor}, j: j}
}

func (l *liveTrial) replayer(t *testing.T, rec *core.Recording) *Replayer {
	t.Helper()
	r, err := New(context.Background(), l.env, rec)
	if err != nil {
		t.Fatal(err)
	}
	return r.(*Replayer)
}

func (l *liveTrial) divergenceEvents() []journal.Event {
	var out []journal.Event
	for _, e := range l.j.Recorder.Events() {
		if e.Kind == journal.KindDivergence {
			out = append(out, e)
		}
	}
	return out
}

var exchangeIDs struct {
	sync.Mutex
	n uint64
}

func live(session, upstream string, seq int, method, target string, header http.Header, body any) *interpose.Request {
	u, err := url.Parse(target)
	if err != nil {
		panic(err)
	}
	var b []byte
	switch v := body.(type) {
	case nil:
	case []byte:
		b = v
	case string:
		b = []byte(v)
	default:
		b, _ = json.Marshal(v)
	}
	if header == nil {
		header = http.Header{}
	}
	exchangeIDs.Lock()
	exchangeIDs.n++
	id := exchangeIDs.n
	exchangeIDs.Unlock()
	return &interpose.Request{Exchange: id, Session: session, Upstream: upstream, Method: method, URL: u, Header: header, Body: b, SessionSeq: seq, Arrived: time.Now()}
}

// roundTrip runs the proxy's calls for one request: Plan, then Forward when
// the planned action forwards.
func roundTrip(t *testing.T, r *Replayer, req *interpose.Request) (*model.FaultAction, int, http.Header, []byte, error) {
	t.Helper()
	ctx := context.Background()
	a, err := r.Faults().Plan(ctx, req)
	if err != nil {
		return nil, 0, nil, nil, err
	}
	if !a.Forwards() {
		return a, 0, nil, nil, nil
	}
	resp, err := r.Forwarder(req.Upstream).Forward(ctx, req)
	if err != nil {
		return a, 0, nil, nil, err
	}
	if !resp.Replayed {
		t.Fatal("response not marked replayed")
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	return a, resp.Status, resp.Header, body, nil
}

func jsonOf(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestIdenticalReplayHasNoDivergenceAndIdenticalResponses(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0", "agent#1")
	auth := http.Header{"Authorization": {"Bearer t"}, "Content-Type": {"application/json"}, "User-Agent": {"agent/1.0"}}
	type ex struct {
		sess, method, path string
		body, resp         any
		status             int
	}
	script := []ex{
		{"agent#0", "GET", "/v1/slots", nil, map[string]any{"slots": []any{"09:00", "10:00"}}, 200},
		{"agent#1", "GET", "/v1/slots", nil, map[string]any{"slots": []any{"09:00", "10:00"}}, 200},
		{"agent#0", "POST", "/v1/events", map[string]any{"slot": "09:00", "n": 1.5}, map[string]any{"id": "evt_1"}, 201},
		{"agent#1", "POST", "/v1/events", map[string]any{"slot": "09:00", "n": 2}, map[string]any{"error": "taken"}, 409},
		{"agent#1", "POST", "/v1/events", map[string]any{"slot": "10:00", "n": 2}, map[string]any{"id": "evt_2"}, 201},
	}
	respHeader := http.Header{"Content-Type": {"application/json"}, "X-Upstream": {"calendar"}}
	for _, x := range script {
		b.Exchange(testkit.Exchange{Session: x.sess, Upstream: "calendar", Method: x.method, Path: x.path, Header: auth, Body: x.body,
			Forwarded: true, UpstreamStatus: x.status, ResponseHeader: respHeader, ResponseBody: x.resp})
	}
	rec := recording(t, b, core.PacingFast)
	lt := newLive(nil, nil)
	r := lt.replayer(t, rec)

	// Sessions run in a different order than recorded (agent#1 completes
	// before agent#0 starts); only the order within each (session,
	// upstream) stream matters.
	seqs := map[string]int{"agent#0": 0, "agent#1": 0}
	byStream := map[string][]ex{}
	for _, x := range script {
		byStream[x.sess] = append(byStream[x.sess], x)
	}
	for _, sess := range []string{"agent#1", "agent#0"} {
		for _, x := range byStream[sess] {
			h := auth.Clone()
			h.Set("User-Agent", "agent/2.0") // volatile header
			req := live(sess, "calendar", seqs[sess], x.method, x.path, h, x.body)
			seqs[sess]++
			a, status, hdr, body, err := roundTrip(t, r, req)
			if err != nil || a != nil {
				t.Fatalf("%s %s: action %v err %v", x.method, x.path, a, err)
			}
			if status != x.status || !bytes.Equal(body, jsonOf(t, x.resp)) || hdr.Get("X-Upstream") != "calendar" {
				t.Fatalf("%s %s: got %d %s %v", x.method, x.path, status, body, hdr)
			}
		}
	}
	divs, err := r.Finish(context.Background())
	if err != nil || len(divs) != 0 || len(lt.divergenceEvents()) != 0 {
		t.Fatalf("divergences %v err %v", divs, err)
	}
}

func TestPerturbedJSONFieldIsUnexpectedRequestWithPointerDiff(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "calendar", Method: "POST", Path: "/v1/events",
		Body:      map[string]any{"slot": "09:00", "attendee": map[string]any{"name": "A", "email": "a@example.test"}},
		Forwarded: true, UpstreamStatus: 201, ResponseBody: map[string]any{"id": "evt_1"}})
	rec := recording(t, b, core.PacingFast)
	lt := newLive(nil, nil)
	r := lt.replayer(t, rec)

	req := live("agent#0", "calendar", 0, "POST", "/v1/events", nil,
		map[string]any{"slot": "09:00", "attendee": map[string]any{"name": "A", "email": "b@example.test"}})
	_, err := r.Faults().Plan(context.Background(), req)
	if !errs.Is(err, errs.KindDivergence) {
		t.Fatalf("Plan error = %v, want divergence", err)
	}
	// Forward sees the cached result: same error, no second event.
	if _, err2 := r.Forwarder("calendar").Forward(context.Background(), req); err2 != err {
		t.Fatalf("Forward error %v, want cached %v", err2, err)
	}
	var de *DivergenceError
	if !errors.As(err, &de) {
		t.Fatal("divergence error does not carry the divergence")
	}
	evs := lt.divergenceEvents()
	if len(evs) != 1 {
		t.Fatalf("%d divergence events, want 1", len(evs))
	}
	d := evs[0].Divergence
	if d.Kind != journal.DivergenceUnexpected || evs[0].Exchange != req.Exchange || d.RecordedSeq != 0 {
		t.Fatalf("divergence = %+v", d)
	}
	want := journal.FieldDiff{Field: "json:/attendee/email", Recorded: `"a@example.test"`, Live: `"b@example.test"`}
	if !slices.Equal(d.Diffs, []journal.FieldDiff{want}) {
		t.Fatalf("diffs = %+v, want [%+v]", d.Diffs, want)
	}
	divs, _ := r.Finish(context.Background())
	if len(divs) != 2 || divs[1].Kind != journal.DivergenceMissing {
		t.Fatalf("Finish = %+v, want the unexpected request and the unconsumed recording", divs)
	}
}

// An identifier the agent generates differs between runs; it is bound on
// first use and substituted into recorded responses, so it round-trips.
func TestUUIDAndTimestampAliasingRoundTrips(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "calendar", Method: "POST", Path: "/v1/events",
		Header:    http.Header{"Idempotency-Key": {uuidA}},
		Body:      map[string]any{"id": uuidA, "requestedAt": "2026-12-01T09:00:00Z", "title": "checkup"},
		Forwarded: true, UpstreamStatus: 201,
		ResponseHeader: http.Header{"Location": {"/v1/events/" + uuidA}, "Content-Type": {"application/json"}},
		ResponseBody:   map[string]any{"id": uuidA, "server": uuidC}})
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "calendar", Method: "GET", Path: "/v1/events/" + uuidA,
		Forwarded: true, UpstreamStatus: 200, ResponseBody: map[string]any{"id": uuidA, "title": "checkup"}})
	// The server-generated id is sent back verbatim: it binds to itself.
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "calendar", Method: "DELETE", Path: "/v1/links/" + uuidC,
		Forwarded: true, UpstreamStatus: 204})
	rec := recording(t, b, core.PacingFast)
	lt := newLive(nil, nil)
	r := lt.replayer(t, rec)

	_, status, hdr, body, err := roundTrip(t, r, live("agent#0", "calendar", 0, "POST", "/v1/events",
		http.Header{"Idempotency-Key": {uuidB}},
		map[string]any{"id": uuidB, "requestedAt": "2026-12-10T16:19:00.123+01:00", "title": "checkup"}))
	if err != nil {
		t.Fatal(err)
	}
	if status != 201 || hdr.Get("Location") != "/v1/events/"+uuidB {
		t.Fatalf("status %d location %q", status, hdr.Get("Location"))
	}
	if want := jsonOf(t, map[string]any{"id": uuidB, "server": uuidC}); !bytes.Equal(body, want) {
		t.Fatalf("body %s, want %s", body, want)
	}
	_, _, _, body, err = roundTrip(t, r, live("agent#0", "calendar", 1, "GET", "/v1/events/"+uuidB, nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), uuidB) || strings.Contains(string(body), uuidA) {
		t.Fatalf("GET body %s does not carry the live id", body)
	}
	if _, _, _, _, err = roundTrip(t, r, live("agent#0", "calendar", 2, "DELETE", "/v1/links/"+uuidC, nil, nil)); err != nil {
		t.Fatal(err)
	}
	if divs, _ := r.Finish(context.Background()); len(divs) != 0 {
		t.Fatalf("divergences: %+v", divs)
	}
}

func TestAliasConflictIsDetected(t *testing.T) {
	build := func() *core.Recording {
		b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
		b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "calendar", Method: "POST", Path: "/v1/events",
			Body: map[string]any{"id": uuidA}, Forwarded: true, UpstreamStatus: 201})
		b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "calendar", Method: "POST", Path: "/v1/reminders",
			Body: map[string]any{"event": uuidA, "other": uuidD}, Forwarded: true, UpstreamStatus: 201})
		return recording(t, b, core.PacingFast)
	}
	cases := []struct {
		name        string
		event, othr string
		field       string
	}{
		// uuidA was bound to uuidB; the agent now uses a different value.
		{"recorded value rebound", uuidC, uuidD, "json:/event"},
		// uuidD is new in the recording, but its live value uuidB is
		// already the alias of uuidA.
		{"live value reused", uuidB, uuidB, "json:/other"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lt := newLive(nil, nil)
			r := lt.replayer(t, build())
			if _, _, _, _, err := roundTrip(t, r, live("agent#0", "calendar", 0, "POST", "/v1/events", nil, map[string]any{"id": uuidB})); err != nil {
				t.Fatal(err)
			}
			_, _, _, _, err := roundTrip(t, r, live("agent#0", "calendar", 1, "POST", "/v1/reminders", nil, map[string]any{"event": tc.event, "other": tc.othr}))
			if !errs.Is(err, errs.KindDivergence) {
				t.Fatalf("err = %v, want divergence", err)
			}
			evs := lt.divergenceEvents()
			if len(evs) != 1 || evs[0].Divergence.Kind != journal.DivergenceAlias {
				t.Fatalf("events = %+v, want one alias_conflict", evs)
			}
			if d := evs[0].Divergence.Diffs; len(d) != 1 || d[0].Field != tc.field {
				t.Fatalf("diffs = %+v, want %s", d, tc.field)
			}
		})
	}
}

func TestMissingRequestsReportedAtFinish(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	for _, p := range []string{"/a", "/b", "/c"} {
		b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "api", Method: "GET", Path: p, Forwarded: true, UpstreamStatus: 200})
	}
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "llm", Method: "POST", Path: "/v1/messages", Body: map[string]any{"m": 1}, Forwarded: true, UpstreamStatus: 200})
	rec := recording(t, b, core.PacingFast)
	lt := newLive(nil, nil)
	r := lt.replayer(t, rec)
	for i, p := range []string{"/a", "/b"} {
		if _, _, _, _, err := roundTrip(t, r, live("agent#0", "api", i, "GET", p, nil, nil)); err != nil {
			t.Fatal(err)
		}
	}
	divs, err := r.Finish(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(divs) != 2 || divs[0].Kind != journal.DivergenceMissing || divs[0].RecordedSeq != 2 || divs[1].RecordedSeq != 0 {
		t.Fatalf("divergences = %+v", divs)
	}
	evs := lt.divergenceEvents()
	if len(evs) != 2 || evs[0].Upstream != "api" || evs[1].Upstream != "llm" {
		t.Fatalf("events = %+v", evs)
	}
	again, _ := r.Finish(context.Background())
	if len(again) != 2 || len(lt.divergenceEvents()) != 2 {
		t.Fatal("Finish is not idempotent")
	}
}

func TestIgnoreHeadersAndJSONPointers(t *testing.T) {
	build := func() *core.Recording {
		b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
		b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "api", Method: "POST", Path: "/v1/x",
			Header: http.Header{"X-Trace": {"abc"}, "Date": {"Mon, 01 Dec 2026 09:00:00 GMT"}, "Connection": {"X-Hop"}, "X-Hop": {"1"}},
			Body:   map[string]any{"nonce": 1, "items": []any{"a", 7, "c"}, "q": "x"}, Forwarded: true, UpstreamStatus: 200})
		return recording(t, b, core.PacingFast)
	}
	req := func() *interpose.Request {
		return live("agent#0", "api", 0, "POST", "/v1/x",
			http.Header{"X-Trace": {"zzz"}, "Date": {"Thu, 10 Dec 2026 16:19:00 GMT"}, "X-Hop": {"2"}, "Connection": {"X-Hop"}},
			map[string]any{"nonce": 2, "items": []any{"a", 8, "c"}, "q": "x"})
	}
	lt := newLive(func(rs *spec.ReplaySpec) {
		rs.IgnoreHeaders = []string{"x-trace"}
		rs.IgnoreJSON = []string{"/nonce", "/items/1"}
	}, nil)
	if _, _, _, _, err := roundTrip(t, lt.replayer(t, build()), req()); err != nil {
		t.Fatalf("ignored fields still diverge: %v", err)
	}
	lt = newLive(nil, nil)
	_, _, _, _, err := roundTrip(t, lt.replayer(t, build()), req())
	if !errs.Is(err, errs.KindDivergence) {
		t.Fatal("expected divergence without ignore rules")
	}
	var fields []string
	for _, d := range lt.divergenceEvents()[0].Divergence.Diffs {
		fields = append(fields, d.Field)
	}
	if want := []string{"header.X-Trace", "json:/items/1", "json:/nonce"}; !slices.Equal(fields, want) {
		t.Fatalf("diff fields = %v, want %v (Date and Connection-listed headers never compared)", fields, want)
	}
}

func TestVolatileOffRequiresExactValues(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "api", Method: "POST", Path: "/v1/x",
		Body: map[string]any{"id": uuidA}, Forwarded: true, UpstreamStatus: 200})
	lt := newLive(func(rs *spec.ReplaySpec) { rs.Volatile = spec.VolatileOff }, nil)
	r := lt.replayer(t, recording(t, b, core.PacingFast))
	_, _, _, _, err := roundTrip(t, r, live("agent#0", "api", 0, "POST", "/v1/x", nil, map[string]any{"id": uuidB}))
	if !errs.Is(err, errs.KindDivergence) {
		t.Fatalf("err = %v, want divergence with volatile off", err)
	}
}

// tagRedactor redacts Authorization with a fixed tag, standing in for the
// per-run HMAC tags of the real redactor.
type tagRedactor struct{ tag string }

func (r tagRedactor) Header(h http.Header) http.Header {
	c := h.Clone()
	if c.Get("Authorization") != "" {
		c.Set("Authorization", "[REDACTED:authorization:"+r.tag+"]")
	}
	return c
}
func (tagRedactor) Body(_ string, b []byte) ([]byte, bool) { return bytes.Clone(b), false }
func (tagRedactor) Text(s string) string                   { return s }
func (tagRedactor) Rows(rows []state.Row) []state.Row      { return rows }

func TestRedactionTagsFromDifferentRunsAlias(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	for i := 0; i < 2; i++ {
		b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "api", Method: "GET", Path: "/v1/me",
			Header: http.Header{"Authorization": {"[REDACTED:authorization:aaaaaaaa]"}}, Forwarded: true, UpstreamStatus: 200})
	}
	lt := newLive(nil, tagRedactor{tag: "0123abcd"})
	r := lt.replayer(t, recording(t, b, core.PacingFast))
	for i := 0; i < 2; i++ {
		if _, _, _, _, err := roundTrip(t, r, live("agent#0", "api", i, "GET", "/v1/me", http.Header{"Authorization": {"Bearer live-secret"}}, nil)); err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
}

func TestQueryMatchingIsOrderInsensitiveAndAliased(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	appendRaw(t, b, journal.Event{Kind: journal.KindHTTPRequest, Session: "agent#0", Upstream: "api", Exchange: 900,
		Request: &journal.HTTPRequest{Method: "GET", Path: "/v1/slots", RawQuery: "from=2026-12-01T09:00:00Z&tag=a&tag=b", SessionSeq: 0}})
	appendRaw(t, b, journal.Event{Kind: journal.KindHTTPResponse, Session: "agent#0", Upstream: "api", Exchange: 900,
		Response: &journal.HTTPResponse{Forwarded: true, UpstreamStatus: 200, Delivery: journal.DeliveryDelivered}})
	rec := recording(t, b, core.PacingFast)
	r := newLive(nil, nil).replayer(t, rec)
	if _, _, _, _, err := roundTrip(t, r, live("agent#0", "api", 0, "GET", "/v1/slots?tag=a&from=2026-12-10T10:00:00Z&tag=b", nil, nil)); err != nil {
		t.Fatal(err)
	}
	lt := newLive(nil, nil)
	r = lt.replayer(t, rec)
	_, _, _, _, err := roundTrip(t, r, live("agent#0", "api", 0, "GET", "/v1/slots?tag=b&tag=a&from=2026-12-10T10:00:00Z", nil, nil))
	if !errs.Is(err, errs.KindDivergence) || lt.divergenceEvents()[0].Divergence.Diffs[0].Field != "query.tag" {
		t.Fatalf("value order within a key must matter: %v", err)
	}
}

// A request issued out of order is reported against the recorded request it
// actually matches, with the position difference as the diff.
func TestClosestCandidateForOutOfOrderRequest(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0", "agent#1")
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "api", Method: "GET", Path: "/v1/a", Forwarded: true, UpstreamStatus: 200})
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "api", Method: "GET", Path: "/v1/b", Forwarded: true, UpstreamStatus: 200})
	b.Exchange(testkit.Exchange{Session: "agent#1", Upstream: "api", Method: "GET", Path: "/v1/z", Forwarded: true, UpstreamStatus: 200})
	rec := recording(t, b, core.PacingFast)
	lt := newLive(nil, nil)
	r := lt.replayer(t, rec)
	if _, _, _, _, err := roundTrip(t, r, live("agent#0", "api", 0, "GET", "/v1/b", nil, nil)); !errs.Is(err, errs.KindDivergence) {
		t.Fatal("expected divergence")
	}
	d := lt.divergenceEvents()[0].Divergence
	if d.RecordedSeq != 1 || !slices.Equal(d.Diffs, []journal.FieldDiff{{Field: "sessionSeq", Recorded: "1", Live: "0"}}) {
		t.Fatalf("divergence = %+v", d)
	}

	// A request beyond its stream (agent#1 has one recorded request) is
	// compared with the other streams.
	lt = newLive(nil, nil)
	r = lt.replayer(t, rec)
	if _, _, _, _, err := roundTrip(t, r, live("agent#1", "api", 0, "GET", "/v1/z", nil, nil)); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := roundTrip(t, r, live("agent#1", "api", 1, "GET", "/v1/b", nil, nil)); !errs.Is(err, errs.KindDivergence) {
		t.Fatal("expected divergence")
	}
	d = lt.divergenceEvents()[0].Divergence
	if d.RecordedExchange == 0 || d.Diffs[0].Field != "session" || !strings.Contains(d.Message, "agent#0@api:1") {
		t.Fatalf("divergence = %+v", d)
	}
}

func TestRecordedFaultsAreReapplied(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	uncertain := &model.FaultAction{Rule: "drop-create", Type: spec.FaultUncertain, Occurrence: 1, Mode: spec.UncertainTimeout, HoldFor: 5 * time.Second}
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "api", Method: "POST", Path: "/v1/events", Body: map[string]any{"slot": 9},
		Fault: uncertain, Forwarded: true, UpstreamStatus: 201, ResponseBody: map[string]any{"id": "evt_1"}, Delivery: journal.DeliveryWithheld})
	throttle := &model.FaultAction{Rule: "slow-down", Type: spec.FaultThrottle, Occurrence: 1, Status: 429, RetryAfter: time.Second,
		RetryAfterFormat: spec.RetryAfterSeconds, Headers: map[string]string{"X-Why": "test"}}
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "api", Method: "POST", Path: "/v1/events", Body: map[string]any{"slot": 9},
		Fault: throttle, Delivery: journal.DeliverySynthesized, ClientStatus: 429})
	latency := &model.FaultAction{Rule: "lag", Type: spec.FaultLatency, Occurrence: 1, Delay: 250 * time.Millisecond, Phase: spec.LatencyPhaseRequest}
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "api", Method: "GET", Path: "/v1/events",
		Fault: latency, Forwarded: true, UpstreamStatus: 200, ResponseBody: []any{}})
	r := newLive(nil, nil).replayer(t, recording(t, b, core.PacingFast))

	a, status, _, body, err := roundTrip(t, r, live("agent#0", "api", 0, "POST", "/v1/events", nil, map[string]any{"slot": 9}))
	if err != nil || a == nil || !reflect.DeepEqual(*a, *uncertain) {
		t.Fatalf("uncertain: action %+v err %v", a, err)
	}
	// The upstream committed in the recording: the replayed upstream answer
	// is what the proxy withholds again.
	if status != 201 || string(body) != `{"id":"evt_1"}` {
		t.Fatalf("uncertain upstream response %d %s", status, body)
	}
	a, _, _, _, err = roundTrip(t, r, live("agent#0", "api", 1, "POST", "/v1/events", nil, map[string]any{"slot": 9}))
	if err != nil || a == nil || a.Type != spec.FaultThrottle || a.Headers["X-Why"] != "test" || a.RetryAfter != time.Second {
		t.Fatalf("throttle: action %+v err %v", a, err)
	}
	a.Headers["X-Why"] = "mutated"
	if throttle.Headers["X-Why"] != "test" {
		t.Fatal("Plan returned a shared map")
	}
	a, _, _, _, err = roundTrip(t, r, live("agent#0", "api", 2, "GET", "/v1/events", nil, nil))
	if err != nil || a == nil || a.Delay != 250*time.Millisecond {
		t.Fatalf("latency: action %+v err %v", a, err)
	}
	if divs, _ := r.Finish(context.Background()); len(divs) != 0 {
		t.Fatalf("divergences %+v", divs)
	}
}

func TestScheduleExtraction(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0", "agent#1")
	ref := func(s string, seq int) journal.HeldRef {
		return journal.HeldRef{Session: s, Upstream: "api", SessionSeq: seq}
	}
	appendRaw(t, b, journal.Event{Kind: journal.KindRelease, Release: &journal.Release{Step: 1, Strategy: spec.StrategyPCT,
		Enabled: []journal.HeldRef{ref("agent#0", 0), ref("agent#1", 0)}, Chosen: []journal.HeldRef{ref("agent#1", 0)}}})
	appendRaw(t, b, journal.Event{Kind: journal.KindRelease, Release: &journal.Release{Step: 2, Strategy: spec.StrategyRace,
		Chosen: []journal.HeldRef{ref("agent#1", 1), ref("agent#0", 0)}}})
	r := newLive(nil, nil).replayer(t, recording(t, b, core.PacingFast))
	if got, want := r.Schedule(), []string{"agent#1@api:0", "agent#0@api:0+agent#1@api:1"}; !slices.Equal(got, want) {
		t.Fatalf("schedule = %v, want %v", got, want)
	}

	plain := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	if got := newLive(nil, nil).replayer(t, recording(t, plain, core.PacingFast)).Schedule(); got != nil {
		t.Fatalf("schedule without scheduler = %v, want nil", got)
	}
	// A recording made under a scheduler that never decided has an empty,
	// non-nil schedule.
	withSched := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	rec := recording(t, withSched, core.PacingFast)
	rec.Result.Schedule = &model.ScheduleInfo{Strategy: spec.StrategyPCT}
	if got := newLive(nil, nil).replayer(t, rec).Schedule(); got == nil || len(got) != 0 {
		t.Fatalf("schedule = %#v, want empty non-nil", got)
	}
}

func TestSnapshotRetrieval(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	b.Snapshot("events", state.Before, []string{"id"}, []state.Row{{"id": "evt_0", "slot": 9}})
	b.Snapshot("events", state.After, []string{"id"}, []state.Row{{"id": "evt_0", "slot": 9}, {"id": "evt_1", "slot": 10.5}})
	appendRaw(t, b, journal.Event{Kind: journal.KindSnapshot, Snapshot: &journal.Snapshot{Probe: "broken", Phase: state.After, Error: "connection refused"}})
	r := newLive(nil, nil).replayer(t, recording(t, b, core.PacingFast))
	sn, ok := r.Snapshot("events", state.After)
	if !ok || sn.Probe != "events" || sn.Phase != state.After || !slices.Equal(sn.Key, []string{"id"}) || len(sn.Rows) != 2 {
		t.Fatalf("snapshot = %+v %v", sn, ok)
	}
	if sn.Rows[0]["slot"] != int64(9) || sn.Rows[1]["slot"] != 10.5 {
		t.Fatalf("rows not normalized: %#v", sn.Rows)
	}
	sn.Rows[0]["slot"] = "mutated"
	if again, _ := r.Snapshot("events", state.After); again.Rows[0]["slot"] != int64(9) {
		t.Fatal("Snapshot returned shared rows")
	}
	if _, ok := r.Snapshot("events", state.Before); !ok {
		t.Fatal("before snapshot missing")
	}
	if _, ok := r.Snapshot("broken", state.After); ok {
		t.Fatal("a probe that failed while recording must have no snapshot")
	}
	if _, ok := r.Snapshot("unknown", state.Before); ok {
		t.Fatal("unknown probe returned a snapshot")
	}
}

// The recorded exchange never received a response: replay delivers none,
// and Forward returns only when the request context ends.
func TestIncompleteExchangeDeliversNoResponse(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	appendRaw(t, b, journal.Event{Kind: journal.KindHTTPRequest, Session: "agent#0", Upstream: "api", Exchange: 901,
		Request: &journal.HTTPRequest{Method: "GET", Path: "/v1/slow", SessionSeq: 0}})
	r := newLive(nil, nil).replayer(t, recording(t, b, core.PacingFast))
	req := live("agent#0", "api", 0, "GET", "/v1/slow", nil, nil)
	if a, err := r.Faults().Plan(context.Background(), req); a != nil || err != nil {
		t.Fatalf("Plan = %v %v", a, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	start := time.Now()
	resp, err := r.Forwarder("api").Forward(ctx, req)
	if resp != nil || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) < 50*time.Millisecond {
		t.Fatalf("Forward = %v %v after %v", resp, err, time.Since(start))
	}
	if divs, _ := r.Finish(context.Background()); len(divs) != 0 {
		t.Fatalf("a matched incomplete exchange is not missing: %+v", divs)
	}
}

func TestRecordedTransportErrorIsReproduced(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	appendRaw(t, b, journal.Event{Kind: journal.KindHTTPRequest, Session: "agent#0", Upstream: "api", Exchange: 902,
		Request: &journal.HTTPRequest{Method: "GET", Path: "/v1/x", SessionSeq: 0}})
	appendRaw(t, b, journal.Event{Kind: journal.KindHTTPResponse, Session: "agent#0", Upstream: "api", Exchange: 902,
		Response: &journal.HTTPResponse{Forwarded: true, UpstreamError: interpose.ErrClassRefused, Delivery: journal.DeliveryProxyError, ClientStatus: 502}})
	r := newLive(nil, nil).replayer(t, recording(t, b, core.PacingFast))
	_, err := r.Forwarder("api").Forward(context.Background(), live("agent#0", "api", 0, "GET", "/v1/x", nil, nil))
	var te *TransportError
	if !errors.As(err, &te) || te.TransportErrorClass() != interpose.ErrClassRefused || !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("err = %v", err)
	}
	// The recorded forwarded flag travels with the error, so the replayed
	// exchange is journaled as sent (commit state unknown) like the
	// original.
	var sent interpose.SentError
	if !errors.As(err, &sent) || !sent.RequestSent() {
		t.Fatalf("replayed transport error lost the recorded forwarded flag: %v", err)
	}
	timeout := &TransportError{Class: interpose.ErrClassTimeout}
	var ne interface{ Timeout() bool }
	if !errors.As(error(timeout), &ne) || !ne.Timeout() {
		t.Fatal("timeout class is not recognisable as a timeout")
	}
}

func TestForwarderRejectsWrongUpstream(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	r := newLive(nil, nil).replayer(t, recording(t, b, core.PacingFast))
	if _, err := r.Forwarder("api").Forward(context.Background(), live("agent#0", "llm", 0, "GET", "/", nil, nil)); !errs.Is(err, errs.KindInternal) {
		t.Fatalf("err = %v", err)
	}
}

func TestNewValidatesRecording(t *testing.T) {
	lt := newLive(nil, nil)
	if _, err := New(context.Background(), lt.env, nil); err == nil {
		t.Fatal("nil recording accepted")
	}
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	b.Exchange(testkit.Exchange{Session: "agent#0", Upstream: "api", Method: "POST", Path: "/x", Body: map[string]any{"a": 1}, Forwarded: true, UpstreamStatus: 200})
	rec := recording(t, b, "sideways")
	if _, err := New(context.Background(), lt.env, rec); !errs.Is(err, errs.KindUsage) {
		t.Fatalf("bad pacing: %v", err)
	}
	rec.Pacing = core.PacingFast
	rec.Blobs = testkit.NewMemBlobs() // every referenced blob is missing
	if _, err := New(context.Background(), lt.env, rec); !errs.Is(err, errs.KindStore) {
		t.Fatalf("missing blobs: %v", err)
	}
	dup := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	appendRaw(t, dup, journal.Event{Kind: journal.KindHTTPRequest, Session: "agent#0", Upstream: "api", Exchange: 1, Request: &journal.HTTPRequest{Method: "GET", Path: "/", SessionSeq: 0}})
	appendRaw(t, dup, journal.Event{Kind: journal.KindHTTPRequest, Session: "agent#0", Upstream: "api", Exchange: 2, Request: &journal.HTTPRequest{Method: "GET", Path: "/", SessionSeq: 0}})
	if _, err := New(context.Background(), lt.env, recording(t, dup, core.PacingFast)); !errs.Is(err, errs.KindStore) {
		t.Fatalf("duplicate stream position: %v", err)
	}
}

// Sessions replay concurrently; matching and aliasing are safe under -race.
func TestConcurrentSessionsReplay(t *testing.T) {
	const sessions, perSession = 8, 10
	keys := make([]string, sessions)
	for i := range keys {
		keys[i] = "agent#" + string(rune('0'+i))
	}
	b := testkit.NewTraceBuilder(t, "replay-test", keys...)
	for n := 0; n < perSession; n++ {
		for _, k := range keys {
			b.Exchange(testkit.Exchange{Session: k, Upstream: "api", Method: "POST", Path: "/v1/items",
				Body: map[string]any{"n": n, "who": k}, Forwarded: true, UpstreamStatus: 201, ResponseBody: map[string]any{"n": n, "who": k}})
		}
	}
	r := newLive(nil, nil).replayer(t, recording(t, b, core.PacingFast))
	var wg sync.WaitGroup
	errc := make(chan error, sessions)
	for _, k := range keys {
		wg.Add(1)
		go func(k string) {
			defer wg.Done()
			for n := 0; n < perSession; n++ {
				req := live(k, "api", n, "POST", "/v1/items", nil, map[string]any{"n": n, "who": k})
				ctx := context.Background()
				if _, err := r.Faults().Plan(ctx, req); err != nil {
					errc <- err
					return
				}
				resp, err := r.Forwarder("api").Forward(ctx, req)
				if err != nil {
					errc <- err
					return
				}
				body, _ := io.ReadAll(resp.Body)
				if !bytes.Contains(body, []byte(k)) {
					errc <- errors.New("wrong body " + string(body))
					return
				}
			}
		}(k)
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		t.Fatal(err)
	}
	if divs, _ := r.Finish(context.Background()); len(divs) != 0 {
		t.Fatalf("divergences %+v", divs)
	}
}

// formKeyRedactor redacts the api_key field of form bodies only, standing in
// for the real redactor's JSON/form key rules (its Text rules do not see a
// plain query value).
type formKeyRedactor struct{ tag string }

func (formKeyRedactor) Header(h http.Header) http.Header { return h.Clone() }
func (r formKeyRedactor) Body(ct string, b []byte) ([]byte, bool) {
	if ct != "application/x-www-form-urlencoded" {
		return bytes.Clone(b), false
	}
	q, err := url.ParseQuery(string(b))
	if err != nil || q.Get("api_key") == "" {
		return bytes.Clone(b), false
	}
	q.Set("api_key", "[REDACTED:api_key:"+r.tag+"]")
	return []byte(q.Encode()), true
}
func (formKeyRedactor) Text(s string) string              { return s }
func (formKeyRedactor) Rows(rows []state.Row) []state.Row { return rows }

// The proxy records a query through form redaction (key rules), so replay
// must redact the live query the same way: ?api_key=<live secret> then
// compares as a redaction tag, aliased against the recorded one, instead of
// diverging on the raw value.
func TestQueryKeyRedactionMatchesRecording(t *testing.T) {
	recorder := formKeyRedactor{tag: "aaaaaaaa"}
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	appendRaw(t, b, journal.Event{Kind: journal.KindHTTPRequest, Session: "agent#0", Upstream: "api", Exchange: 900,
		Request: &journal.HTTPRequest{Method: "GET", Path: "/v1/slots", RawQuery: journal.RedactQuery(recorder, "api_key=recorded-secret&day=mon"), SessionSeq: 0}})
	appendRaw(t, b, journal.Event{Kind: journal.KindHTTPResponse, Session: "agent#0", Upstream: "api", Exchange: 900,
		Response: &journal.HTTPResponse{Forwarded: true, UpstreamStatus: 200, Delivery: journal.DeliveryDelivered}})
	lt := newLive(nil, formKeyRedactor{tag: "0123abcd"})
	r := lt.replayer(t, recording(t, b, core.PacingFast))
	if _, _, _, _, err := roundTrip(t, r, live("agent#0", "api", 0, "GET", "/v1/slots?day=mon&api_key=live-secret", nil, nil)); err != nil {
		t.Fatalf("replay of a key-redacted query: %v", err)
	}
}
