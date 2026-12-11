package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// holdBetweenCheckAndInsert widens the window between a conditional create's
// slot check and its insert, so concurrent requests overlap there on every
// run instead of occasionally.
func holdBetweenCheckAndInsert(d time.Duration) func(*config, *store) {
	return func(_ *config, st *store) { st.afterCheck = func() { time.Sleep(d) } }
}

func TestConditionalCreateTwoParallelRequestsYieldExactlyOneSuccess(t *testing.T) {
	svc := newTestService(t, holdBetweenCheckAndInsert(25*time.Millisecond))
	svc.newCalendar(t, "team")
	for round := range 20 {
		rs := svc.race(t, 2, func(int) (string, string, any, map[string]string) {
			return "POST", "/v1/calendars/team/events", eventBody(round, true), nil
		})
		if got := statuses(rs); !slices.Equal(got, []int{201, 409}) {
			t.Fatalf("round %d: statuses = %v, want [201 409]\n%s", round, got, describe(rs))
		}
	}
	if n := svc.eventCount(t, "team"); n != 20 {
		t.Fatalf("events = %d, want one per round (20)", n)
	}
}

func TestConditionalCreateManyContendersOneWinner(t *testing.T) {
	svc := newTestService(t, holdBetweenCheckAndInsert(10*time.Millisecond))
	svc.newCalendar(t, "team")
	rs := svc.race(t, 16, func(int) (string, string, any, map[string]string) {
		return "POST", "/v1/calendars/team/events", eventBody(9, true), nil
	})
	var created, conflicts int
	for _, r := range rs {
		switch r.Status {
		case 201:
			created++
		case 409:
			conflicts++
		default:
			t.Fatalf("unexpected status %d: %s", r.Status, r.Body)
		}
	}
	if created != 1 || conflicts != 15 {
		t.Fatalf("created=%d conflicts=%d, want 1 and 15\n%s", created, conflicts, describe(rs))
	}
	if n := svc.eventCount(t, "team"); n != 1 {
		t.Fatalf("events = %d, want 1", n)
	}
}

// The control for the tests above: at READ COMMITTED the same check-then-insert
// is racy. If this ever stops double-booking, the tests above no longer prove
// that SERIALIZABLE is what prevents it.
func TestControlReadCommittedDoubleBooks(t *testing.T) {
	svc := newTestService(t, func(c *config, st *store) {
		holdBetweenCheckAndInsert(25*time.Millisecond)(c, st)
		st.iso = "read committed"
	})
	svc.newCalendar(t, "team")
	rs := svc.race(t, 2, func(int) (string, string, any, map[string]string) {
		return "POST", "/v1/calendars/team/events", eventBody(9, true), nil
	})
	if got := statuses(rs); !slices.Equal(got, []int{201, 201}) {
		t.Fatalf("expected the unsafe isolation level to double-book, got %v", got)
	}
}

func TestSlotSemantics(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	post := func(start, end string, ifFree bool) int {
		return svc.do(t, "POST", "/v1/calendars/team/events",
			map[string]any{"summary": "Sync", "start": start, "end": end, "ifSlotFree": ifFree}).Status
	}
	if got := post("2027-03-01T10:00:00Z", "2027-03-01T11:00:00Z", true); got != 201 {
		t.Fatalf("first = %d", got)
	}
	cases := []struct {
		name       string
		start, end string
		want       int
	}{
		{"identical", "2027-03-01T10:00:00Z", "2027-03-01T11:00:00Z", 409},
		{"partial overlap start", "2027-03-01T09:30:00Z", "2027-03-01T10:30:00Z", 409},
		{"partial overlap end", "2027-03-01T10:30:00Z", "2027-03-01T11:30:00Z", 409},
		{"contained", "2027-03-01T10:15:00Z", "2027-03-01T10:45:00Z", 409},
		{"containing", "2027-03-01T09:00:00Z", "2027-03-01T12:00:00Z", 409},
		{"ends as the other starts", "2027-03-01T09:00:00Z", "2027-03-01T10:00:00Z", 201},
		{"starts as the other ends", "2027-03-01T11:00:00Z", "2027-03-01T12:00:00Z", 201},
		{"other offset, same instant range", "2027-03-01T13:00:00+02:00", "2027-03-01T13:30:00+02:00", 409},
	}
	for _, tc := range cases {
		if got := post(tc.start, tc.end, true); got != tc.want {
			t.Errorf("%s: status %d, want %d", tc.name, got, tc.want)
		}
	}
	// Without ifSlotFree the service books whatever it is told to: that is the
	// unconditional operation careless clients use.
	if got := post("2027-03-01T10:00:00Z", "2027-03-01T11:00:00Z", false); got != 201 {
		t.Errorf("unconditional create over a busy slot = %d, want 201", got)
	}
}

func TestIdempotencyKeyReplaysTheStoredResponse(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	first := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true), "Idempotency-Key", "k-1")
	if first.Status != 201 || first.Header.Get("Idempotent-Replayed") != "" {
		t.Fatalf("first: %d replayed=%q", first.Status, first.Header.Get("Idempotent-Replayed"))
	}
	again := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true), "Idempotency-Key", "k-1")
	if again.Status != 201 || string(again.Body) != string(first.Body) {
		t.Fatalf("replay differs:\n%d %s\n%d %s", first.Status, first.Body, again.Status, again.Body)
	}
	if again.Header.Get("Idempotent-Replayed") != "true" || again.Header.Get("ETag") != first.Header.Get("ETag") ||
		again.Header.Get("Location") != first.Header.Get("Location") {
		t.Fatalf("replay headers: %v vs %v", again.Header, first.Header)
	}
	if n := svc.eventCount(t, "team"); n != 1 {
		t.Fatalf("events = %d, want 1", n)
	}
	// A different key is a different booking intention.
	other := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, false), "Idempotency-Key", "k-2")
	if other.Status != 201 || other.event(t).ID == first.event(t).ID {
		t.Fatalf("second key: %d %s", other.Status, other.Body)
	}
}

func TestIdempotencyKeyReusedWithADifferentRequestIsRefused(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true), "Idempotency-Key", "k-1")
	r := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(10, true), "Idempotency-Key", "k-1")
	if r.Status != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422: %s", r.Status, r.Body)
	}
	if n := svc.eventCount(t, "team"); n != 1 {
		t.Fatalf("events = %d, want 1", n)
	}
}

func TestIdempotencyKeysAreScopedPerCalendar(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "a")
	svc.newCalendar(t, "b")
	for _, cal := range []string{"a", "b"} {
		if r := svc.do(t, "POST", "/v1/calendars/"+cal+"/events", eventBody(9, true), "Idempotency-Key", "same"); r.Status != 201 {
			t.Fatalf("%s: %d %s", cal, r.Status, r.Body)
		}
	}
}

func TestConflictResponsesAreStoredToo(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	blocker := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true))
	if blocker.Status != 201 {
		t.Fatal(blocker.Status)
	}
	if r := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true), "Idempotency-Key", "k"); r.Status != 409 {
		t.Fatalf("status %d", r.Status)
	}
	// The slot frees up, but the key still answers with its original decision:
	// a retry must not turn a refusal into a booking the caller never saw.
	if r := svc.do(t, "DELETE", "/v1/calendars/team/events/"+blocker.event(t).ID, nil); r.Status != 204 {
		t.Fatalf("delete %d", r.Status)
	}
	r := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true), "Idempotency-Key", "k")
	if r.Status != 409 || r.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replay = %d replayed=%q", r.Status, r.Header.Get("Idempotent-Replayed"))
	}
	if n := svc.eventCount(t, "team"); n != 0 {
		t.Fatalf("events = %d, want 0", n)
	}
}

func TestInvalidRequestsAreNotStoredUnderTheKey(t *testing.T) {
	svc := newTestService(t, nil)
	if r := svc.do(t, "POST", "/v1/calendars/missing/events", eventBody(9, true), "Idempotency-Key", "k"); r.Status != 404 {
		t.Fatalf("missing calendar: %d", r.Status)
	}
	svc.newCalendar(t, "missing")
	if r := svc.do(t, "POST", "/v1/calendars/missing/events", eventBody(9, true), "Idempotency-Key", "k"); r.Status != 201 {
		t.Fatalf("after creating the calendar: %d %s", r.Status, r.Body)
	}
}

func TestConcurrentRequestsWithOneKeyCreateOneEvent(t *testing.T) {
	svc := newTestService(t, holdBetweenCheckAndInsert(20*time.Millisecond))
	svc.newCalendar(t, "team")
	rs := svc.race(t, 8, func(int) (string, string, any, map[string]string) {
		return "POST", "/v1/calendars/team/events", eventBody(9, true), map[string]string{"Idempotency-Key": "one-intention"}
	})
	ids := map[string]bool{}
	replays := 0
	for _, r := range rs {
		if r.Status != 201 {
			t.Fatalf("unexpected response\n%s", describe(rs))
		}
		ids[r.event(t).ID] = true
		if r.Header.Get("Idempotent-Replayed") == "true" {
			replays++
		}
	}
	if len(ids) != 1 || replays != 7 {
		t.Fatalf("distinct ids=%d replays=%d, want 1 and 7\n%s", len(ids), replays, describe(rs))
	}
	if n := svc.eventCount(t, "team"); n != 1 {
		t.Fatalf("events = %d, want 1", n)
	}
}

func TestEventETagAndGet(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	created := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true))
	ev := created.event(t)
	if created.Header.Get("ETag") != `"v1"` || created.Header.Get("Location") != "/v1/calendars/team/events/"+ev.ID {
		t.Fatalf("headers: %v", created.Header)
	}
	got := svc.do(t, "GET", "/v1/calendars/team/events/"+ev.ID, nil)
	if got.Status != 200 || got.Header.Get("ETag") != `"v1"` || got.event(t) != ev {
		t.Fatalf("get: %d %v %s", got.Status, got.Header, got.Body)
	}
	if r := svc.do(t, "GET", "/v1/calendars/team/events/evt_9999", nil); r.Status != 404 {
		t.Fatalf("missing event: %d", r.Status)
	}
}

func TestPatchWithMatchingIfMatchBumpsTheVersion(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	ev := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true)).event(t)
	start, end := slot(14)
	r := svc.do(t, "PATCH", "/v1/calendars/team/events/"+ev.ID, map[string]any{"start": start, "end": end}, "If-Match", `"v1"`)
	if r.Status != 200 || r.Header.Get("ETag") != `"v2"` {
		t.Fatalf("patch: %d %v %s", r.Status, r.Header, r.Body)
	}
	got := r.event(t)
	if got.Version != 2 || got.Start.Format(time.RFC3339) != start || got.Summary != "Sync" {
		t.Fatalf("patched event: %+v", got)
	}
}

func TestPatchWithStaleOrForeignIfMatchIs412WithCurrentETag(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	ev := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true)).event(t)
	svc.do(t, "PATCH", "/v1/calendars/team/events/"+ev.ID, map[string]any{"summary": "Renamed"}, "If-Match", `"v1"`)
	for _, header := range []string{`"v1"`, `W/"v2"`, `"nope"`, `"v1", "v7"`} {
		r := svc.do(t, "PATCH", "/v1/calendars/team/events/"+ev.ID, map[string]any{"summary": "Again"}, "If-Match", header)
		if r.Status != 412 || r.Header.Get("ETag") != `"v2"` {
			t.Errorf("If-Match %s: %d %v", header, r.Status, r.Header)
		}
	}
	for _, shape := range []string{`*`, `"v1", %s`, `"x", %s`} {
		cur := svc.do(t, "GET", "/v1/calendars/team/events/"+ev.ID, nil).Header.Get("ETag")
		header := shape
		if shape != `*` {
			header = fmt.Sprintf(shape, cur)
		}
		if r := svc.do(t, "PATCH", "/v1/calendars/team/events/"+ev.ID, map[string]any{"summary": "Fine"}, "If-Match", header); r.Status != 200 {
			t.Errorf("If-Match %s: %d %s", header, r.Status, r.Body)
		}
	}
	if r := svc.do(t, "PATCH", "/v1/calendars/team/events/"+ev.ID, map[string]any{"summary": "x"}, "If-Match", "v2"); r.Status != 400 {
		t.Errorf("malformed If-Match: %d", r.Status)
	}
	if got, _, _ := svc.Store.getEvent(context.Background(), "team", ev.ID); got.Summary != "Fine" {
		t.Errorf("summary = %q: a refused patch must not change the event", got.Summary)
	}
}

func TestConcurrentPatchesWithTheSameIfMatchHaveOneWinner(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	for round := range 15 {
		ev := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(round, false)).event(t)
		rs := svc.race(t, 2, func(i int) (string, string, any, map[string]string) {
			start, end := slot(12 + round + i*40)
			return "PATCH", "/v1/calendars/team/events/" + ev.ID, map[string]any{"start": start, "end": end}, map[string]string{"If-Match": ev.etag()}
		})
		if got := statuses(rs); !slices.Equal(got, []int{200, 412}) {
			t.Fatalf("round %d: statuses %v, want [200 412]\n%s", round, got, describe(rs))
		}
		final, _, _ := svc.Store.getEvent(context.Background(), "team", ev.ID)
		if final.Version != 2 {
			t.Fatalf("round %d: version = %d, want exactly one update applied", round, final.Version)
		}
	}
}

func TestConcurrentPatchesWithoutIfMatchLoseAnUpdate(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	ev := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, false)).event(t)
	rs := svc.race(t, 2, func(i int) (string, string, any, map[string]string) {
		start, end := slot(20 + i)
		return "PATCH", "/v1/calendars/team/events/" + ev.ID, map[string]any{"start": start, "end": end}, nil
	})
	if got := statuses(rs); !slices.Equal(got, []int{200, 200}) {
		t.Fatalf("both unconditional patches should be accepted, got %v", got)
	}
	final, _, _ := svc.Store.getEvent(context.Background(), "team", ev.ID)
	if final.Version != 3 {
		t.Fatalf("version = %d, want both patches applied in sequence", final.Version)
	}
	// Both callers were told their reschedule succeeded; the event is in one place.
	a, b := rs[0].event(t), rs[1].event(t)
	if a.Start.Equal(b.Start) || (!final.Start.Equal(a.Start) && !final.Start.Equal(b.Start)) {
		t.Fatalf("final start %v after replies %v and %v", final.Start, a.Start, b.Start)
	}
}

func TestRequireIfMatchMakesUnconditionalPatchesFail(t *testing.T) {
	svc := newTestService(t, func(c *config, _ *store) { c.RequireIfMatch = true })
	svc.newCalendar(t, "team")
	ev := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true)).event(t)
	if r := svc.do(t, "PATCH", "/v1/calendars/team/events/"+ev.ID, map[string]any{"summary": "x"}); r.Status != 428 {
		t.Fatalf("status %d, want 428", r.Status)
	}
	if r := svc.do(t, "PATCH", "/v1/calendars/team/events/"+ev.ID, map[string]any{"summary": "x"}, "If-Match", ev.etag()); r.Status != 200 {
		t.Fatalf("with If-Match: %d", r.Status)
	}
}

func TestPatchIfSlotFreeExcludesTheEventItself(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	a := svc.do(t, "POST", "/v1/calendars/team/events", map[string]any{"summary": "A", "start": "2027-03-01T10:00:00Z", "end": "2027-03-01T11:00:00Z"}).event(t)
	svc.do(t, "POST", "/v1/calendars/team/events", map[string]any{"summary": "B", "start": "2027-03-01T12:00:00Z", "end": "2027-03-01T13:00:00Z"})
	patch := func(start, end string) int {
		return svc.do(t, "PATCH", "/v1/calendars/team/events/"+a.ID, map[string]any{"start": start, "end": end, "ifSlotFree": true}).Status
	}
	if got := patch("2027-03-01T10:15:00Z", "2027-03-01T11:15:00Z"); got != 200 {
		t.Errorf("shifting within its own slot: %d, want 200", got)
	}
	if got := patch("2027-03-01T12:30:00Z", "2027-03-01T13:30:00Z"); got != 409 {
		t.Errorf("moving onto another event: %d, want 409", got)
	}
	if got := patch("2027-03-01T14:00:00Z", "2027-03-01T13:00:00Z"); got != 400 {
		t.Errorf("end before start: %d, want 400", got)
	}
}

func TestDeleteHonoursIfMatch(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	ev := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true)).event(t)
	svc.do(t, "PATCH", "/v1/calendars/team/events/"+ev.ID, map[string]any{"summary": "Renamed"})
	if r := svc.do(t, "DELETE", "/v1/calendars/team/events/"+ev.ID, nil, "If-Match", ev.etag()); r.Status != 412 {
		t.Fatalf("stale delete: %d", r.Status)
	}
	if r := svc.do(t, "DELETE", "/v1/calendars/team/events/"+ev.ID, nil, "If-Match", `"v2"`); r.Status != 204 {
		t.Fatalf("delete: %d", r.Status)
	}
	if r := svc.do(t, "DELETE", "/v1/calendars/team/events/"+ev.ID, nil); r.Status != 404 {
		t.Fatalf("second delete: %d", r.Status)
	}
}

func TestListFilterAndFreeBusy(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	for _, h := range []int{9, 11, 15} {
		svc.do(t, "POST", "/v1/calendars/team/events", eventBody(h, false))
	}
	var list struct{ Items []event }
	r := svc.do(t, "GET", "/v1/calendars/team/events", nil)
	r.json(t, &list)
	if len(list.Items) != 3 || !list.Items[0].Start.Before(list.Items[1].Start) {
		t.Fatalf("list: %s", r.Body)
	}
	from, _ := slot(10)
	to, _ := slot(12)
	r = svc.do(t, "GET", "/v1/calendars/team/events?from="+from+"&to="+to, nil)
	r.json(t, &list)
	if len(list.Items) != 1 || list.Items[0].Start.Hour() != 11 {
		t.Fatalf("filtered list: %s", r.Body)
	}
	if r := svc.do(t, "GET", "/v1/calendars/team/events?from=yesterday", nil); r.Status != 400 {
		t.Fatalf("bad filter: %d", r.Status)
	}
	var fb struct{ Busy []span }
	start, _ := slot(8)
	_, end := slot(11)
	r = svc.do(t, "POST", "/v1/freebusy", map[string]string{"calendar": "team", "start": start, "end": end})
	r.json(t, &fb)
	if len(fb.Busy) != 2 {
		t.Fatalf("busy: %s", r.Body)
	}
	if r := svc.do(t, "POST", "/v1/freebusy", map[string]string{"calendar": "nope", "start": start, "end": end}); r.Status != 404 {
		t.Fatalf("freebusy unknown calendar: %d", r.Status)
	}
}

func TestPutCalendarResetsEventsAndKeys(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true), "Idempotency-Key", "k")
	svc.newCalendar(t, "team")
	if n := svc.eventCount(t, "team"); n != 0 {
		t.Fatalf("events after reset = %d", n)
	}
	// The key was cleared with the calendar, so it creates a new event.
	if r := svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true), "Idempotency-Key", "k"); r.Status != 201 || r.Header.Get("Idempotent-Replayed") != "" {
		t.Fatalf("after reset: %d %v", r.Status, r.Header)
	}
}

func TestCalendarLifecycle(t *testing.T) {
	svc := newTestService(t, nil)
	if r := svc.do(t, "PUT", "/v1/calendars/team", "{}"); r.Status != 204 {
		t.Fatalf("PUT with empty object: %d", r.Status)
	}
	if r := svc.do(t, "PUT", "/v1/calendars/team", nil); r.Status != 204 {
		t.Fatalf("PUT without body: %d", r.Status)
	}
	if r := svc.do(t, "PUT", "/v1/calendars/tz", map[string]string{"timeZone": "Europe/Berlin"}); r.Status != 204 {
		t.Fatalf("PUT with zone: %d", r.Status)
	}
	var cal map[string]string
	svc.do(t, "GET", "/v1/calendars/tz", nil).json(t, &cal)
	if cal["timeZone"] != "Europe/Berlin" {
		t.Fatalf("calendar: %v", cal)
	}
	if r := svc.do(t, "PUT", "/v1/calendars/bad", map[string]string{"timeZone": "Mars/Base"}); r.Status != 400 {
		t.Fatalf("unknown zone: %d", r.Status)
	}
	svc.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true))
	if r := svc.do(t, "DELETE", "/v1/calendars/team", nil); r.Status != 204 {
		t.Fatalf("delete: %d", r.Status)
	}
	if r := svc.do(t, "DELETE", "/v1/calendars/team", nil); r.Status != 404 {
		t.Fatalf("second delete: %d", r.Status)
	}
	if r := svc.do(t, "GET", "/v1/calendars/team/events", nil); r.Status != 404 {
		t.Fatalf("list after delete: %d", r.Status)
	}
	var n int
	if err := svc.Pool.QueryRow(context.Background(), "SELECT count(*) FROM events").Scan(&n); err != nil || n != 0 {
		t.Fatalf("events remain after calendar delete: %d %v", n, err)
	}
}

func TestRequestValidation(t *testing.T) {
	svc := newTestService(t, nil)
	svc.newCalendar(t, "team")
	long := make([]byte, maxSummaryLen+1)
	for i := range long {
		long[i] = 'x'
	}
	cases := []struct {
		name    string
		method  string
		path    string
		body    any
		headers []string
		want    int
	}{
		{"not json", "POST", "/v1/calendars/team/events", "{", nil, 400},
		{"unknown field", "POST", "/v1/calendars/team/events", `{"summary":"x","start":"2027-03-01T10:00:00Z","end":"2027-03-01T11:00:00Z","color":"red"}`, nil, 400},
		{"two documents", "POST", "/v1/calendars/team/events", `{"summary":"x","start":"2027-03-01T10:00:00Z","end":"2027-03-01T11:00:00Z"}{}`, nil, 400},
		{"missing summary", "POST", "/v1/calendars/team/events", map[string]any{"start": "2027-03-01T10:00:00Z", "end": "2027-03-01T11:00:00Z"}, nil, 400},
		{"summary too long", "POST", "/v1/calendars/team/events", map[string]any{"summary": string(long), "start": "2027-03-01T10:00:00Z", "end": "2027-03-01T11:00:00Z"}, nil, 400},
		{"end before start", "POST", "/v1/calendars/team/events", map[string]any{"summary": "x", "start": "2027-03-01T11:00:00Z", "end": "2027-03-01T10:00:00Z"}, nil, 400},
		{"missing times", "POST", "/v1/calendars/team/events", map[string]any{"summary": "x"}, nil, 400},
		{"bad timestamp", "POST", "/v1/calendars/team/events", map[string]any{"summary": "x", "start": "noon", "end": "later"}, nil, 400},
		{"key with space", "POST", "/v1/calendars/team/events", eventBody(1, false), []string{"Idempotency-Key", "a b"}, 400},
		{"key too long", "POST", "/v1/calendars/team/events", eventBody(1, false), []string{"Idempotency-Key", string(long) + string(long)}, 400},
		{"bad calendar name", "GET", "/v1/calendars/.hidden/events", nil, nil, 400},
		{"body too large", "POST", "/v1/calendars/team/events", string(make([]byte, maxBodyBytes+10)), nil, 413},
		{"empty patch", "PATCH", "/v1/calendars/team/events/evt_0001", "{}", nil, 400},
		{"patch missing event", "PATCH", "/v1/calendars/team/events/evt_9999", map[string]any{"summary": "x"}, nil, 404},
		{"unsupported method", "PUT", "/v1/calendars/team/events", "{}", nil, 405},
	}
	for _, tc := range cases {
		if r := svc.do(t, tc.method, tc.path, tc.body, tc.headers...); r.Status != tc.want {
			t.Errorf("%s: status %d, want %d (%s)", tc.name, r.Status, tc.want, r.Body)
		}
	}
	if n := svc.eventCount(t, "team"); n != 0 {
		t.Errorf("rejected requests created %d events", n)
	}
}

func TestResetEndpointIsGatedByConfiguration(t *testing.T) {
	disabled := newTestService(t, nil)
	disabled.newCalendar(t, "team")
	if r := disabled.do(t, "POST", "/v1/test/reset", nil); r.Status != http.StatusForbidden {
		t.Fatalf("disabled reset: %d", r.Status)
	}
	if r := disabled.do(t, "GET", "/v1/calendars/team", nil); r.Status != 200 {
		t.Fatalf("calendar vanished although reset was refused: %d", r.Status)
	}
	enabled := newTestService(t, func(c *config, _ *store) { c.EnableReset = true })
	enabled.newCalendar(t, "team")
	enabled.do(t, "POST", "/v1/calendars/team/events", eventBody(9, true), "Idempotency-Key", "k")
	if r := enabled.do(t, "POST", "/v1/test/reset", nil); r.Status != 204 {
		t.Fatalf("enabled reset: %d", r.Status)
	}
	if r := enabled.do(t, "GET", "/v1/calendars/team", nil); r.Status != 404 {
		t.Fatalf("calendar survived reset: %d", r.Status)
	}
	var keys int
	if err := enabled.Pool.QueryRow(context.Background(), "SELECT count(*) FROM idempotency_keys").Scan(&keys); err != nil || keys != 0 {
		t.Fatalf("idempotency keys after reset: %d %v", keys, err)
	}
}

func TestHealthEndpoints(t *testing.T) {
	svc := newTestService(t, nil)
	for _, p := range []string{"/healthz", "/readyz"} {
		if r := svc.do(t, "GET", p, nil); r.Status != 204 {
			t.Errorf("%s: %d", p, r.Status)
		}
	}
	svc.Pool.Close()
	if r := svc.do(t, "GET", "/readyz", nil); r.Status != 503 {
		t.Errorf("readyz with the database closed: %d, want 503", r.Status)
	}
}

func TestRetryStopsOnNonRetryableErrorsAndSucceedsAfterConflicts(t *testing.T) {
	serialization := &pgconn.PgError{Code: "40001"}
	var calls atomic.Int32
	err := retry(context.Background(), txRetryBudget, func() error {
		if calls.Add(1) < 4 {
			return serialization
		}
		return nil
	})
	if err != nil || calls.Load() != 4 {
		t.Fatalf("err=%v calls=%d, want success on the 4th attempt", err, calls.Load())
	}

	calls.Store(0)
	boom := errors.New("syntax error")
	if err := retry(context.Background(), txRetryBudget, func() error { calls.Add(1); return boom }); !errors.Is(err, boom) || calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d: a non-retryable error must not be retried", err, calls.Load())
	}

	calls.Store(0)
	budget := 60 * time.Millisecond
	began := time.Now()
	err = retry(context.Background(), budget, func() error { calls.Add(1); return serialization })
	if !errors.Is(err, errSerialization) || calls.Load() < 2 {
		t.Fatalf("err=%v calls=%d, want errSerialization after several attempts", err, calls.Load())
	}
	if spent := time.Since(began); spent > budget+txRetryMaxPause {
		t.Fatalf("retry ran for %v, want it to stop within its %v budget", spent, budget)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := retry(ctx, txRetryBudget, func() error { return serialization }); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled retry: %v", err)
	}
}

func TestRetryableClassification(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{&pgconn.PgError{Code: "40001"}, true},
		{&pgconn.PgError{Code: "40P01"}, true},
		{&pgconn.PgError{Code: "23505", ConstraintName: "idempotency_keys_pkey"}, true},
		{&pgconn.PgError{Code: "23505", ConstraintName: "events_pkey"}, false},
		{&pgconn.PgError{Code: "23503"}, false},
		{errors.New("plain"), false},
	}
	for _, tc := range cases {
		if got := retryable(tc.err); got != tc.want {
			t.Errorf("retryable(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestParseIfMatch(t *testing.T) {
	cases := []struct {
		in      []string
		present bool
		star    bool
		tags    []string
		bad     bool
	}{
		{in: nil},
		{in: []string{"*"}, present: true, star: true},
		{in: []string{`"a"`}, present: true, tags: []string{`"a"`}},
		{in: []string{`"a", W/"b" , "c,d"`}, present: true, tags: []string{`"a"`, `"c,d"`}},
		{in: []string{`"a"`, `"b"`}, present: true, tags: []string{`"a"`, `"b"`}},
		{in: []string{`a`}, bad: true},
		{in: []string{`"unterminated`}, bad: true},
	}
	for _, tc := range cases {
		pre, err := parseIfMatch(tc.in)
		if (err != nil) != tc.bad {
			t.Errorf("%q: err = %v", tc.in, err)
			continue
		}
		if tc.bad {
			continue
		}
		if pre.present != tc.present || pre.star != tc.star || !slices.Equal(pre.tags, tc.tags) {
			t.Errorf("%q: got %+v", tc.in, pre)
		}
	}
}

func TestEventETagFormat(t *testing.T) {
	if got := (event{Version: 7}).etag(); got != `"v7"` {
		t.Fatalf("etag = %s", got)
	}
}

// A retry cannot succeed until the conflicting transaction has finished
// committing: while that transaction is inside COMMIT, PostgreSQL fails every
// new attempt on its first write. The retries therefore have to outlast a
// commit that is waiting on a slow WAL flush.
func TestRetryOutlastsASlowConflictingCommit(t *testing.T) {
	serialization := &pgconn.PgError{Code: "40001"}
	committed := time.Now().Add(600 * time.Millisecond)
	var calls atomic.Int32
	err := retry(context.Background(), txRetryBudget, func() error {
		calls.Add(1)
		if time.Now().Before(committed) {
			return serialization
		}
		return nil
	})
	if err != nil {
		t.Fatalf("retry gave up after %d attempts while the conflicting commit was still in flight: %v", calls.Load(), err)
	}
}
