package main

import (
	"net/http"
	"testing"

	"github.com/crucible-verify/crucible/internal/testkit"
)

// The behaviour that clients of internal/testkit's calendar fake rely on must
// be identical in the real service, so scripted tests and the example project
// can use either.
func commonAPI(t *testing.T, base string) {
	t.Helper()
	client := http.DefaultClient
	do := func(method, path string, body any, headers map[string]string) reply {
		t.Helper()
		r, err := doRequest(client, method, base+path, body, headers)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		return r
	}
	if r := do("PUT", "/v1/calendars/team", map[string]string{"timeZone": "UTC"}, nil); r.Status != 204 {
		t.Fatalf("PUT calendar: %d", r.Status)
	}
	create := func(start, end string, free bool, key string) reply {
		h := map[string]string{}
		if key != "" {
			h["Idempotency-Key"] = key
		}
		return do("POST", "/v1/calendars/team/events", map[string]any{"summary": "Sync", "start": start, "end": end, "ifSlotFree": free}, h)
	}
	first := create("2027-03-01T10:00:00Z", "2027-03-01T11:00:00Z", true, "k")
	if first.Status != 201 {
		t.Fatalf("create: %d %s", first.Status, first.Body)
	}
	var ev struct {
		ID, Calendar, Summary string
		Start, End            string
	}
	first.json(t, &ev)
	if ev.ID == "" || ev.Calendar != "team" || ev.Summary != "Sync" || ev.Start != "2027-03-01T10:00:00Z" || ev.End != "2027-03-01T11:00:00Z" {
		t.Fatalf("event shape: %s", first.Body)
	}
	if r := create("2027-03-01T10:30:00Z", "2027-03-01T11:30:00Z", true, ""); r.Status != 409 {
		t.Fatalf("conflicting conditional create: %d", r.Status)
	}
	replay := create("2027-03-01T10:00:00Z", "2027-03-01T11:00:00Z", true, "k")
	if replay.Status != 201 || string(replay.Body) != string(first.Body) || replay.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("idempotent replay: %d %s", replay.Status, replay.Body)
	}
	if r := create("2027-03-01T11:00:00Z", "2027-03-01T10:00:00Z", false, ""); r.Status != 400 {
		t.Fatalf("invalid event: %d", r.Status)
	}
	var list struct{ Items []struct{ ID string } }
	do("GET", "/v1/calendars/team/events", nil, nil).json(t, &list)
	if len(list.Items) != 1 || list.Items[0].ID != ev.ID {
		t.Fatalf("list: %+v", list)
	}
	var fb struct{ Busy []struct{ Start, End string } }
	do("POST", "/v1/freebusy", map[string]string{"calendar": "team", "start": "2027-03-01T00:00:00Z", "end": "2027-03-02T00:00:00Z"}, nil).json(t, &fb)
	if len(fb.Busy) != 1 || fb.Busy[0].Start != "2027-03-01T10:00:00Z" {
		t.Fatalf("freebusy: %+v", fb)
	}
	if r := do("DELETE", "/v1/calendars/team/events/"+ev.ID, nil, nil); r.Status != 204 {
		t.Fatalf("delete event: %d", r.Status)
	}
	if r := do("DELETE", "/v1/calendars/team/events/"+ev.ID, nil, nil); r.Status != 404 {
		t.Fatalf("delete missing event: %d", r.Status)
	}
	if r := do("DELETE", "/v1/calendars/team", nil, nil); r.Status != 204 {
		t.Fatalf("delete calendar: %d", r.Status)
	}
	if r := do("GET", "/v1/calendars/team/events", nil, nil); r.Status != 404 {
		t.Fatalf("list deleted calendar: %d", r.Status)
	}
}

func TestSharedAPIMatchesTheTestkitFake(t *testing.T) {
	t.Run("fake", func(t *testing.T) {
		commonAPI(t, testkit.NewCalendar(t, testkit.CalendarOptions{}).URL())
	})
	t.Run("service", func(t *testing.T) {
		commonAPI(t, newTestService(t, nil).URL)
	})
}
