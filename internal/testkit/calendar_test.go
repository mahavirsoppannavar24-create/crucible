package testkit

import (
	"net/http"
	"strings"
	"testing"
)

// A repeated Idempotency-Key is answered from the record until the calendar
// is reset; after that the same key creates the event again.
func TestCalendarResetForgetsIdempotencyKeys(t *testing.T) {
	c := NewCalendar(t, CalendarOptions{})
	do := func(method, path, body string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(method, c.URL()+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if method == http.MethodPost {
			req.Header.Set("Idempotency-Key", "k-1")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp
	}
	create := `{"summary":"review","start":"2027-03-01T10:00:00Z","end":"2027-03-01T10:30:00Z"}`
	do(http.MethodPut, "/v1/calendars/a", "")
	do(http.MethodPost, "/v1/calendars/a/events", create)
	if r := do(http.MethodPost, "/v1/calendars/a/events", create); r.Header.Get("Idempotent-Replayed") != "true" || len(c.Events("a")) != 1 {
		t.Fatalf("repeated key: replayed=%q events=%d", r.Header.Get("Idempotent-Replayed"), len(c.Events("a")))
	}
	do(http.MethodPut, "/v1/calendars/a", "")
	if r := do(http.MethodPost, "/v1/calendars/a/events", create); r.StatusCode != http.StatusCreated || r.Header.Get("Idempotent-Replayed") != "" || len(c.Events("a")) != 1 {
		t.Fatalf("after reset: status=%d replayed=%q events=%d", r.StatusCode, r.Header.Get("Idempotent-Replayed"), len(c.Events("a")))
	}
}
