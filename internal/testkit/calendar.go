package testkit

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// CalendarOptions configure the fake calendar service.
type CalendarOptions struct {
	// RaceWindow is slept between the free-slot check and the insert of a
	// conditional booking (ifSlotFree). Concurrent bookings that arrive
	// inside the window both succeed: the classic check-then-act race.
	RaceWindow time.Duration
	// IgnoreIdempotencyKey makes the service create a new event for every
	// POST, even when the Idempotency-Key header repeats.
	IgnoreIdempotencyKey bool
}

// CalendarEvent is one booked event.
type CalendarEvent struct {
	ID       string    `json:"id"`
	Calendar string    `json:"calendar"`
	Summary  string    `json:"summary"`
	Start    time.Time `json:"start"`
	End      time.Time `json:"end"`
}

// Calendar is an in-memory calendar API served over HTTP, used as a system
// of record in tests. Its API is the same shape as the example booking
// service:
//
//	PUT    /v1/calendars/{cal}                create or reset a calendar
//	DELETE /v1/calendars/{cal}                delete a calendar
//	GET    /v1/calendars/{cal}/events         {"items": [event]}
//	POST   /v1/calendars/{cal}/events         {summary, start, end, ifSlotFree} -> 201 event | 409
//	DELETE /v1/calendars/{cal}/events/{id}    204 | 404
//	POST   /v1/freebusy                       {calendar, start, end} -> {"busy": [{start, end}]}
//
// POST events honours the Idempotency-Key header: a repeated key returns the
// original response without creating another event. Keys are scoped to a
// calendar and forgotten when it is reset (PUT) or deleted: a re-executed
// trial that recreates its calendar must not be answered with responses
// about events that no longer exist.
type Calendar struct {
	Server   *httptest.Server
	opts     CalendarOptions
	requests atomic.Int64

	mu        sync.Mutex
	nextID    int
	calendars map[string]map[string]CalendarEvent
	idem      map[string]idemEntry
}

type idemEntry struct {
	status int
	body   []byte
}

// NewCalendar starts the service; it is closed when the test ends.
func NewCalendar(t testing.TB, opts CalendarOptions) *Calendar {
	c := &Calendar{opts: opts, calendars: map[string]map[string]CalendarEvent{}, idem: map[string]idemEntry{}}
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v1/calendars/{cal}", c.putCalendar)
	mux.HandleFunc("DELETE /v1/calendars/{cal}", c.deleteCalendar)
	mux.HandleFunc("GET /v1/calendars/{cal}/events", c.listEvents)
	mux.HandleFunc("POST /v1/calendars/{cal}/events", c.createEvent)
	mux.HandleFunc("DELETE /v1/calendars/{cal}/events/{id}", c.deleteEvent)
	mux.HandleFunc("POST /v1/freebusy", c.freeBusy)
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.requests.Add(1)
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(c.Server.Close)
	return c
}

// URL is the service base URL.
func (c *Calendar) URL() string { return c.Server.URL }

// Requests returns the number of requests received.
func (c *Calendar) Requests() int64 { return c.requests.Load() }

// Events returns the events of a calendar ordered by start then id.
func (c *Calendar) Events(cal string) []CalendarEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]CalendarEvent, 0, len(c.calendars[cal]))
	for _, e := range c.calendars[cal] {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Start.Equal(out[j].Start) {
			return out[i].Start.Before(out[j].Start)
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func writeJSON(w http.ResponseWriter, status int, v any) []byte {
	b, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
	return b
}

func (c *Calendar) putCalendar(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	c.calendars[r.PathValue("cal")] = map[string]CalendarEvent{}
	c.forgetKeys(r.PathValue("cal"))
	c.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (c *Calendar) deleteCalendar(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	_, ok := c.calendars[r.PathValue("cal")]
	delete(c.calendars, r.PathValue("cal"))
	c.forgetKeys(r.PathValue("cal"))
	c.mu.Unlock()
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "calendar not found"})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// forgetKeys drops the idempotency keys of cal. c.mu must be held.
func (c *Calendar) forgetKeys(cal string) {
	prefix := cal + "\x00"
	for k := range c.idem {
		if strings.HasPrefix(k, prefix) {
			delete(c.idem, k)
		}
	}
}

func (c *Calendar) listEvents(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	_, ok := c.calendars[r.PathValue("cal")]
	c.mu.Unlock()
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "calendar not found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": c.Events(r.PathValue("cal"))})
}

type createRequest struct {
	Summary    string    `json:"summary"`
	Start      time.Time `json:"start"`
	End        time.Time `json:"end"`
	IfSlotFree bool      `json:"ifSlotFree"`
}

func (c *Calendar) createEvent(w http.ResponseWriter, r *http.Request) {
	cal := r.PathValue("cal")
	key := r.Header.Get("Idempotency-Key")
	if key != "" && !c.opts.IgnoreIdempotencyKey {
		c.mu.Lock()
		prev, ok := c.idem[cal+"\x00"+key]
		c.mu.Unlock()
		if ok {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Idempotent-Replayed", "true")
			w.WriteHeader(prev.status)
			_, _ = w.Write(prev.body)
			return
		}
	}
	var req createRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Start.IsZero() || !req.End.After(req.Start) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid event"})
		return
	}
	if req.IfSlotFree {
		if c.busy(cal, req.Start, req.End) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "slot is not free"})
			return
		}
		if c.opts.RaceWindow > 0 {
			time.Sleep(c.opts.RaceWindow)
		}
	}
	c.mu.Lock()
	evs, ok := c.calendars[cal]
	if !ok {
		c.mu.Unlock()
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "calendar not found"})
		return
	}
	c.nextID++
	ev := CalendarEvent{ID: fmt.Sprintf("evt_%04d", c.nextID), Calendar: cal, Summary: req.Summary, Start: req.Start.UTC(), End: req.End.UTC()}
	evs[ev.ID] = ev
	c.mu.Unlock()
	body := writeJSON(w, http.StatusCreated, ev)
	if key != "" && !c.opts.IgnoreIdempotencyKey {
		c.mu.Lock()
		c.idem[cal+"\x00"+key] = idemEntry{status: http.StatusCreated, body: body}
		c.mu.Unlock()
	}
}

func (c *Calendar) busy(cal string, start, end time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range c.calendars[cal] {
		if e.Start.Before(end) && start.Before(e.End) {
			return true
		}
	}
	return false
}

func (c *Calendar) deleteEvent(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	evs := c.calendars[r.PathValue("cal")]
	_, ok := evs[r.PathValue("id")]
	delete(evs, r.PathValue("id"))
	c.mu.Unlock()
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "event not found"})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *Calendar) freeBusy(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Calendar string    `json:"calendar"`
		Start    time.Time `json:"start"`
		End      time.Time `json:"end"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request"})
		return
	}
	type span struct {
		Start time.Time `json:"start"`
		End   time.Time `json:"end"`
	}
	busy := []span{}
	for _, e := range c.Events(req.Calendar) {
		if e.Start.Before(req.End) && req.Start.Before(e.End) {
			busy = append(busy, span{e.Start, e.End})
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"busy": busy})
}
