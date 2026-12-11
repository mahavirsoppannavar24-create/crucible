package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	_ "time/tzdata" // time zone validation must not depend on the host's zoneinfo
)

const (
	maxBodyBytes   = 1 << 20
	maxSummaryLen  = 200
	maxKeyLen      = 255
	maxCalendarLen = 128
)

var calendarName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// service is the HTTP API over the store.
type service struct {
	store *store
	cfg   config
	log   *slog.Logger
}

func (s *service) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.HandleFunc("PUT /v1/calendars/{cal}", s.putCalendar)
	mux.HandleFunc("GET /v1/calendars/{cal}", s.getCalendar)
	mux.HandleFunc("DELETE /v1/calendars/{cal}", s.deleteCalendar)
	mux.HandleFunc("GET /v1/calendars/{cal}/events", s.listEvents)
	mux.HandleFunc("POST /v1/calendars/{cal}/events", s.createEvent)
	mux.HandleFunc("GET /v1/calendars/{cal}/events/{id}", s.getEvent)
	mux.HandleFunc("PATCH /v1/calendars/{cal}/events/{id}", s.patchEvent)
	mux.HandleFunc("DELETE /v1/calendars/{cal}/events/{id}", s.deleteEvent)
	mux.HandleFunc("POST /v1/freebusy", s.freeBusy)
	mux.HandleFunc("POST /v1/test/reset", s.reset)
	return s.recoverer(s.logRequests(mux))
}

// statusRecorder captures the response status for the access log.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (s *service) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.log.Info("request", "method", r.Method, "path", r.URL.Path, "status", rec.status,
			"duration_ms", time.Since(start).Milliseconds(), "replayed", rec.Header().Get("Idempotent-Replayed") == "true")
	})
}

func (s *service) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler {
					panic(v)
				}
				s.log.Error("panic in handler", "panic", fmt.Sprint(v), "stack", string(debug.Stack()))
				writeOutcome(w, errorOutcome(http.StatusInternalServerError, "internal error"))
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func writeOutcome(w http.ResponseWriter, out outcome) {
	for k, v := range out.Headers {
		w.Header().Set(k, v)
	}
	if len(out.Body) > 0 {
		w.Header().Set("Content-Length", strconv.Itoa(len(out.Body)))
	}
	w.WriteHeader(out.Status)
	if len(out.Body) > 0 {
		_, _ = w.Write(out.Body)
	}
}

// fail maps a store error to a response. Cancelled requests get no body
// worth sending; serialization exhaustion is a retryable 503.
func (s *service) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, errSerialization):
		s.log.Warn("serialization retries exhausted", "path", r.URL.Path, "error", err)
		writeOutcome(w, jsonOutcome(http.StatusServiceUnavailable,
			map[string]string{"error": "temporarily unable to serialize concurrent requests; retry"},
			map[string]string{"Retry-After": "1"}))
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeOutcome(w, errorOutcome(http.StatusServiceUnavailable, "request cancelled"))
	default:
		s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
		writeOutcome(w, errorOutcome(http.StatusInternalServerError, "internal error"))
	}
}

// readBody reads a bounded request body.
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, *outcome) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			o := errorOutcome(http.StatusRequestEntityTooLarge, fmt.Sprintf("body exceeds %d bytes", maxBodyBytes))
			return nil, &o
		}
		o := errorOutcome(http.StatusBadRequest, "cannot read body")
		return nil, &o
	}
	return body, nil
}

// decodeStrict parses exactly one JSON document without unknown fields.
func decodeStrict(body []byte, v any) *outcome {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		o := errorOutcome(http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return &o
	}
	if dec.More() {
		o := errorOutcome(http.StatusBadRequest, "body must contain a single JSON document")
		return &o
	}
	return nil
}

// decode reads a JSON body strictly: one document, no unknown fields, bounded.
func decode(w http.ResponseWriter, r *http.Request, v any) *outcome {
	body, bad := readBody(w, r)
	if bad != nil {
		return bad
	}
	return decodeStrict(body, v)
}

func validCalendar(name string) bool {
	return len(name) <= maxCalendarLen && calendarName.MatchString(name)
}

func (s *service) calendarParam(w http.ResponseWriter, r *http.Request) (string, bool) {
	cal := r.PathValue("cal")
	if !validCalendar(cal) {
		writeOutcome(w, errorOutcome(http.StatusBadRequest, "invalid calendar name"))
		return "", false
	}
	return cal, true
}

func (s *service) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.ping(ctx); err != nil {
		writeOutcome(w, errorOutcome(http.StatusServiceUnavailable, "database unreachable"))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *service) putCalendar(w http.ResponseWriter, r *http.Request) {
	cal, ok := s.calendarParam(w, r)
	if !ok {
		return
	}
	var body struct {
		TimeZone string `json:"timeZone"`
	}
	raw, bad := readBody(w, r)
	if bad != nil {
		writeOutcome(w, *bad)
		return
	}
	// The body is optional: a bare PUT creates (or resets) a UTC calendar.
	if len(bytes.TrimSpace(raw)) > 0 {
		if bad := decodeStrict(raw, &body); bad != nil {
			writeOutcome(w, *bad)
			return
		}
	}
	tz := body.TimeZone
	if tz == "" {
		tz = "UTC"
	}
	if _, err := time.LoadLocation(tz); err != nil {
		writeOutcome(w, errorOutcome(http.StatusBadRequest, "unknown timeZone "+strconv.Quote(tz)))
		return
	}
	if err := s.store.putCalendar(r.Context(), cal, tz); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *service) getCalendar(w http.ResponseWriter, r *http.Request) {
	cal, ok := s.calendarParam(w, r)
	if !ok {
		return
	}
	tz, found, err := s.store.getCalendarTZ(r.Context(), cal)
	switch {
	case err != nil:
		s.fail(w, r, err)
	case !found:
		writeOutcome(w, errorOutcome(http.StatusNotFound, "calendar not found"))
	default:
		writeOutcome(w, jsonOutcome(http.StatusOK, map[string]string{"name": cal, "timeZone": tz}, nil))
	}
}

func (s *service) deleteCalendar(w http.ResponseWriter, r *http.Request) {
	cal, ok := s.calendarParam(w, r)
	if !ok {
		return
	}
	found, err := s.store.deleteCalendar(r.Context(), cal)
	switch {
	case err != nil:
		s.fail(w, r, err)
	case !found:
		writeOutcome(w, errorOutcome(http.StatusNotFound, "calendar not found"))
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func parseOptionalTime(q map[string][]string, name string) (time.Time, error) {
	vs := q[name]
	if len(vs) == 0 || vs[0] == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, vs[0])
	if err != nil {
		return time.Time{}, fmt.Errorf("query %q must be an RFC 3339 timestamp", name)
	}
	return t.UTC(), nil
}

func (s *service) listEvents(w http.ResponseWriter, r *http.Request) {
	cal, ok := s.calendarParam(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	from, err1 := parseOptionalTime(q, "from")
	to, err2 := parseOptionalTime(q, "to")
	if err := errors.Join(err1, err2); err != nil {
		writeOutcome(w, errorOutcome(http.StatusBadRequest, err.Error()))
		return
	}
	items, found, err := s.store.listEvents(r.Context(), cal, from, to)
	switch {
	case err != nil:
		s.fail(w, r, err)
	case !found:
		writeOutcome(w, errorOutcome(http.StatusNotFound, "calendar not found"))
	default:
		writeOutcome(w, jsonOutcome(http.StatusOK, map[string]any{"items": items}, nil))
	}
}

// idempotencyKey validates the Idempotency-Key header: optional, printable
// ASCII, bounded.
func idempotencyKey(r *http.Request) (string, *outcome) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		return "", nil
	}
	if len(key) > maxKeyLen {
		o := errorOutcome(http.StatusBadRequest, "Idempotency-Key is longer than 255 characters")
		return "", &o
	}
	for i := range len(key) {
		if key[i] < 0x21 || key[i] > 0x7e {
			o := errorOutcome(http.StatusBadRequest, "Idempotency-Key must be printable ASCII without spaces")
			return "", &o
		}
	}
	return key, nil
}

func validateSummary(s string) string {
	switch {
	case strings.TrimSpace(s) == "":
		return "summary is required"
	case utf8.RuneCountInString(s) > maxSummaryLen:
		return fmt.Sprintf("summary is longer than %d characters", maxSummaryLen)
	}
	return ""
}

func (s *service) createEvent(w http.ResponseWriter, r *http.Request) {
	cal, ok := s.calendarParam(w, r)
	if !ok {
		return
	}
	key, bad := idempotencyKey(r)
	if bad != nil {
		writeOutcome(w, *bad)
		return
	}
	var req createRequest
	if bad := decode(w, r, &req); bad != nil {
		writeOutcome(w, *bad)
		return
	}
	req.Start, req.End = req.Start.UTC().Truncate(time.Microsecond), req.End.UTC().Truncate(time.Microsecond)
	if msg := validateSummary(req.Summary); msg != "" {
		writeOutcome(w, errorOutcome(http.StatusBadRequest, msg))
		return
	}
	if req.Start.IsZero() || !req.End.After(req.Start) {
		writeOutcome(w, errorOutcome(http.StatusBadRequest, "start and end are required and end must be after start"))
		return
	}
	out, err := s.store.createEvent(r.Context(), cal, key, req)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeOutcome(w, out)
}

func (s *service) getEvent(w http.ResponseWriter, r *http.Request) {
	cal, ok := s.calendarParam(w, r)
	if !ok {
		return
	}
	ev, found, err := s.store.getEvent(r.Context(), cal, r.PathValue("id"))
	switch {
	case err != nil:
		s.fail(w, r, err)
	case !found:
		writeOutcome(w, errorOutcome(http.StatusNotFound, "event not found"))
	default:
		writeOutcome(w, jsonOutcome(http.StatusOK, ev, map[string]string{"ETag": ev.etag()}))
	}
}

// parseIfMatch parses RFC 9110 section 13.1.1: "*" or a list of entity-tags.
// Weak tags never match (If-Match uses strong comparison), so they are kept
// out of the list.
func parseIfMatch(values []string) (precondition, error) {
	if len(values) == 0 {
		return precondition{}, nil
	}
	pre := precondition{present: true}
	for _, line := range values {
		rest := strings.TrimSpace(line)
		if rest == "*" {
			pre.star = true
			continue
		}
		for rest != "" {
			rest = strings.TrimLeft(rest, " \t,")
			if rest == "" {
				break
			}
			weak := strings.HasPrefix(rest, "W/")
			rest = strings.TrimPrefix(rest, "W/")
			if !strings.HasPrefix(rest, `"`) {
				return precondition{}, fmt.Errorf("malformed If-Match header")
			}
			end := strings.IndexByte(rest[1:], '"')
			if end < 0 {
				return precondition{}, fmt.Errorf("malformed If-Match header")
			}
			if !weak {
				pre.tags = append(pre.tags, rest[:end+2])
			}
			rest = rest[end+2:]
		}
	}
	return pre, nil
}

func (s *service) patchEvent(w http.ResponseWriter, r *http.Request) {
	cal, ok := s.calendarParam(w, r)
	if !ok {
		return
	}
	pre, err := parseIfMatch(r.Header.Values("If-Match"))
	if err != nil {
		writeOutcome(w, errorOutcome(http.StatusBadRequest, err.Error()))
		return
	}
	if !pre.present && s.cfg.RequireIfMatch {
		writeOutcome(w, errorOutcome(http.StatusPreconditionRequired, "If-Match is required; GET the event and send its ETag"))
		return
	}
	var req patchRequest
	if bad := decode(w, r, &req); bad != nil {
		writeOutcome(w, *bad)
		return
	}
	if req.empty() {
		writeOutcome(w, errorOutcome(http.StatusBadRequest, "patch must set at least one of summary, start, end"))
		return
	}
	if req.Summary != nil {
		if msg := validateSummary(*req.Summary); msg != "" {
			writeOutcome(w, errorOutcome(http.StatusBadRequest, msg))
			return
		}
	}
	for _, t := range []**time.Time{&req.Start, &req.End} {
		if *t != nil {
			v := (**t).UTC().Truncate(time.Microsecond)
			*t = &v
		}
	}
	out, err := s.store.patchEvent(r.Context(), cal, r.PathValue("id"), pre, req)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeOutcome(w, out)
}

func (s *service) deleteEvent(w http.ResponseWriter, r *http.Request) {
	cal, ok := s.calendarParam(w, r)
	if !ok {
		return
	}
	pre, err := parseIfMatch(r.Header.Values("If-Match"))
	if err != nil {
		writeOutcome(w, errorOutcome(http.StatusBadRequest, err.Error()))
		return
	}
	out, err := s.store.deleteEvent(r.Context(), cal, r.PathValue("id"), pre)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeOutcome(w, out)
}

func (s *service) freeBusy(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Calendar string    `json:"calendar"`
		Start    time.Time `json:"start"`
		End      time.Time `json:"end"`
	}
	if bad := decode(w, r, &req); bad != nil {
		writeOutcome(w, *bad)
		return
	}
	if !validCalendar(req.Calendar) || req.Start.IsZero() || !req.End.After(req.Start) {
		writeOutcome(w, errorOutcome(http.StatusBadRequest, "calendar, start and end are required and end must be after start"))
		return
	}
	busy, found, err := s.store.freeBusy(r.Context(), req.Calendar, req.Start.UTC(), req.End.UTC())
	switch {
	case err != nil:
		s.fail(w, r, err)
	case !found:
		writeOutcome(w, errorOutcome(http.StatusNotFound, "calendar not found"))
	default:
		writeOutcome(w, jsonOutcome(http.StatusOK, map[string]any{"busy": busy}, nil))
	}
}

func (s *service) reset(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.EnableReset {
		writeOutcome(w, errorOutcome(http.StatusForbidden, "reset is disabled; start the service with CALENDAR_ENABLE_RESET=1"))
		return
	}
	if err := s.store.reset(r.Context()); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
