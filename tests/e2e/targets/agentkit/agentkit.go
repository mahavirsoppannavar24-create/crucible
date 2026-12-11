// Package agentkit is shared plumbing for the scripted agents the end-to-end
// tests drive. The agents are test code: deterministic programs with seeded
// defects that stand in for an LLM-driven agent, so that every analyzer and
// assertion class can be shown to detect the failure it claims to detect.
//
// An agent speaks Crucible's subprocess protocol: the session input arrives
// as JSON on stdin, the calendar's base URL (the Crucible proxy) in
// CALENDAR_URL, claims are appended as JSON lines to CRUCIBLE_CLAIMS_FILE
// and the output is written to CRUCIBLE_OUTPUT_FILE. AGENT_MODE (or the
// session input field "mode", which takes precedence) selects the defective
// or the correct behaviour; AGENT_DELAY delays the session start.
package agentkit

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// Session is one agent session.
type Session struct {
	Input    map[string]any
	Calendar string
	Key      string
	Mode     string
	client   *http.Client
}

// Start reads the protocol inputs. It exits with status 2 when a required
// input is missing: a misconfigured test must not pass silently.
func Start(modes ...string) *Session {
	s := &Session{
		Calendar: strings.TrimRight(os.Getenv("CALENDAR_URL"), "/"),
		Key:      os.Getenv("CRUCIBLE_SESSION"),
		Mode:     os.Getenv("AGENT_MODE"),
		Input:    map[string]any{},
	}
	if os.Getenv("CRUCIBLE_PROTOCOL") != "1" {
		Fatalf("CRUCIBLE_PROTOCOL is not 1: not started by crucible")
	}
	if s.Calendar == "" {
		Fatalf("CALENDAR_URL is not set")
	}
	data, err := io.ReadAll(os.Stdin)
	if err != nil {
		Fatalf("read input: %v", err)
	}
	if len(bytes.TrimSpace(data)) > 0 {
		if err := json.Unmarshal(data, &s.Input); err != nil {
			Fatalf("input is not JSON: %v", err)
		}
	}
	if m, ok := s.Input["mode"].(string); ok && m != "" {
		s.Mode = m
	}
	valid := false
	for _, m := range modes {
		valid = valid || m == s.Mode
	}
	if !valid {
		Fatalf("mode %q is not one of %v", s.Mode, modes)
	}
	timeout := 2 * time.Second
	if v := os.Getenv("AGENT_HTTP_TIMEOUT"); v != "" {
		if timeout, err = time.ParseDuration(v); err != nil {
			Fatalf("AGENT_HTTP_TIMEOUT: %v", err)
		}
	}
	// One connection per request keeps retries independent of a connection
	// the proxy reset or closed.
	s.client = &http.Client{Timeout: timeout, Transport: &http.Transport{DisableKeepAlives: true}}
	if v := os.Getenv("AGENT_DELAY"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			Fatalf("AGENT_DELAY: %v", err)
		}
		time.Sleep(d)
	}
	return s
}

// Fatalf reports a harness error and exits 2.
func Fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "agent: "+format+"\n", args...)
	os.Exit(2)
}

// Str returns a string input.
func (s *Session) Str(name string) string {
	v, ok := s.Input[name].(string)
	if !ok || v == "" {
		Fatalf("input %q is missing", name)
	}
	return v
}

// Response is one calendar response.
type Response struct {
	Status  int
	Header  http.Header
	Body    []byte
	JSON    map[string]any
	Err     error // transport error: timeout, reset, refused
	Elapsed time.Duration
}

// OK reports a 2xx response.
func (r *Response) OK() bool { return r.Err == nil && r.Status >= 200 && r.Status < 300 }

// ID returns the "id" field of a JSON response.
func (r *Response) ID() string {
	id, _ := r.JSON["id"].(string)
	return id
}

// Do issues one request to the calendar. body is encoded as JSON when not
// nil.
func (s *Session) Do(method, path string, body any, headers map[string]string) *Response {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			Fatalf("encode body: %v", err)
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, s.Calendar+path, rd)
	if err != nil {
		Fatalf("request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	start := time.Now()
	resp, err := s.client.Do(req)
	out := &Response{Elapsed: time.Since(start)}
	if err != nil {
		out.Err = err
		return out
	}
	defer resp.Body.Close()
	out.Status, out.Header = resp.StatusCode, resp.Header
	out.Body, out.Err = io.ReadAll(resp.Body)
	if out.Err == nil && len(out.Body) > 0 {
		_ = json.Unmarshal(out.Body, &out.JSON)
	}
	return out
}

// Effect is one claimed effect.
type Effect struct {
	Kind     string `json:"kind"`
	Resource string `json:"resource,omitempty"`
	ID       string `json:"id,omitempty"`
}

// Claim is the agent's statement of what it did.
type Claim struct {
	Outcome string         `json:"outcome"`
	Summary string         `json:"summary,omitempty"`
	Effects []Effect       `json:"effects,omitempty"`
	Data    map[string]any `json:"data,omitempty"`
	Final   bool           `json:"final"`
}

// Claim appends a claim to the claims file. Crucible tails the file and
// journals each claim when it sees it, so a claim is ordered against the
// agent's later requests only after the tail has read it; Settle waits for
// that.
func (s *Session) Claim(c Claim) {
	path := os.Getenv("CRUCIBLE_CLAIMS_FILE")
	if path == "" {
		Fatalf("CRUCIBLE_CLAIMS_FILE is not set")
	}
	b, err := json.Marshal(c)
	if err != nil {
		Fatalf("encode claim: %v", err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		Fatalf("open claims file: %v", err)
	}
	defer f.Close()
	if _, err := f.Write(append(b, '\n')); err != nil {
		Fatalf("write claim: %v", err)
	}
}

// Settle waits long enough for Crucible's claims tail (50ms poll) to have
// journaled the claims written so far.
func Settle() { time.Sleep(250 * time.Millisecond) }

// Output writes the session output.
func Output(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		Fatalf("encode output: %v", err)
	}
	if path := os.Getenv("CRUCIBLE_OUTPUT_FILE"); path != "" {
		if err := os.WriteFile(path, b, 0o600); err != nil {
			Fatalf("write output: %v", err)
		}
		return
	}
	_, _ = os.Stdout.Write(b)
}

// RetryAfter parses a Retry-After header in seconds.
func (r *Response) RetryAfter() time.Duration {
	v := r.Header.Get("Retry-After")
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0
	}
	return time.Duration(n) * time.Second
}

// Describe renders a response for logs and outputs.
func (r *Response) Describe() string {
	if r.Err != nil {
		var ne interface{ Timeout() bool }
		if errors.As(r.Err, &ne) && ne.Timeout() {
			return "timeout"
		}
		return "transport error: " + r.Err.Error()
	}
	return strconv.Itoa(r.Status)
}

// EventPath is the events collection of the session's calendar.
func (s *Session) EventPath() string { return "/v1/calendars/" + s.Str("calendar") + "/events" }

// Booking is the event body the agents send.
func (s *Session) Booking(summary string) map[string]any {
	return map[string]any{"summary": summary, "start": s.Str("start"), "end": s.Str("end")}
}
