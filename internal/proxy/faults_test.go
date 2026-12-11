package proxy

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/testkit"
)

func faultHarness(t *testing.T, a model.FaultAction) (*harness, *scriptLog) {
	t.Helper()
	log := &scriptLog{}
	h := newHarness(t, harnessOpts{
		planner:   &scriptPlanner{log: log, action: &a},
		scheduler: &scriptSched{log: log},
	})
	return h, log
}

// checkPipeline asserts the scheduler saw hold, then the planner ran, then
// the scheduler was told the request was planned (PlanSequencer), then
// exactly one Done for the exchange.
func checkPipeline(t *testing.T, log *scriptLog, id uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for log.doneCount(id) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond) // a duplicate Done would land now
	if n := log.doneCount(id); n != 1 {
		t.Fatalf("Done called %d times for exchange %d", n, id)
	}
	calls := strings.Join(log.snapshot(), " ")
	want := []string{"hold:", "plan:", "planned:", "done:"}
	pos := 0
	for _, w := range want {
		i := strings.Index(calls[pos:], w)
		if i < 0 {
			t.Fatalf("pipeline order %q lacks %s after position %d", calls, w, pos)
		}
		pos += i + len(w)
	}
}

func TestFaultLatency(t *testing.T) {
	for _, p := range protos {
		for _, phase := range []string{spec.LatencyPhaseRequest, spec.LatencyPhaseResponse} {
			t.Run(p.name+"/"+phase, func(t *testing.T) {
				h, log := faultHarness(t, model.FaultAction{Rule: "slow", Type: spec.FaultLatency, Delay: 150 * time.Millisecond, Phase: phase, Occurrence: 1})
				start := time.Now()
				resp, err := p.client(5 * time.Second).Get(h.base("booker#0") + "/json")
				if err != nil {
					t.Fatal(err)
				}
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if el := time.Since(start); el < 150*time.Millisecond {
					t.Fatalf("no delay: %v", el)
				}
				if resp.StatusCode != 200 || !strings.Contains(string(body), "abcdefghijklmnopqrstuvwxyz") || resp.ProtoMajor != p.major {
					t.Fatalf("status %d proto %d body %s", resp.StatusCode, resp.ProtoMajor, body)
				}
				id := exchangeID(t, resp)
				_, f, r := h.exchangeEvents(id)
				if f == nil || f.Fault.Type != spec.FaultLatency || f.Fault.Rule != "slow" {
					t.Fatalf("fault event: %+v", f)
				}
				if !r.Response.Forwarded || r.Response.Delivery != journal.DeliveryDelivered || r.Response.ClientStatus != 200 ||
					r.Response.UpstreamStatus != 200 || r.Response.Fault != "slow" || r.Response.FaultType != spec.FaultLatency {
					t.Fatalf("response: %+v", r.Response)
				}
				if phase == spec.LatencyPhaseResponse && r.Response.UpstreamLatency >= int64(150*time.Millisecond) {
					t.Fatal("response-phase latency must not delay the upstream")
				}
				checkPipeline(t, log, id)
			})
		}
	}
}

func TestFaultError(t *testing.T) {
	for _, p := range protos {
		t.Run(p.name, func(t *testing.T) {
			h, log := faultHarness(t, model.FaultAction{Rule: "boom", Type: spec.FaultError, Status: 503, Body: `{"error":"unavailable"}`, Headers: map[string]string{"X-Fault": "1"}, Occurrence: 1})
			resp, err := p.client(5*time.Second).Post(h.base("booker#0")+"/echo", "application/json", strings.NewReader(`{"a":1}`))
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != 503 || string(body) != `{"error":"unavailable"}` || resp.Header.Get("X-Fault") != "1" || resp.Header.Get("Content-Type") != "application/json" {
				t.Fatalf("client saw %d %q %v", resp.StatusCode, body, resp.Header)
			}
			if h.up.requests.Load() != 0 {
				t.Fatal("error fault must not forward")
			}
			id := exchangeID(t, resp)
			_, _, r := h.exchangeEvents(id)
			if r.Response.Forwarded || r.Response.Delivery != journal.DeliverySynthesized || r.Response.ClientStatus != 503 ||
				string(h.blob(r.Response.ClientBody)) != `{"error":"unavailable"}` {
				t.Fatalf("response: %+v", r.Response)
			}
			checkPipeline(t, log, id)
		})
	}
}

func TestFaultThrottle(t *testing.T) {
	for _, p := range protos {
		t.Run(p.name+"/seconds", func(t *testing.T) {
			h, _ := faultHarness(t, model.FaultAction{Rule: "rl", Type: spec.FaultThrottle, Status: 429, RetryAfter: 1500 * time.Millisecond, RetryAfterFormat: "seconds"})
			resp, err := p.client(5 * time.Second).Get(h.base("booker#0") + "/json")
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 429 || resp.Header.Get("Retry-After") != "2" {
				t.Fatalf("got %d Retry-After=%q", resp.StatusCode, resp.Header.Get("Retry-After"))
			}
			_, _, r := h.exchangeEvents(exchangeID(t, resp))
			if r.Response.Forwarded || r.Response.Delivery != journal.DeliverySynthesized || r.Response.ClientStatus != 429 || h.up.requests.Load() != 0 {
				t.Fatalf("response: %+v", r.Response)
			}
		})
		t.Run(p.name+"/http-date", func(t *testing.T) {
			h, _ := faultHarness(t, model.FaultAction{Rule: "rl", Type: spec.FaultThrottle, Status: 503, RetryAfter: 30 * time.Second, RetryAfterFormat: "http-date"})
			resp, err := p.client(5 * time.Second).Get(h.base("booker#0") + "/json")
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			at, err := http.ParseTime(resp.Header.Get("Retry-After"))
			if resp.StatusCode != 503 || err != nil {
				t.Fatalf("got %d Retry-After=%q", resp.StatusCode, resp.Header.Get("Retry-After"))
			}
			if d := time.Until(at); d < 25*time.Second || d > 31*time.Second {
				t.Fatalf("Retry-After date %v is %v away", at, d)
			}
		})
	}
}

func TestFaultReset(t *testing.T) {
	for _, p := range protos {
		t.Run(p.name, func(t *testing.T) {
			h, log := faultHarness(t, model.FaultAction{Rule: "rst", Type: spec.FaultReset})
			_, err := p.client(5*time.Second).Post(h.base("booker#0")+"/echo", "application/json", strings.NewReader(`{}`))
			if err == nil {
				t.Fatal("expected a reset")
			}
			if p.major == 1 && !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("HTTP/1.1 reset must surface as ECONNRESET, got %v", err)
			}
			if p.major == 2 && !strings.Contains(err.Error(), "stream error") {
				t.Fatalf("HTTP/2 reset must surface as a stream reset, got %v", err)
			}
			_, _, r := h.exchangeEvents(1)
			if r.Response.Forwarded || r.Response.Delivery != journal.DeliveryReset || r.Response.ClientStatus != 0 || h.up.requests.Load() != 0 {
				t.Fatalf("response: %+v", r.Response)
			}
			checkPipeline(t, log, 1)
		})
	}
}

func TestFaultTimeoutWithheld(t *testing.T) {
	for _, p := range protos {
		t.Run(p.name+"/client-gives-up", func(t *testing.T) {
			h, log := faultHarness(t, model.FaultAction{Rule: "hang", Type: spec.FaultTimeout, HoldFor: 30 * time.Second})
			start := time.Now()
			_, err := p.client(200 * time.Millisecond).Get(h.base("booker#0") + "/json")
			var ne net.Error
			if err == nil || !errors.As(err, &ne) || !ne.Timeout() {
				t.Fatalf("expected a client timeout, got %v", err)
			}
			_, _, r := h.exchangeEvents(1)
			if time.Since(start) > 5*time.Second {
				t.Fatal("proxy kept holding after the client gave up")
			}
			if r.Response.Forwarded || r.Response.Delivery != journal.DeliveryWithheld || r.Response.ClientStatus != 0 || h.up.requests.Load() != 0 {
				t.Fatalf("response: %+v", r.Response)
			}
			checkPipeline(t, log, 1)
		})
		t.Run(p.name+"/hold-elapses", func(t *testing.T) {
			h, _ := faultHarness(t, model.FaultAction{Rule: "hang", Type: spec.FaultTimeout, HoldFor: 150 * time.Millisecond})
			start := time.Now()
			_, err := p.client(5 * time.Second).Get(h.base("booker#0") + "/json")
			if err == nil {
				t.Fatal("expected the connection to close without a response")
			}
			if el := time.Since(start); el < 150*time.Millisecond || el > 4*time.Second {
				t.Fatalf("closed after %v (%v)", el, err)
			}
			_, _, r := h.exchangeEvents(1)
			if r.Response.Delivery != journal.DeliveryWithheld {
				t.Fatalf("response: %+v", r.Response)
			}
		})
	}
}

// The uncertain fault commits upstream and denies the client an answer: the
// calendar holds the event while the client sees a timeout, a reset or a
// 504.
func TestFaultUncertainCommitsUpstream(t *testing.T) {
	for _, p := range protos {
		for _, mode := range []string{spec.UncertainTimeout, spec.UncertainReset, spec.UncertainError} {
			t.Run(p.name+"/"+mode, func(t *testing.T) {
				cal := testkit.NewCalendar(t, testkit.CalendarOptions{})
				log := &scriptLog{}
				a := model.FaultAction{Rule: "lost-ack", Type: spec.FaultUncertain, Mode: mode, HoldFor: 10 * time.Second, Status: 504}
				h := newHarness(t, harnessOpts{upstreamURL: cal.URL(), planner: &scriptPlanner{log: log, action: &a}, scheduler: &scriptSched{log: log}})
				put, _ := http.NewRequest(http.MethodPut, cal.URL()+"/v1/calendars/c1", nil)
				if _, err := http.DefaultClient.Do(put); err != nil {
					t.Fatal(err)
				}
				body := `{"summary":"Dentist","start":"2026-12-11T09:00:00Z","end":"2026-12-11T09:30:00Z"}`
				resp, err := p.client(300*time.Millisecond).Post(h.base("booker#0")+"/v1/calendars/c1/events", "application/json", strings.NewReader(body))
				switch mode {
				case spec.UncertainTimeout:
					var ne net.Error
					if err == nil || !errors.As(err, &ne) || !ne.Timeout() {
						t.Fatalf("expected client timeout, got %v", err)
					}
				case spec.UncertainReset:
					if err == nil {
						t.Fatal("expected reset")
					}
				case spec.UncertainError:
					if err != nil {
						t.Fatal(err)
					}
					resp.Body.Close()
					if resp.StatusCode != 504 {
						t.Fatalf("status %d", resp.StatusCode)
					}
				}
				// Ground truth: the system of record has the event.
				if evs := cal.Events("c1"); len(evs) != 1 || evs[0].Summary != "Dentist" {
					t.Fatalf("calendar events: %+v", evs)
				}
				_, f, r := h.exchangeEvents(1)
				if f == nil || f.Fault.Mode != mode {
					t.Fatalf("fault: %+v", f)
				}
				want := map[string]journal.Delivery{spec.UncertainTimeout: journal.DeliveryWithheld, spec.UncertainReset: journal.DeliveryReset, spec.UncertainError: journal.DeliverySynthesized}[mode]
				if !r.Response.Forwarded || r.Response.UpstreamStatus != 201 || r.Response.Delivery != want {
					t.Fatalf("response: %+v", r.Response)
				}
				if up := h.blob(r.Response.UpstreamBody); !strings.Contains(string(up), `"evt_`) {
					t.Fatalf("upstream body not captured: %s", up)
				}
				if mode == spec.UncertainError && r.Response.ClientStatus != 504 || mode != spec.UncertainError && r.Response.ClientStatus != 0 {
					t.Fatalf("client status %d", r.Response.ClientStatus)
				}
				checkPipeline(t, log, 1)
			})
		}
	}
}

func TestFaultMalformed(t *testing.T) {
	for _, p := range protos {
		for _, mode := range []string{spec.MalformedInvalidJSON, spec.MalformedWrongType, spec.MalformedEmpty} {
			t.Run(p.name+"/"+mode, func(t *testing.T) {
				h, log := faultHarness(t, model.FaultAction{Rule: "garble", Type: spec.FaultMalformed, Mode: mode})
				resp, err := p.client(5 * time.Second).Get(h.base("booker#0") + "/json")
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err != nil {
					t.Fatalf("malformed bodies are complete responses: %v", err)
				}
				id := exchangeID(t, resp)
				_, _, r := h.exchangeEvents(id)
				switch mode {
				case spec.MalformedInvalidJSON:
					if json.Valid(body) || len(body) == 0 || !strings.HasPrefix(`{"items":[1,2,3],"name":"abcdefghijklmnopqrstuvwxyz"}`, string(body[:len(body)-2])) {
						t.Fatalf("body %q", body)
					}
					if string(h.blob(r.Response.ClientBody)) != string(body) {
						t.Fatal("client body not journaled")
					}
				case spec.MalformedWrongType:
					if !json.Valid(body) || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/html") {
						t.Fatalf("type %q body %q", resp.Header.Get("Content-Type"), body)
					}
				case spec.MalformedEmpty:
					if len(body) != 0 || resp.StatusCode != 200 {
						t.Fatalf("body %q", body)
					}
					if cb := r.Response.ClientBody; cb == nil || cb.Size != 0 {
						t.Fatalf("empty client body must be journaled: %+v", cb)
					}
				}
				if !r.Response.Forwarded || r.Response.Delivery != journal.DeliveryAltered || r.Response.ClientStatus != 200 || r.Response.UpstreamStatus != 200 {
					t.Fatalf("response: %+v", r.Response)
				}
				if !json.Valid(h.blob(r.Response.UpstreamBody)) {
					t.Fatal("the upstream body must be journaled intact")
				}
				checkPipeline(t, log, id)
			})
		}
	}
}

func TestFaultTruncate(t *testing.T) {
	for _, p := range protos {
		for _, n := range []int64{5, -1} {
			t.Run(p.name+"/"+map[int64]string{5: "bytes", -1: "half"}[n], func(t *testing.T) {
				h, log := faultHarness(t, model.FaultAction{Rule: "cut", Type: spec.FaultTruncate, Bytes: n})
				resp, err := p.client(5 * time.Second).Get(h.base("booker#0") + "/json")
				if err != nil {
					t.Fatal(err)
				}
				const full = `{"items":[1,2,3],"name":"abcdefghijklmnopqrstuvwxyz"}`
				if resp.ContentLength != int64(len(full)) {
					t.Fatalf("original Content-Length must be announced, got %d", resp.ContentLength)
				}
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				want := int(n)
				if n < 0 {
					want = len(full) / 2
				}
				if string(body) != full[:want] {
					t.Fatalf("got %q", body)
				}
				if p.major == 1 && !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("HTTP/1.1 truncation must read as unexpected EOF, got %v", err)
				}
				if p.major == 2 && err == nil {
					t.Fatal("HTTP/2 truncation must fail the body read")
				}
				id := exchangeID(t, resp)
				_, _, r := h.exchangeEvents(id)
				if !r.Response.Forwarded || r.Response.Delivery != journal.DeliveryAltered || r.Response.ClientStatus != 200 ||
					string(h.blob(r.Response.ClientBody)) != full[:want] || string(h.blob(r.Response.UpstreamBody)) != full {
					t.Fatalf("response: %+v", r.Response)
				}
				checkPipeline(t, log, id)
			})
		}
	}
}

func TestFaultStreamCut(t *testing.T) {
	for _, p := range protos {
		t.Run(p.name, func(t *testing.T) {
			h, log := faultHarness(t, model.FaultAction{Rule: "sse-cut", Type: spec.FaultStreamCut, Events: 2})
			resp, err := p.client(5 * time.Second).Get(h.base("booker#0") + "/sse?n=5")
			if err != nil {
				t.Fatal(err)
			}
			id := exchangeID(t, resp)
			sc := bufio.NewScanner(resp.Body)
			events := 0
			for sc.Scan() {
				if strings.HasPrefix(sc.Text(), "data:") {
					events++
				}
			}
			resp.Body.Close()
			if events != 2 {
				t.Fatalf("client saw %d events", events)
			}
			if sc.Err() == nil && p.major == 2 {
				t.Fatal("HTTP/2 stream cut must surface as an error")
			}
			_, _, r := h.exchangeEvents(id)
			up := string(h.blob(r.Response.UpstreamBody))
			cl := string(h.blob(r.Response.ClientBody))
			if !r.Response.Forwarded || r.Response.Delivery != journal.DeliveryAltered || strings.Count(cl, "data:") != 2 || strings.Count(up, "data:") != 5 {
				t.Fatalf("response %+v\nclient %q\nupstream %q", r.Response, cl, up)
			}
			if !strings.HasSuffix(cl, "\n\n") {
				t.Fatalf("cut must fall on an event boundary: %q", cl)
			}
			checkPipeline(t, log, id)
		})
	}
}
