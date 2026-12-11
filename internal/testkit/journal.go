package testkit

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/trace"
)

// Journal is an in-memory trial journal: a Recorder writing to a buffer, a
// fake clock and an in-memory blob store.
type Journal struct {
	Recorder *journal.Recorder
	Buf      *bytes.Buffer
	Blobs    *MemBlobs
	Clock    *FakeClock
}

// NewJournal returns an empty in-memory journal starting at Epoch.
func NewJournal() *Journal {
	buf := &bytes.Buffer{}
	clock := NewFakeClock(Epoch)
	return &Journal{
		Recorder: journal.NewRecorder(journal.NewWriter(buf), clock, Epoch),
		Buf:      buf,
		Blobs:    NewMemBlobs(),
		Clock:    clock,
	}
}

// TraceBuilder appends a synthetic but well-formed trial journal, advancing
// the fake clock by Step between events. Methods fail the test on error.
type TraceBuilder struct {
	t    testing.TB
	J    *Journal
	Step time.Duration
	ctx  context.Context
	next uint64
	// per (session, upstream) request counters
	seqs map[[2]string]int
}

// NewTraceBuilder starts a journal with a trial.started event for the given
// session keys.
func NewTraceBuilder(t testing.TB, scenario string, sessions ...string) *TraceBuilder {
	t.Helper()
	b := &TraceBuilder{t: t, J: NewJournal(), Step: time.Millisecond, ctx: context.Background(), seqs: map[[2]string]int{}}
	b.append(journal.Event{Kind: journal.KindTrialStarted, Trial: &journal.TrialStart{
		Run: "20261201T090000Z-00000001", Scenario: scenario, Index: 0, Attempt: 1,
		Seed: seed.Seed(1), SpecDigest: "sha256:" + string(bytes.Repeat([]byte("0"), 64)),
		Mode: model.ModeLive, Sessions: sessions, Version: "test",
	}})
	return b
}

func (b *TraceBuilder) append(e journal.Event) journal.Event {
	b.t.Helper()
	b.J.Clock.Advance(b.Step)
	out, err := b.J.Recorder.Append(b.ctx, e)
	if err != nil {
		b.t.Fatalf("testkit: append %s: %v", e.Kind, err)
	}
	return out
}

// Body stores data as a blob and returns its reference.
func (b *TraceBuilder) Body(contentType string, data []byte) *journal.Body {
	b.t.Helper()
	if data == nil {
		return nil
	}
	d, err := b.J.Blobs.Put(b.ctx, data)
	if err != nil {
		b.t.Fatal(err)
	}
	return &journal.Body{Digest: d, Size: int64(len(data)), ContentType: contentType}
}

// JSON marshals v and stores it as an application/json blob.
func (b *TraceBuilder) JSON(v any) *journal.Body {
	b.t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		b.t.Fatal(err)
	}
	return b.Body("application/json", data)
}

// SessionStarted records a session start.
func (b *TraceBuilder) SessionStarted(key string) {
	name, replica := splitKey(key)
	b.append(journal.Event{Kind: journal.KindSessionStarted, Session: key, SessionStart: &journal.SessionStart{
		Name: name, Replica: replica, Upstreams: map[string]string{}, Seed: seed.Seed(2),
	}})
}

// SessionFinished records a session end with an optional JSON output.
func (b *TraceBuilder) SessionFinished(key string, status model.SessionStatus, output any) {
	var out *journal.Body
	if output != nil {
		out = b.JSON(output)
	}
	b.append(journal.Event{Kind: journal.KindSessionFinished, Session: key, SessionEnd: &journal.SessionEnd{Status: status, Output: out}})
}

// Claim records a claim by session key.
func (b *TraceBuilder) Claim(key string, c model.Claim) uint64 {
	c.Session = key
	if c.Source == "" {
		c.Source = "sdk"
	}
	return b.append(journal.Event{Kind: journal.KindClaim, Session: key, Claim: &c}).Seq
}

// Exchange describes one synthetic exchange.
type Exchange struct {
	Session, Upstream, Method, Path string
	Header                          http.Header
	// Body is JSON-encoded when not []byte.
	Body any
	// Fault, if set, is journaled between request and response.
	Fault *model.FaultAction
	// Forwarded, UpstreamStatus and ResponseBody describe the upstream side.
	Forwarded      bool
	UpstreamStatus int
	// UpstreamError is the transport error class (interpose.ErrClass*).
	UpstreamError  string
	ResponseHeader http.Header
	ResponseBody   any
	// Delivery and ClientStatus describe what the client observed. When
	// Delivery is empty it is "delivered" and ClientStatus defaults to
	// UpstreamStatus.
	Delivery     journal.Delivery
	ClientStatus int
}

// Exchange records request (and fault, and response) events and returns
// the exchange id.
func (b *TraceBuilder) Exchange(x Exchange) uint64 {
	b.t.Helper()
	b.next++
	id := b.next
	k := [2]string{x.Session, x.Upstream}
	sseq := b.seqs[k]
	b.seqs[k] = sseq + 1
	if x.Method == "" {
		x.Method = http.MethodGet
	}
	b.append(journal.Event{Kind: journal.KindHTTPRequest, Session: x.Session, Upstream: x.Upstream, Exchange: id,
		Request: &journal.HTTPRequest{Method: x.Method, Path: x.Path, Header: x.Header, Body: b.anyBody(x.Body), SessionSeq: sseq, Attribution: "listener"}})
	if x.Fault != nil {
		a := *x.Fault
		b.append(journal.Event{Kind: journal.KindFault, Session: x.Session, Upstream: x.Upstream, Exchange: id, Fault: &a})
	}
	resp := &journal.HTTPResponse{Forwarded: x.Forwarded, UpstreamStatus: x.UpstreamStatus, UpstreamError: x.UpstreamError, UpstreamHeader: x.ResponseHeader,
		UpstreamBody: b.anyBody(x.ResponseBody), Delivery: x.Delivery, ClientStatus: x.ClientStatus}
	if resp.Delivery == "" {
		resp.Delivery = journal.DeliveryDelivered
	}
	if resp.ClientStatus == 0 && resp.Delivery == journal.DeliveryDelivered {
		resp.ClientStatus = x.UpstreamStatus
	}
	if x.Fault != nil {
		resp.Fault, resp.FaultType = x.Fault.Rule, x.Fault.Type
	}
	b.append(journal.Event{Kind: journal.KindHTTPResponse, Session: x.Session, Upstream: x.Upstream, Exchange: id, Response: resp})
	return id
}

func (b *TraceBuilder) anyBody(v any) *journal.Body {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		return b.Body("application/octet-stream", x)
	case string:
		return b.Body("text/plain", []byte(x))
	default:
		return b.JSON(v)
	}
}

// Snapshot records a probe snapshot.
func (b *TraceBuilder) Snapshot(probe string, phase state.Phase, key []string, rows []state.Row) {
	if rows == nil {
		rows = []state.Row{}
	}
	b.append(journal.Event{Kind: journal.KindSnapshot, Snapshot: &journal.Snapshot{
		Probe: probe, Phase: phase, Key: key, Rows: b.JSON(rows), RowCount: len(rows),
	}})
}

// Finish closes the journal with a trial.finished event and returns the
// events, the journal head and the assembled, classified trace.
func (b *TraceBuilder) Finish(verdict model.Verdict, ops []spec.Operation) ([]journal.Event, string, *trace.Trace) {
	b.t.Helper()
	b.append(journal.Event{Kind: journal.KindTrialFinished, TrialEnd: &journal.TrialEnd{Verdict: verdict}})
	head, err := b.J.Recorder.Close()
	if err != nil {
		b.t.Fatal(err)
	}
	events := b.J.Recorder.Events()
	tr, err := trace.Build(b.ctx, events, b.J.Blobs)
	if err != nil {
		b.t.Fatalf("testkit: build trace: %v", err)
	}
	if err := tr.Classify(ops); err != nil {
		b.t.Fatalf("testkit: classify: %v", err)
	}
	return events, head, tr
}

func splitKey(key string) (string, int) {
	for i := len(key) - 1; i >= 0; i-- {
		if key[i] == '#' {
			n := 0
			for _, c := range key[i+1:] {
				if c < '0' || c > '9' {
					return key, 0
				}
				n = n*10 + int(c-'0')
			}
			return key[:i], n
		}
	}
	return key, 0
}
