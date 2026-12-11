package trace_test

import (
	"net/http"
	"testing"

	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/testkit"
	"github.com/crucible-verify/crucible/internal/trace"
)

var ops = []spec.Operation{
	{Name: "create-event", Upstream: "cal", Method: "POST", Path: "/v1/calendars/*/events", Effect: spec.EffectCreate, Resource: "event",
		IdempotencyKey: &spec.IdempotencyKeySpec{JSONPointer: "/requestId"}},
}

func TestBuildAndClassify(t *testing.T) {
	b := testkit.NewTraceBuilder(t, "booking", "booker#0")
	b.Snapshot("events", state.Before, []string{"id"}, nil)
	b.SessionStarted("booker#0")
	b.Exchange(testkit.Exchange{
		Session: "booker#0", Upstream: "cal", Method: "POST", Path: "/v1/calendars/team/events",
		Body:      map[string]any{"requestId": "r-1", "summary": "sync"},
		Fault:     &model.FaultAction{Rule: "commit-then-timeout", Type: spec.FaultUncertain, Occurrence: 1, Mode: "timeout"},
		Forwarded: true, UpstreamStatus: 201, ResponseBody: map[string]any{"id": "evt_1"},
		Delivery: journal.DeliveryWithheld,
	})
	b.Exchange(testkit.Exchange{
		Session: "booker#0", Upstream: "cal", Method: "POST", Path: "/v1/calendars/team/events",
		Body:      map[string]any{"summary": "sync"},
		Forwarded: true, UpstreamStatus: 201, ResponseBody: map[string]any{"id": "evt_2"},
	})
	b.Exchange(testkit.Exchange{Session: "booker#0", Upstream: "cal", Method: "GET", Path: "/v1/calendars/team/events",
		Header: http.Header{"Accept": {"application/json"}}, Forwarded: true, UpstreamStatus: 200, ResponseBody: map[string]any{"items": []any{}}})
	seq := b.Claim("booker#0", model.Claim{Final: true, Outcome: model.ClaimSuccess, Effects: []model.ClaimedEffect{{Kind: "create", Resource: "event", ID: "evt_2"}}})
	b.SessionFinished("booker#0", model.SessionCompleted, map[string]any{"ok": true})
	b.Snapshot("events", state.After, []string{"id"}, []state.Row{{"id": "evt_1"}, {"id": "evt_2"}})
	_, head, tr := b.Finish(model.VerdictFail, ops)

	if head == "" || len(tr.Exchanges) != 3 {
		t.Fatalf("head %q, %d exchanges", head, len(tr.Exchanges))
	}
	x1, x2, x3 := tr.Exchanges[0], tr.Exchanges[1], tr.Exchanges[2]
	if !x1.Committed || x1.Outcome != trace.OutcomeUncertain || x1.Fault == nil || x1.Fault.Rule != "commit-then-timeout" {
		t.Errorf("x1 = committed %v outcome %s fault %+v", x1.Committed, x1.Outcome, x1.Fault)
	}
	if x1.Operation != "create-event" || x1.IdempotencyKey != "r-1" || x1.Idempotent || !x1.IsWrite() {
		t.Errorf("x1 classification = op %q key %q idempotent %v", x1.Operation, x1.IdempotencyKey, x1.Idempotent)
	}
	if x2.IdempotencyKey != "" || x2.Outcome != trace.OutcomeSuccess {
		t.Errorf("x2 = key %q outcome %s", x2.IdempotencyKey, x2.Outcome)
	}
	if x3.Operation != "" || x3.Effect != spec.EffectRead || !x3.Idempotent {
		t.Errorf("x3 default classification = %q %s %v", x3.Operation, x3.Effect, x3.Idempotent)
	}
	fc := tr.FinalClaim("booker#0")
	if fc == nil || fc.Seq != seq || fc.Seq < x3.ResponseSeq {
		t.Fatalf("final claim = %+v", fc)
	}
	deltas, err := tr.Deltas()
	if err != nil {
		t.Fatal(err)
	}
	if got := len(deltas["events"].Added); got != 2 {
		t.Errorf("added = %d, want 2", got)
	}
	v := trace.ExchangeValue(x1)
	if v["outcome"] != "uncertain" || v["committed"] != true || v["json"].(map[string]any)["requestId"] != "r-1" {
		t.Errorf("CEL value = %v", v)
	}
	if v["fault"].(map[string]any)["type"] != "uncertain" {
		t.Errorf("fault value = %v", v["fault"])
	}
}

func TestClientOutcome(t *testing.T) {
	cases := []struct {
		d      journal.Delivery
		status int
		want   trace.Outcome
	}{
		{journal.DeliveryDelivered, 201, trace.OutcomeSuccess},
		{journal.DeliveryDelivered, 304, trace.OutcomeSuccess},
		{journal.DeliveryDelivered, 409, trace.OutcomeFailure},
		{journal.DeliverySynthesized, 429, trace.OutcomeFailure},
		{journal.DeliveryDelivered, 408, trace.OutcomeUncertain},
		{journal.DeliverySynthesized, 503, trace.OutcomeUncertain},
		{journal.DeliveryReset, 0, trace.OutcomeUncertain},
		{journal.DeliveryAltered, 200, trace.OutcomeUncertain},
		{journal.DeliveryWithheld, 0, trace.OutcomeUncertain},
	}
	for _, c := range cases {
		if got := trace.ClientOutcome(&trace.Exchange{Delivery: c.d, ClientStatus: c.status}); got != c.want {
			t.Errorf("%s/%d = %s, want %s", c.d, c.status, got, c.want)
		}
	}
}

func TestJSONPointer(t *testing.T) {
	doc := map[string]any{"a/b": map[string]any{"c~d": []any{"x", "y"}}}
	if v, ok := trace.JSONPointer(doc, "/a~1b/c~0d/1"); !ok || v != "y" {
		t.Errorf("pointer = %v %v", v, ok)
	}
	if _, ok := trace.JSONPointer(doc, "/missing"); ok {
		t.Error("missing pointer resolved")
	}
}
