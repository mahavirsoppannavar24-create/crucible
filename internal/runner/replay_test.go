package runner

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/store/rundir"
)

// recordLive runs the booking scenario with a recorded schedule and
// returns the source store and the outcome.
func recordLive(t *testing.T, h *harness) (*rundir.Store, *Outcome) {
	t.Helper()
	out, st, err := h.runOne(context.Background(), variant("trials: {count: 1}",
		"concurrency: {strategy: random}\n  trials: {count: 2}"))
	if err != nil {
		t.Fatal(err)
	}
	for _, res := range out.Trials["book"] {
		if res.Verdict != model.VerdictPass || res.Schedule == nil {
			t.Fatalf("recording trial %+v", res)
		}
	}
	return st, out
}

// replayInto replays a recorded run with the target bound from the
// harness's local environment.
func replayInto(t *testing.T, h *harness, src *rundir.Store, run *model.Run, index int) (*Outcome, *rundir.Store, error) {
	t.Helper()
	return replayWith(t, h, src, run, index, func(p *ReplayPlan) { p.Environment = h.env })
}

func replayWith(t *testing.T, h *harness, src *rundir.Store, run *model.Run, index int, edit func(*ReplayPlan)) (*Outcome, *rundir.Store, error) {
	t.Helper()
	dst, err := rundir.OpenRoot(src.Root())
	if err != nil {
		t.Fatal(err)
	}
	plan := ReplayPlan{Source: src, RunID: run.ID, Index: index, Pacing: core.PacingFast, Store: dst, Actor: "test"}
	if edit != nil {
		edit(&plan)
	}
	out, err := h.runner(Options{}).Replay(context.Background(), plan)
	return out, dst, err
}

func TestReplayWiring(t *testing.T) {
	h := newHarness(t)
	src, live := recordLive(t, h)
	liveSessions := append([]sessionSeen(nil), h.sessions...)
	steps, probes, calls := h.log.count("step "), h.log.count("probe "), h.cal.Requests()
	h.sessions = nil

	out, dst, err := replayInto(t, h, src, live.Run, -1)
	if err != nil {
		t.Fatal(err)
	}
	if out.Run.Mode != model.ModeReplay || out.Run.ReplayOf != live.Run.ID || out.Run.State != model.RunCompleted {
		t.Fatalf("replay run %+v", out.Run)
	}
	if !slices.Contains(h.log.all(), "guard replay") {
		t.Fatalf("guard not consulted for the replay: %v", h.log.all())
	}
	// Nothing outside the agent was contacted: no steps, no probes, no
	// calendar requests; forwarding and snapshots came from the recording.
	if h.log.count("step ") != steps || h.log.count("probe ") != probes || h.cal.Requests() != calls {
		t.Fatalf("replay contacted systems of record: steps %d->%d probes %d->%d calendar %d->%d",
			steps, h.log.count("step "), probes, h.log.count("probe "), calls, h.cal.Requests())
	}
	if len(out.Trials["book"]) != 2 || len(h.replayers) != 2 {
		t.Fatalf("%d replayed trials, %d replayers", len(out.Trials["book"]), len(h.replayers))
	}
	for i, res := range out.Trials["book"] {
		orig := live.Trials["book"][i]
		if res.Verdict != model.VerdictPass || res.ReplayOf == nil || *res.ReplayOf != orig.Key() || res.Seed != orig.Seed {
			t.Fatalf("replayed trial %+v (verdict %s %q)", res, res.Verdict, res.Reason)
		}
		// The recorded schedule was forced on the replay's scheduler.
		if !slices.Equal(h.forced[i], orig.Schedule.Choices) || len(h.forced[i]) == 0 {
			t.Fatalf("trial %d forced %v, recorded %v", i, h.forced[i], orig.Schedule.Choices)
		}
		rp := h.replayers[i]
		if !slices.Equal(rp.snapshots, []string{"events/before", "events/after"}) {
			t.Fatalf("snapshots requested from the replayer: %v", rp.snapshots)
		}
		events := verifyJournal(t, dst, res)
		for _, e := range events {
			if e.Kind == journal.KindStep {
				t.Fatalf("replay journaled a %s step", e.Step.Phase)
			}
		}
		if events[0].Trial.ReplayOf != orig.Key().String() || events[0].Trial.Mode != model.ModeReplay {
			t.Fatalf("trial.started %+v", events[0].Trial)
		}
	}
	// The agent saw the recorded identity, seeds and logical time.
	if len(h.sessions) != len(liveSessions) {
		t.Fatalf("%d replayed sessions, %d recorded", len(h.sessions), len(liveSessions))
	}
	for i, s := range h.sessions {
		l := liveSessions[i]
		for _, k := range []string{EnvRunID, EnvSeed, EnvTraceParent, EnvNow, EnvTrial} {
			if s.Env[k] != l.Env[k] {
				t.Fatalf("session %s %s = %q in replay, %q recorded", s.Key, k, s.Env[k], l.Env[k])
			}
		}
		if !s.Now.Equal(l.Now) {
			t.Fatalf("session now %v, recorded %v", s.Now, l.Now)
		}
	}
}

func TestReplayDivergenceIsDiverged(t *testing.T) {
	h := newHarness(t)
	src, live := recordLive(t, h)
	// The agent changed: it now books into another calendar.
	h.setScript(func(ctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
		s.Input["calendar"] = "elsewhere"
		return bookScript(ctx, s)
	})
	out, dst, err := replayInto(t, h, src, live.Run, 1)
	if err != nil {
		t.Fatal(err)
	}
	res := out.Trials["book"]
	if len(res) != 1 || res[0].Index != 1 {
		t.Fatalf("replayed %+v", res)
	}
	r := res[0]
	if r.Verdict != model.VerdictDiverged || !strings.Contains(r.Reason, "unexpected POST /v1/calendars/elsewhere/events") {
		t.Fatalf("verdict %s %q", r.Verdict, r.Reason)
	}
	events := verifyJournal(t, dst, r)
	var div, resp bool
	for _, e := range events {
		div = div || e.Kind == journal.KindDivergence
		if e.Kind == journal.KindHTTPResponse && e.Response.Delivery == journal.DeliveryDivergence {
			resp = true
		}
	}
	if !div || !resp {
		t.Fatalf("divergence not journaled (divergence %v, response %v): %v", div, resp, kinds(events))
	}
}

func TestReplaySelection(t *testing.T) {
	h := newHarness(t)
	calls := 0
	h.setScript(func(ctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
		calls++
		if calls == 1 {
			return nil, errs.New(errs.KindTarget, "test", "unreachable")
		}
		return bookScript(ctx, s)
	})
	src, live := func() (*rundir.Store, *Outcome) {
		out, st, err := h.runOne(context.Background(), variant("trials: {count: 1}", "trials: {count: 2}"))
		if err != nil {
			t.Fatal(err)
		}
		return st, out
	}()
	out, _, err := replayInto(t, h, src, live.Run, -1)
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Trials["book"]) != 1 || out.Trials["book"][0].Index != 1 || len(out.Skipped) != 1 {
		t.Fatalf("replayed %d trials, skipped %v", len(out.Trials["book"]), out.Skipped)
	}
	if _, _, err := replayInto(t, h, src, live.Run, 7); !errs.Is(err, errs.KindNotFound) {
		t.Fatalf("replay of a missing index: %v", err)
	}
}
