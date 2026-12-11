package runner

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
)

// journalPather is implemented by stores that keep journals in a run
// directory (rundir): the runner writes the journal in place, so a crash
// leaves its verifiable prefix inside the run directory.
type journalPather interface {
	JournalPath(scenario string, index int) (string, error)
}

// trialJournalPath returns where a trial's journal is written and a cleanup
// function for stores that only keep the journal as a blob.
func trialJournalPath(st store.Store, tempDir, scenario string, index int) (string, func(), error) {
	if jp, ok := st.(journalPather); ok {
		p, err := jp.JournalPath(scenario, index)
		return p, func() {}, err
	}
	f, err := os.CreateTemp(tempDir, "crucible-journal-*.jsonl")
	if err != nil {
		return "", nil, err
	}
	f.Close()
	return f.Name(), func() { os.Remove(f.Name()) }, nil
}

// executeAndRecord runs one live trial and records its result.
func (r *Runner) executeAndRecord(ctx context.Context, rr *runRes, sr *scenRes, st store.Store, index int, prefix []string) (*model.TrialResult, error) {
	name := sr.sc.Metadata.Name
	path, cleanup, err := trialJournalPath(st, r.tempDir, name, index)
	if err != nil {
		return nil, wrapKind(errs.KindStore, "runner.trial", err, "allocate journal")
	}
	defer cleanup()
	o, err := r.runTrial(ctx, &trialSpec{
		rr: rr, sr: sr, index: index, attempt: 1, seed: seed.Trial(sr.seed, name, index),
		forced: prefix, journalPath: path, blobs: st.BlobStore(),
	})
	if err != nil {
		return nil, err
	}
	if err := recordTrial(ctx, st, o.result); err != nil {
		return nil, err
	}
	return o.result, nil
}

func recordTrial(ctx context.Context, st store.Store, res *model.TrialResult) error {
	// A cancelled trial is still recorded.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if err := st.RecordTrial(rctx, res); err != nil {
		return wrapKind(errs.KindStore, "runner.record", err, "record trial "+res.Key().String())
	}
	return nil
}

// feeder feeds trial outcomes to a stopping rule in trial-index order. A
// result is consumed only when every lower index has been consumed, so the
// decision depends on (seed, outcomes) and not on parallelism or completion
// order. Error trials are not fed; more than maxErrors of them (met in
// index order) make the scenario inconclusive.
type feeder struct {
	rule      core.StoppingRule
	maxErrors int
	pending   map[int]*model.TrialResult
	next      int
	stopped   bool
	so        *ScenarioOutcome
}

func newFeeder(rule core.StoppingRule, maxErrors int) *feeder {
	return &feeder{rule: rule, maxErrors: maxErrors, pending: map[int]*model.TrialResult{}, so: &ScenarioOutcome{}}
}

func (f *feeder) add(index int, res *model.TrialResult) {
	f.so.Executed++
	f.pending[index] = res
	for {
		res, ok := f.pending[f.next]
		if !ok {
			return
		}
		delete(f.pending, f.next)
		f.next++
		if f.stopped {
			f.so.Surplus++
			continue
		}
		switch {
		case res.Verdict.Counts():
			d := f.rule.Observe(res.Verdict == model.VerdictPass)
			f.so.Observed = f.rule.Observed()
			if d != core.Continue {
				f.stop(d, fmt.Sprintf("stopping rule decided %s after %d valid trials", d, f.so.Observed))
			}
		case res.Verdict == model.VerdictCancelled:
			f.stop(f.rule.Decision(), "run cancelled")
		default:
			f.so.Errors++
			if f.so.Errors > f.maxErrors {
				f.so.Inconclusive = true
				f.stop(core.Exhausted, fmt.Sprintf("%d error trials exceed trials.maxErrors (%d); the scenario is inconclusive", f.so.Errors, f.maxErrors))
			}
		}
	}
}

func (f *feeder) stop(d core.Decision, reason string) {
	f.stopped = true
	f.so.Decision, f.so.Reason = d, reason
}

// runScenario runs the trials of one scenario.
func (r *Runner) runScenario(ctx context.Context, rr *runRes, sr *scenRes, st store.Store, out *Outcome, prog *progressFunc) (*ScenarioOutcome, error) {
	sc := sr.sc
	name := sc.Metadata.Name
	log := r.log.With("run", string(rr.id), "scenario", name)
	trials := sc.Spec.Trials
	rule, err := r.c.StoppingRules(&trials)
	if err != nil {
		return &ScenarioOutcome{Decision: core.Continue, Reason: "no stopping rule"}, wrapKind(errs.KindInvalidSpec, "runner.scenario", err, "build stopping rule for "+name)
	}
	maxErrors := spec.DefaultMaxErrors
	if trials.MaxErrors != nil {
		maxErrors = *trials.MaxErrors
	}
	f := newFeeder(rule, maxErrors)
	exec := func(ctx context.Context, index int, prefix []string) (*model.TrialResult, error) {
		prog.emit(Progress{Kind: ProgressTrialStarted, Run: rr.id, Scenario: name, Index: index})
		res, err := r.executeAndRecord(ctx, rr, sr, st, index, prefix)
		if err == nil {
			prog.emit(Progress{Kind: ProgressTrialFinished, Run: rr.id, Scenario: name, Index: index, Result: res})
		}
		return res, err
	}

	var runErr error
	exhaustive := sc.Spec.Concurrency != nil && sc.Spec.Concurrency.Strategy == spec.StrategyExhaustive
	if exhaustive {
		runErr = r.explore(ctx, sc, f, exec, out)
	} else {
		par := max(trials.Parallel, 1)
		if m := rr.env.Spec.Limits.MaxConcurrentTrials; m > 0 {
			par = min(par, m)
		}
		// Every trial binds a fixed listen address under header
		// attribution, so overlapping trials could not bind it and would
		// end as errors (shrinking the sample without failing the
		// scenario). Validation refuses trials.parallel > 1 here; a
		// --parallel override is clamped instead.
		if fixed := rr.env.FixedListeners(sc); par > 1 && len(fixed) > 0 {
			log.Warn("running trials one at a time: the environment binds fixed listen addresses under header attribution",
				"requested", par, "listeners", strings.Join(fixed, ", "))
			par = 1
		}
		log.Info("scenario started", "trials", trials.Count, "parallel", par)
		runErr = runParallel(ctx, trials.Count, par, f, exec, out)
	}

	so := f.so
	switch {
	case runErr != nil:
		so.Decision, so.Reason = f.rule.Decision(), runErr.Error()
	case !f.stopped && ctx.Err() != nil:
		so.Decision, so.Reason = f.rule.Decision(), "run cancelled"
	case !f.stopped:
		so.Decision = f.rule.Decision()
		if so.Decision == core.Continue {
			so.Decision = core.Exhausted
		}
		if so.Reason == "" {
			so.Reason = fmt.Sprintf("all %d planned trials ran (%d valid)", so.Executed, so.Observed)
		}
	}
	prog.emit(Progress{Kind: ProgressDecision, Run: rr.id, Scenario: name, Decision: so.Decision, Observed: so.Observed, Errors: so.Errors, Inconclusive: so.Inconclusive})
	log.Info("scenario finished", "decision", so.Decision, "observed", so.Observed, "errors", so.Errors, "executed", so.Executed, "surplus", so.Surplus, "reason", so.Reason)
	return so, runErr
}

type execFunc func(ctx context.Context, index int, prefix []string) (*model.TrialResult, error)

// runParallel schedules trial indices in order with at most par in flight.
// Scheduling stops at a decision, the error budget, cancellation or an
// infrastructure error; trials already in flight finish and are recorded.
func runParallel(ctx context.Context, count, par int, f *feeder, exec execFunc, out *Outcome) error {
	type done struct {
		index int
		res   *model.TrialResult
		err   error
	}
	ch := make(chan done)
	inflight, next := 0, 0
	var firstErr error
	for {
		for firstErr == nil && !f.stopped && ctx.Err() == nil && inflight < par && next < count {
			index := next
			next++
			inflight++
			go func() {
				res, err := exec(ctx, index, nil)
				ch <- done{index, res, err}
			}()
		}
		if inflight == 0 {
			return firstErr
		}
		d := <-ch
		inflight--
		if d.err != nil {
			if firstErr == nil {
				firstErr = d.err
			}
			continue
		}
		out.add(d.res)
		f.add(d.index, d.res)
	}
}

// explore runs an exhaustive exploration: trials run one after another,
// each forced through the prefix Explore derives from the previous trial's
// schedule, until every schedule was explored or trials.count /
// concurrency.maxSchedules is reached.
func (r *Runner) explore(ctx context.Context, sc *spec.Scenario, f *feeder, exec execFunc, out *Outcome) error {
	limit := sc.Spec.Trials.Count
	if m := sc.Spec.Concurrency.MaxSchedules; m > 0 && m < limit {
		limit = m
	}
	var prev *model.ScheduleInfo
	for i := 0; i < limit && !f.stopped && ctx.Err() == nil; i++ {
		prefix, ok := r.c.Explore(prev)
		if !ok {
			f.so.Reason = fmt.Sprintf("every schedule was explored (%d)", i)
			return nil
		}
		res, err := exec(ctx, i, prefix)
		if err != nil {
			return err
		}
		out.add(res)
		f.add(i, res)
		if res.Schedule == nil {
			if !f.stopped {
				f.so.Reason = fmt.Sprintf("trial %d recorded no schedule (verdict %s); exploration cannot continue", i, res.Verdict)
			}
			return nil
		}
		prev = res.Schedule
	}
	if !f.stopped && f.so.Reason == "" && ctx.Err() == nil {
		f.so.Reason = fmt.Sprintf("schedule budget of %d reached", limit)
	}
	return nil
}
