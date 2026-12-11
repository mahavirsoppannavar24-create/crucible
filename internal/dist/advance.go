package dist

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store/pgstore"
)

// advance moves a scenario forward after one of its tasks reached a
// terminal state. The caller holds the scenario row lock (taken first, see
// the lock order in lease.go) and has already applied the task transition
// in tx.
//
// The stopping rule is rebuilt from the recorded results on every call: it
// is fed the verdicts of the contiguous prefix of trial indices that have a
// result, in index order. Verdicts that do not count (error, diverged) are
// not fed to the rule but are charged to the scenario's error budget
// (trials.maxErrors) in the same order; once the budget is exceeded the
// scenario stops as inconclusive, exactly where a local run's feeder stops
// it. Completion order therefore cannot influence either decision, and
// nothing about them lives outside the database, so a restarted coordinator
// continues exactly where the previous one stopped. The cost is O(recorded
// trials) per completion, which is small next to executing a trial.
//
// It reports whether new tasks were enqueued.
func (c *Coordinator) advance(ctx context.Context, tx pgx.Tx, runID ids.RunID, scenario string) (bool, error) {
	var (
		planned, nextIndex int
		state              string
	)
	err := tx.QueryRow(ctx, `
SELECT planned_trials, state, next_index FROM run_scenarios
WHERE run_id = $1 AND scenario = $2 FOR UPDATE`, string(runID), scenario).Scan(&planned, &state, &nextIndex)
	if err != nil {
		return false, err
	}
	enqueued := false
	if state == "running" {
		enqueued, err = c.advanceRunning(ctx, tx, runID, scenario, planned, nextIndex)
		if err != nil {
			return false, err
		}
	}
	return enqueued, c.maybeFinishRun(ctx, tx, runID)
}

func (c *Coordinator) advanceRunning(ctx context.Context, tx pgx.Tx, runID ids.RunID, scenario string, planned, nextIndex int) (bool, error) {
	rs, err := c.runSpec(ctx, tx, runID)
	if err != nil {
		return false, err
	}
	sc, ok := rs.scenarios[scenario]
	if !ok {
		return false, errs.Newf(errs.KindStore, "coordinator.advance", "run %s has no scenario %q in its bundle", runID, scenario)
	}
	rule, err := c.rule(sc, planned)
	if err != nil {
		return false, err
	}
	rows, err := tx.Query(ctx, `
SELECT trial_index, verdict FROM trial_results WHERE run_id = $1 AND scenario = $2 ORDER BY trial_index`,
		string(runID), scenario)
	if err != nil {
		return false, err
	}
	type outcome struct {
		index   int
		verdict model.Verdict
	}
	results, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (outcome, error) {
		var o outcome
		err := r.Scan(&o.index, &o.verdict)
		return o, err
	})
	if err != nil {
		return false, err
	}
	maxErrors := spec.DefaultMaxErrors
	if m := sc.Spec.Trials.MaxErrors; m != nil {
		maxErrors = *m
	}
	prefix, errored := 0, 0
	decision := core.Continue
	overBudget := false
scan:
	for _, o := range results {
		if o.index != prefix {
			break
		}
		prefix++
		switch {
		case o.verdict.Counts():
			if d := rule.Observe(o.verdict == model.VerdictPass); d != core.Continue {
				decision = d
				break scan
			}
		case o.verdict == model.VerdictCancelled:
			// Recorded only for a cancelled run, whose scenarios are no
			// longer running; neither evidence nor an error.
		default:
			errored++
			if errored > maxErrors {
				overBudget = true
				break scan
			}
		}
	}

	switch {
	case decision == core.Accept || decision == core.Reject:
		n, err := c.stopScenario(ctx, tx, runID, scenario, decision, "scenario decided")
		if err != nil {
			return false, err
		}
		c.log.Info("scenario decided", "run", runID, "scenario", scenario, "decision", decision,
			"trials_used", rule.Observed(), "pending_cancelled", n)
		return false, nil
	case overBudget:
		// The schema has no inconclusive decision; exhausted records that
		// the rule did not decide, and the report derives "inconclusive"
		// from the same error count over the same index order.
		n, err := c.stopScenario(ctx, tx, runID, scenario, core.Exhausted,
			fmt.Sprintf("error budget exceeded: %d error trials, trials.maxErrors %d", errored, maxErrors))
		if err != nil {
			return false, err
		}
		c.log.Warn("scenario stopped: error trials exceed trials.maxErrors; the scenario is inconclusive",
			"run", runID, "scenario", scenario, "errors", errored, "max_errors", maxErrors,
			"trials_recorded", prefix, "valid_trials", rule.Observed(), "pending_cancelled", n)
		return false, nil
	}

	key := rs.env.Spec.Limits.ConcurrencyKey
	if key == "" {
		key = rs.env.Metadata.Name
	}
	var active int
	if err := tx.QueryRow(ctx, `
SELECT count(*) FROM tasks WHERE run_id = $1 AND scenario = $2 AND state IN ('pending', 'leased')`,
		string(runID), scenario).Scan(&active); err != nil {
		return false, err
	}
	enqueued := false
	exhausted := false // nothing more will ever be enqueued
	switch {
	case exhaustive(sc):
		limit := planned
		if m := sc.Spec.Concurrency.MaxSchedules; m > 0 && m < limit {
			limit = m
		}
		switch {
		case active > 0:
		case nextIndex >= limit:
			exhausted = true
		default:
			prev, err := scheduleOf(ctx, tx, runID, scenario, nextIndex-1)
			if err != nil {
				return false, err
			}
			if prev == nil {
				// Without the previous schedule the depth-first search has
				// no successor to compute; exploring further would repeat
				// or skip interleavings, so exploration ends here.
				c.log.Warn("exhaustive exploration stopped: previous trial has no schedule", "run", runID, "scenario", scenario, "index", nextIndex-1)
				exhausted = true
				break
			}
			next, ok := c.cfg.Explore(prev)
			if !ok {
				exhausted = true
				break
			}
			if err := c.insertTask(ctx, tx, runID, scenario, nextIndex, key, next); err != nil {
				return false, err
			}
			enqueued = true
			active++
		}
	case sc.Spec.Trials.Sequential != nil:
		target := min(planned, prefix+c.cfg.Window)
		if target > nextIndex {
			if err := c.insertTasks(ctx, tx, runID, scenario, nextIndex, target, key); err != nil {
				return false, err
			}
			active += target - nextIndex
			nextIndex = target
			enqueued = true
		}
		exhausted = nextIndex >= planned
	default:
		if nextIndex < planned {
			if err := c.insertTasks(ctx, tx, runID, scenario, nextIndex, planned, key); err != nil {
				return false, err
			}
			active += planned - nextIndex
			enqueued = true
		}
		exhausted = true
	}
	if exhausted && active == 0 {
		var dec *string
		if decision == core.Exhausted {
			d := string(core.Exhausted)
			dec = &d
		}
		if _, err := tx.Exec(ctx, `
UPDATE run_scenarios SET state = 'completed', decision = COALESCE($3, decision) WHERE run_id = $1 AND scenario = $2`,
			string(runID), scenario, dec); err != nil {
			return false, err
		}
		c.log.Info("scenario completed", "run", runID, "scenario", scenario, "trials_recorded", len(results))
	}
	return enqueued, nil
}

// stopScenario marks a running scenario decided with decision and cancels
// its pending tasks, returning how many were cancelled. Leased tasks keep
// running; their results are recorded as surplus and change nothing.
func (c *Coordinator) stopScenario(ctx context.Context, tx pgx.Tx, runID ids.RunID, scenario string, decision core.Decision, why string) (int64, error) {
	if _, err := tx.Exec(ctx, `
UPDATE run_scenarios SET state = 'decided', decision = $3 WHERE run_id = $1 AND scenario = $2`,
		string(runID), scenario, string(decision)); err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx, `
UPDATE tasks SET state = 'cancelled', last_error = $3, updated_at = now()
WHERE run_id = $1 AND scenario = $2 AND state = 'pending'`, string(runID), scenario, why)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func scheduleOf(ctx context.Context, tx pgx.Tx, runID ids.RunID, scenario string, index int) (*model.ScheduleInfo, error) {
	var raw []byte
	err := tx.QueryRow(ctx, `
SELECT result->'schedule' FROM trial_results WHERE run_id = $1 AND scenario = $2 AND trial_index = $3`,
		string(runID), scenario, index).Scan(&raw)
	if isNoRows(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var si model.ScheduleInfo
	if err := json.Unmarshal(raw, &si); err != nil {
		return nil, errs.Wrap(errs.KindStore, "coordinator.advance", err, "stored schedule is not valid")
	}
	return &si, nil
}

// maybeFinishRun completes a running run once every scenario is decided or
// completed and no task is pending or leased, and finishes a cancelling run
// once no task is leased. It locks the run row last (lock order).
func (c *Coordinator) maybeFinishRun(ctx context.Context, tx pgx.Tx, runID ids.RunID) error {
	run, err := pgstore.LockRun(ctx, tx, runID)
	if err != nil {
		return err
	}
	if run.State.Terminal() {
		return nil
	}
	var leased, pending, open int
	if err := tx.QueryRow(ctx, `
SELECT count(*) FILTER (WHERE state = 'leased'), count(*) FILTER (WHERE state = 'pending')
FROM tasks WHERE run_id = $1`, string(runID)).Scan(&leased, &pending); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, `
SELECT count(*) FROM run_scenarios WHERE run_id = $1 AND state = 'running'`, string(runID)).Scan(&open); err != nil {
		return err
	}
	switch run.State {
	case model.RunCancelling:
		if leased == 0 {
			_, err = pgstore.SetRunStateTx(ctx, tx, runID, model.RunCancelled, "")
			c.log.Info("run cancelled", "run", runID)
		}
	case model.RunPending, model.RunRunning:
		if open == 0 && leased == 0 && pending == 0 {
			_, err = pgstore.SetRunStateTx(ctx, tx, runID, model.RunCompleted, "")
			c.log.Info("run completed", "run", runID)
		}
	}
	return err
}

// Cancel cancels a run: pending tasks are cancelled at once, leased tasks
// get cancel_requested (delivered to their workers by the next heartbeat),
// and the run is cancelling until no task remains leased, then cancelled.
// Cancelling a cancelled run is a no-op; cancelling a completed or failed
// run is errs.KindConflict.
func (c *Coordinator) Cancel(ctx context.Context, id ids.RunID, actor string) (*RunStatus, error) {
	const op = "coordinator.cancel"
	if actor == "" {
		actor = "coordinator-client"
	}
	err := pgstore.Tx(ctx, c.pool, func(tx pgx.Tx) error {
		run, err := pgstore.GetRun(ctx, tx, id)
		if err != nil {
			return err
		}
		if run.State == model.RunCancelled {
			return nil
		}
		if run.State.Terminal() {
			return errs.Newf(errs.KindConflict, op, "run %s is already %s", id, run.State)
		}
		if _, err := tx.Exec(ctx, "SELECT 1 FROM run_scenarios WHERE run_id = $1 ORDER BY scenario FOR UPDATE", string(id)); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
UPDATE tasks SET state = 'cancelled', last_error = 'run cancelled', updated_at = now()
WHERE run_id = $1 AND state = 'pending'`, string(id)); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
UPDATE tasks SET cancel_requested = true, updated_at = now() WHERE run_id = $1 AND state = 'leased'`, string(id)); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
UPDATE run_scenarios SET state = 'cancelled' WHERE run_id = $1 AND state = 'running'`, string(id)); err != nil {
			return err
		}
		if _, err := pgstore.SetRunStateTx(ctx, tx, id, model.RunCancelling, ""); err != nil {
			return err
		}
		if err := pgstore.Audit(ctx, tx, model.AuditRecord{
			Run: id, Actor: actor, Action: "cancel", Decision: model.AuditAllow,
			Subject: "run " + string(id), Environment: run.Environment,
		}); err != nil {
			return err
		}
		if err := c.maybeFinishRun(ctx, tx, id); err != nil {
			return err
		}
		return notify(ctx, tx, channelRuns, string(id))
	})
	if err != nil {
		return nil, wrapTx(op, err)
	}
	c.runsSignal.fire()
	return c.Status(ctx, id)
}

// Status returns a run and its per-scenario progress from one consistent
// snapshot.
func (c *Coordinator) Status(ctx context.Context, id ids.RunID) (*RunStatus, error) {
	var st *RunStatus
	err := pgx.BeginTxFunc(ctx, c.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		run, err := pgstore.GetRun(ctx, tx, id)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
SELECT s.scenario, s.state, COALESCE(s.decision, ''), s.planned_trials, s.next_index,
       (SELECT count(*) FROM trial_results r WHERE r.run_id = s.run_id AND r.scenario = s.scenario),
       count(t.id) FILTER (WHERE t.state = 'pending'),
       count(t.id) FILTER (WHERE t.state = 'leased'),
       count(t.id) FILTER (WHERE t.state = 'cancelled')
FROM run_scenarios s
LEFT JOIN tasks t ON t.run_id = s.run_id AND t.scenario = s.scenario
WHERE s.run_id = $1
GROUP BY s.run_id, s.scenario, s.state, s.decision, s.planned_trials, s.next_index
ORDER BY s.scenario`, string(id))
		if err != nil {
			return err
		}
		progress, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (ScenarioProgress, error) {
			var p ScenarioProgress
			err := r.Scan(&p.Name, &p.State, &p.Decision, &p.Planned, &p.Enqueued, &p.Done, &p.Pending, &p.Leased, &p.Cancelled)
			return p, err
		})
		if err != nil {
			return err
		}
		if progress == nil {
			progress = []ScenarioProgress{}
		}
		st = &RunStatus{Run: *run, Scenarios: progress, Version: statusVersion(run, progress)}
		return nil
	})
	if err != nil {
		return nil, wrapTx("coordinator.status", err)
	}
	return st, nil
}

func statusVersion(run *model.Run, ps []ScenarioProgress) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s|%s\n", run.State, run.Error)
	for _, p := range ps {
		fmt.Fprintf(h, "%s|%s|%s|%d|%d|%d|%d|%d\n", p.Name, p.State, p.Decision, p.Enqueued, p.Done, p.Pending, p.Leased, p.Cancelled)
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// Wait long-polls a run until its status version differs from version (the
// status at call time when version is empty), the run is terminal, or
// timeout elapses; it returns the status at that point.
func (c *Coordinator) Wait(ctx context.Context, id ids.RunID, version string, timeout time.Duration) (*RunStatus, error) {
	deadline := time.Now().Add(min(max0(timeout), maxRunWait))
	for {
		woken := c.runsSignal.wait()
		st, err := c.Status(ctx, id)
		if err != nil {
			return nil, err
		}
		if version == "" {
			version = st.Version
		}
		if st.Run.State.Terminal() || st.Version != version {
			return st, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return st, nil
		}
		t := time.NewTimer(min(remaining, c.cfg.PollInterval))
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, errs.Wrap(errs.KindCancelled, "coordinator.wait", ctx.Err(), "wait abandoned")
		case <-woken:
		case <-t.C:
		}
		t.Stop()
	}
}

// Ready reports whether the database is reachable and its schema current.
func (c *Coordinator) Ready(ctx context.Context) error {
	return pgstore.CheckSchema(ctx, c.pool)
}
