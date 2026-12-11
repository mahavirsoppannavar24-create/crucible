package dist

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store/pgstore"
)

// Submit validates and authorizes a run, then creates it with its
// scenarios, target limit and first task windows in one transaction.
func (c *Coordinator) Submit(ctx context.Context, req *SubmitRequest) (*RunStatus, error) {
	const op = "coordinator.submit"
	if req.Trials < 0 {
		return nil, errs.Newf(errs.KindUsage, op, "trials override must be positive, got %d", req.Trials)
	}
	if err := pgstore.CheckBundle(&req.Bundle); err != nil {
		return nil, err
	}
	rs, err := parseBundle(&req.Bundle)
	if err != nil {
		return nil, err
	}
	if len(rs.scenarios) == 0 {
		return nil, errs.New(errs.KindUsage, op, "the bundle contains no scenarios")
	}
	scenarios := make([]*spec.Scenario, 0, len(req.Bundle.Scenarios))
	for _, d := range req.Bundle.Scenarios {
		scenarios = append(scenarios, rs.scenarios[d.Name])
	}
	for _, s := range scenarios {
		planned := s.Spec.Trials.Count
		if req.Trials > 0 {
			planned = req.Trials
		}
		// Building the rule now turns an unusable sequential spec into a
		// submission error instead of a stuck scenario.
		if _, err := c.rule(s, planned); err != nil {
			return nil, err
		}
		if exhaustive(s) && c.cfg.Explore == nil {
			return nil, errs.Newf(errs.KindConfig, op, "scenario %q uses exhaustive exploration but the coordinator has no schedule explorer", s.Metadata.Name)
		}
	}

	runID, err := ids.NewRunID(c.clock.Now(), rand.Reader)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, op, err, "generate run id")
	}
	runSeed := seed.Random()
	if req.Seed != nil {
		runSeed = *req.Seed
	}
	now := c.clock.Now().UTC()
	run := &model.Run{
		ID:                runID,
		Label:             req.Label,
		Seed:              runSeed,
		Mode:              model.ModeLive,
		Environment:       rs.env.Metadata.Name,
		EnvironmentDigest: req.Bundle.Environment.Digest,
		BundleDigest:      req.Bundle.Digest(),
		State:             model.RunRunning,
		Created:           now,
		Started:           &now,
		Version:           buildinfo.Get().Version,
		Distributed:       true,
	}
	for _, s := range scenarios {
		planned := s.Spec.Trials.Count
		if req.Trials > 0 {
			planned = req.Trials
		}
		run.Scenarios = append(run.Scenarios, model.ScenarioRef{Name: s.Metadata.Name, SpecDigest: s.Source.Digest, Trials: planned})
	}
	actor := req.Actor
	if actor == "" {
		actor = "coordinator-client"
	}
	// The guard writes its own audit records (allow and refuse) and
	// returns errs.KindGuard on refusal; nothing has been persisted yet.
	if err := c.cfg.Guard.Authorize(ctx, core.GuardRequest{
		Run: runID, Actor: actor, Env: rs.env, Project: rs.project, Scenarios: scenarios, Mode: model.ModeLive,
	}); err != nil {
		return nil, err
	}

	key := rs.env.Spec.Limits.ConcurrencyKey
	if key == "" {
		key = rs.env.Metadata.Name
	}
	maxConc := rs.env.Spec.Limits.MaxConcurrentTrials
	err = pgstore.Tx(ctx, c.pool, func(tx pgx.Tx) error {
		if err := pgstore.InsertRun(ctx, tx, run, &req.Bundle); err != nil {
			return err
		}
		// The latest submission's declaration wins: the limit describes the
		// target's capacity, which the most recent environment file states.
		if _, err := tx.Exec(ctx, `
INSERT INTO target_limits (concurrency_key, max_concurrent) VALUES ($1, $2)
ON CONFLICT (concurrency_key) DO UPDATE SET max_concurrent = EXCLUDED.max_concurrent, updated_at = now()`,
			key, maxConc); err != nil {
			return err
		}
		for i, s := range scenarios {
			if err := c.enqueueInitial(ctx, tx, run, s, run.Scenarios[i].Trials, key); err != nil {
				return err
			}
		}
		if err := pgstore.Audit(ctx, tx, model.AuditRecord{
			Run: runID, Actor: actor, Action: "submit", Decision: model.AuditAllow,
			Subject: "run " + string(runID), Environment: run.Environment,
			Detail: map[string]any{"bundleDigest": run.BundleDigest, "seed": run.Seed.String(), "concurrencyKey": key, "maxConcurrentTrials": maxConc},
		}); err != nil {
			return err
		}
		if err := notify(ctx, tx, channelTasks, string(runID)); err != nil {
			return err
		}
		return notify(ctx, tx, channelRuns, string(runID))
	})
	if err != nil {
		return nil, wrapTx(op, err)
	}
	c.specs.put(runID, rs)
	c.tasksSignal.fire()
	c.runsSignal.fire()
	c.log.Info("run submitted", "run", runID, "environment", run.Environment, "scenarios", len(scenarios), "seed", run.Seed.String())
	return c.Status(ctx, runID)
}

// enqueueInitial enqueues a scenario's first window: every trial when the
// scenario is not sequential, min(Window, planned) when it is, and a single
// trial with the explorer's first prefix when exploration is exhaustive.
func (c *Coordinator) enqueueInitial(ctx context.Context, tx pgx.Tx, run *model.Run, s *spec.Scenario, planned int, key string) error {
	name := s.Metadata.Name
	switch {
	case exhaustive(s):
		prefix, ok := c.cfg.Explore(nil)
		if !ok {
			_, err := tx.Exec(ctx, "UPDATE run_scenarios SET state = 'completed' WHERE run_id = $1 AND scenario = $2", string(run.ID), name)
			return err
		}
		return c.insertTask(ctx, tx, run.ID, name, 0, key, prefix)
	case s.Spec.Trials.Sequential != nil:
		return c.insertTasks(ctx, tx, run.ID, name, 0, min(c.cfg.Window, planned), key)
	default:
		return c.insertTasks(ctx, tx, run.ID, name, 0, planned, key)
	}
}

// insertTasks enqueues indices [from, to) and advances next_index.
func (c *Coordinator) insertTasks(ctx context.Context, tx pgx.Tx, run ids.RunID, scenario string, from, to int, key string) error {
	if to <= from {
		return nil
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO tasks (run_id, scenario, trial_index, concurrency_key, state, max_attempts)
SELECT $1, $2, i, $3, 'pending', $4 FROM generate_series($5::int, $6::int - 1) AS i`,
		string(run), scenario, key, c.cfg.MaxAttempts, from, to); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, "UPDATE run_scenarios SET next_index = $3 WHERE run_id = $1 AND scenario = $2", string(run), scenario, to)
	return err
}

// insertTask enqueues one exploration trial with its forced prefix.
func (c *Coordinator) insertTask(ctx context.Context, tx pgx.Tx, run ids.RunID, scenario string, index int, key string, prefix []string) error {
	if prefix == nil {
		prefix = []string{}
	}
	pb, err := json.Marshal(prefix)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO tasks (run_id, scenario, trial_index, concurrency_key, state, max_attempts, schedule_prefix)
VALUES ($1, $2, $3, $4, 'pending', $5, $6)`, string(run), scenario, index, key, c.cfg.MaxAttempts, pb); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "UPDATE run_scenarios SET next_index = $3 WHERE run_id = $1 AND scenario = $2", string(run), scenario, index+1)
	return err
}

// rule builds a fresh stopping rule for a scenario with planned trials.
func (c *Coordinator) rule(s *spec.Scenario, planned int) (core.StoppingRule, error) {
	t := s.Spec.Trials.WithCount(planned)
	r, err := c.cfg.StoppingRules(&t)
	if err != nil {
		if errs.KindOf(err) == errs.KindInternal {
			return nil, errs.Wrap(errs.KindInvalidSpec, "coordinator.stopping_rule", err, "scenario "+s.Metadata.Name)
		}
		return nil, err
	}
	return r, nil
}

func exhaustive(s *spec.Scenario) bool {
	return s.Spec.Concurrency != nil && s.Spec.Concurrency.Strategy == spec.StrategyExhaustive
}

// wrapTx classifies an error returned from a transaction body: typed errors
// pass through, database errors become store errors.
func wrapTx(op string, err error) error {
	if err == nil {
		return nil
	}
	var e *errs.Error
	if errors.As(err, &e) {
		return err
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return errs.Wrap(errs.KindStore, op, err, "database operation failed")
	}
	return errs.Wrap(errs.KindUnavailable, op, err, "database unreachable")
}
