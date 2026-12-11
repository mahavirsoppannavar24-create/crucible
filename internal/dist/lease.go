package dist

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/store/pgstore"
)

// Lock order. Every transaction that changes a leased or pending task takes
// its locks in the order
//
//	run_scenarios row -> tasks rows -> target_limits rows (sorted) -> runs row
//
// Leasing locks pending tasks with SKIP LOCKED (it never waits on a task)
// and then target_limits rows in key order; heartbeats lock one task row
// and nothing else. Completion, failure, reaping and cancellation lock the
// scenario row first, which also serializes the advance computation per
// scenario. With this order no two coordinator transactions can wait on
// each other in a cycle; pgstore.Tx still retries on deadlock as a
// safeguard.

// Task states.
const (
	taskPending   = "pending"
	taskLeased    = "leased"
	taskSucceeded = "succeeded"
	taskFailed    = "failed"
	taskCancelled = "cancelled"
	taskDead      = "dead"
)

// RegisterWorker records (or refreshes) a worker.
func (c *Coordinator) RegisterWorker(ctx context.Context, req *RegisterRequest) error {
	const op = "coordinator.register"
	if req.ID == "" || req.Hostname == "" {
		return errs.New(errs.KindUsage, op, "worker id and hostname are required")
	}
	if req.Capacity < 1 || req.Capacity > 1024 {
		return errs.Newf(errs.KindUsage, op, "capacity must be between 1 and 1024, got %d", req.Capacity)
	}
	labels := req.Labels
	if labels == nil {
		labels = map[string]string{}
	}
	lb, err := json.Marshal(labels)
	if err != nil {
		return errs.Wrap(errs.KindUsage, op, err, "labels")
	}
	_, err = c.pool.Exec(ctx, `
INSERT INTO workers (id, hostname, version, capacity, labels) VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (id) DO UPDATE SET hostname = EXCLUDED.hostname, version = EXCLUDED.version,
    capacity = EXCLUDED.capacity, labels = EXCLUDED.labels, last_seen_at = now()`,
		string(req.ID), req.Hostname, req.Version, req.Capacity, lb)
	if err != nil {
		return wrapTx(op, err)
	}
	c.log.Info("worker registered", "worker", req.ID, "hostname", req.Hostname, "capacity", req.Capacity)
	return nil
}

// Lease grants up to max pending tasks to worker. When none is available it
// long-polls for up to wait, waking on enqueue notifications and re-checking
// at least every PollInterval (which also picks up tasks whose retry
// backoff elapsed).
func (c *Coordinator) Lease(ctx context.Context, worker ids.WorkerID, max int, wait time.Duration) ([]LeasedTask, error) {
	const op = "coordinator.lease"
	if worker == "" {
		return nil, errs.New(errs.KindUsage, op, "worker id is required")
	}
	if max < 1 {
		return nil, errs.Newf(errs.KindUsage, op, "max must be at least 1, got %d", max)
	}
	max = min(max, maxLeaseBatch)
	wait = min(max0(wait), maxLeaseWait)
	deadline := time.Now().Add(wait)
	for {
		// Take the wake-up channel before looking, so an enqueue that
		// commits while we look is not missed.
		woken := c.tasksSignal.wait()
		got, err := c.leaseOnce(ctx, worker, max)
		if err != nil || len(got) > 0 {
			return got, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return []LeasedTask{}, nil
		}
		t := time.NewTimer(min(remaining, c.cfg.PollInterval))
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, errs.Wrap(errs.KindCancelled, op, ctx.Err(), "lease request abandoned")
		case <-woken:
		case <-t.C:
		}
		t.Stop()
	}
}

func max0(d time.Duration) time.Duration {
	if d < 0 {
		return 0
	}
	return d
}

type candidate struct {
	id  int64
	key string
}

func (c *Coordinator) leaseOnce(ctx context.Context, worker ids.WorkerID, max int) ([]LeasedTask, error) {
	const op = "coordinator.lease"
	var out []LeasedTask
	ttlMs := c.cfg.LeaseTTL.Milliseconds()
	err := pgstore.Tx(ctx, c.pool, func(tx pgx.Tx) error {
		out = nil
		tag, err := tx.Exec(ctx, "UPDATE workers SET last_seen_at = now() WHERE id = $1", string(worker))
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return errs.Newf(errs.KindNotFound, op, "worker %s is not registered", worker).
				WithHint("POST /v1/workers/register before leasing")
		}
		// Keys already at their limit are excluded from the candidate scan
		// so their backlog cannot crowd out other targets. This read takes
		// no locks and is only a hint; the authoritative count below runs
		// under the key's row lock.
		rows, err := tx.Query(ctx, `
SELECT l.concurrency_key FROM target_limits l
WHERE l.max_concurrent > 0
  AND (SELECT count(*) FROM tasks t WHERE t.concurrency_key = l.concurrency_key AND t.state = 'leased') >= l.max_concurrent`)
		if err != nil {
			return err
		}
		saturated, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		if saturated == nil {
			saturated = []string{}
		}
		rows, err = tx.Query(ctx, `
SELECT id, concurrency_key FROM tasks
WHERE state = 'pending' AND not_before <= now() AND NOT (concurrency_key = ANY($1))
ORDER BY priority DESC, created_at, id
LIMIT $2
FOR UPDATE SKIP LOCKED`, saturated, max*4)
		if err != nil {
			return err
		}
		cands, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (candidate, error) {
			var cd candidate
			err := r.Scan(&cd.id, &cd.key)
			return cd, err
		})
		if err != nil || len(cands) == 0 {
			return err
		}
		var keys []string
		for _, cd := range cands {
			if !slices.Contains(keys, cd.key) {
				keys = append(keys, cd.key)
			}
		}
		sort.Strings(keys)
		// allowed[key] < 0 means unlimited.
		allowed := map[string]int{}
		for _, k := range keys {
			var limit int
			err := tx.QueryRow(ctx, "SELECT max_concurrent FROM target_limits WHERE concurrency_key = $1 FOR UPDATE", k).Scan(&limit)
			if isNoRows(err) {
				c.log.Warn("task references a concurrency key without a limits row; treating it as unlimited", "key", k)
				allowed[k] = -1
				continue
			}
			if err != nil {
				return err
			}
			if limit == 0 {
				allowed[k] = -1
				continue
			}
			var active int
			if err := tx.QueryRow(ctx, "SELECT count(*) FROM tasks WHERE concurrency_key = $1 AND state = 'leased'", k).Scan(&active); err != nil {
				return err
			}
			allowed[k] = max0i(limit - active)
		}
		var chosen []int64
		for _, cd := range cands {
			if len(chosen) == max {
				break
			}
			switch a := allowed[cd.key]; {
			case a == 0:
				continue
			case a > 0:
				allowed[cd.key] = a - 1
			}
			chosen = append(chosen, cd.id)
		}
		if len(chosen) == 0 {
			return nil
		}
		rows, err = tx.Query(ctx, `
UPDATE tasks SET state = 'leased', attempt = attempt + 1, lease_owner = $2,
       lease_expires_at = now() + $3 * interval '1 millisecond',
       fencing_token = nextval('fencing_token_seq'), updated_at = now()
WHERE id = ANY($1) AND state = 'pending'
RETURNING id, run_id, scenario, trial_index, attempt, fencing_token, lease_expires_at, schedule_prefix`,
			chosen, string(worker), ttlMs)
		if err != nil {
			return err
		}
		type granted struct {
			task    Task
			lease   Lease
			runID   string
			prefixB []byte
		}
		gs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (granted, error) {
			var g granted
			err := r.Scan(&g.task.ID, &g.runID, &g.task.Scenario, &g.task.Index, &g.task.Attempt,
				&g.lease.Token, &g.lease.ExpiresAt, &g.prefixB)
			return g, err
		})
		if err != nil {
			return err
		}
		var (
			taskIDs  []int64
			attempts []int32
			tokens   []int64
			runIDs   []string
		)
		for _, g := range gs {
			taskIDs = append(taskIDs, g.task.ID)
			attempts = append(attempts, int32(g.task.Attempt))
			tokens = append(tokens, g.lease.Token)
			if !slices.Contains(runIDs, g.runID) {
				runIDs = append(runIDs, g.runID)
			}
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO task_attempts (task_id, attempt, fencing_token, worker_id)
SELECT t, a, f, $4 FROM unnest($1::bigint[], $2::int[], $3::bigint[]) AS u(t, a, f)`,
			taskIDs, attempts, tokens, string(worker)); err != nil {
			return err
		}
		runs := map[string]model.Run{}
		rows, err = tx.Query(ctx, "SELECT id, run FROM runs WHERE id = ANY($1)", runIDs)
		if err != nil {
			return err
		}
		for rows.Next() {
			var (
				id  string
				doc []byte
			)
			if err := rows.Scan(&id, &doc); err != nil {
				rows.Close()
				return err
			}
			var r model.Run
			if err := json.Unmarshal(doc, &r); err != nil {
				rows.Close()
				return errs.Wrap(errs.KindStore, op, err, "stored run document is not valid")
			}
			runs[id] = r
		}
		if err := rows.Err(); err != nil {
			return err
		}
		for _, g := range gs {
			g.task.Run = runs[g.runID]
			if len(g.prefixB) > 0 && string(g.prefixB) != "null" {
				if err := json.Unmarshal(g.prefixB, &g.task.SchedulePrefix); err != nil {
					return errs.Wrap(errs.KindStore, op, err, "stored schedule prefix is not valid")
				}
			}
			g.lease.TTLMs = ttlMs
			g.lease.ExpiresAt = g.lease.ExpiresAt.UTC()
			out = append(out, LeasedTask{Task: g.task, Lease: g.lease})
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Task.ID < out[j].Task.ID })
		return nil
	})
	if err != nil {
		return nil, wrapTx(op, err)
	}
	if out == nil {
		out = []LeasedTask{}
	}
	for _, lt := range out {
		c.log.Debug("task leased", "worker", worker, "task", lt.Task.ID, "trial", trialKey(lt.Task), "attempt", lt.Task.Attempt, "token", lt.Lease.Token)
	}
	return out, nil
}

func max0i(i int) int {
	if i < 0 {
		return 0
	}
	return i
}

func trialKey(t Task) string {
	return ids.TrialKey{Run: t.Run.ID, Scenario: t.Scenario, Index: t.Index}.String()
}

// Heartbeat extends a lease. It fails with errs.KindLeaseLost when token is
// not the task's current token, the task is no longer leased, or the lease
// already expired by the database clock (even if the reaper has not yet
// requeued it): a worker must never keep running on an expired lease.
func (c *Coordinator) Heartbeat(ctx context.Context, token int64) (*HeartbeatResponse, error) {
	var hb HeartbeatResponse
	err := c.pool.QueryRow(ctx, `
UPDATE tasks SET lease_expires_at = now() + $2 * interval '1 millisecond', updated_at = now()
WHERE id = (SELECT task_id FROM task_attempts WHERE fencing_token = $1)
  AND fencing_token = $1 AND state = 'leased' AND lease_expires_at > now()
RETURNING lease_expires_at, cancel_requested`, token, c.cfg.LeaseTTL.Milliseconds()).Scan(&hb.ExpiresAt, &hb.Cancel)
	if isNoRows(err) {
		return nil, errs.Newf(errs.KindLeaseLost, "coordinator.heartbeat", "lease %d is no longer held", token).
			WithHint("the lease expired or the task was re-leased; abandon the trial")
	}
	if err != nil {
		return nil, wrapTx("coordinator.heartbeat", err)
	}
	hb.ExpiresAt = hb.ExpiresAt.UTC()
	return &hb, nil
}

// lockedTask is a task row locked FOR UPDATE together with the attempt the
// presented token belongs to.
type lockedTask struct {
	id          int64
	run         ids.RunID
	scenario    string
	index       int
	state       string
	attempt     int
	maxAttempts int
	token       *int64
	cancel      bool
	owner       string

	tokenAttempt int
	tokenWorker  string
	tokenOutcome string
	scenarioOpen bool
}

// lockLease locates the task a token was issued for and locks, in order,
// its scenario row and its task row.
func lockLease(ctx context.Context, tx pgx.Tx, token int64) (*lockedTask, error) {
	var (
		lt    lockedTask
		runID string
	)
	err := tx.QueryRow(ctx, `
SELECT t.id, t.run_id, t.scenario, a.attempt, a.worker_id, a.outcome
FROM task_attempts a JOIN tasks t ON t.id = a.task_id
WHERE a.fencing_token = $1`, token).Scan(&lt.id, &runID, &lt.scenario, &lt.tokenAttempt, &lt.tokenWorker, &lt.tokenOutcome)
	if isNoRows(err) {
		return nil, errs.Newf(errs.KindNotFound, "coordinator.lease", "no lease with token %d", token)
	}
	if err != nil {
		return nil, err
	}
	lt.run = ids.RunID(runID)
	open, err := lockScenario(ctx, tx, lt.run, lt.scenario)
	if err != nil {
		return nil, err
	}
	lt.scenarioOpen = open
	var owner *string
	err = tx.QueryRow(ctx, `
SELECT trial_index, state, attempt, max_attempts, fencing_token, cancel_requested, lease_owner
FROM tasks WHERE id = $1 FOR UPDATE`, lt.id).Scan(&lt.index, &lt.state, &lt.attempt, &lt.maxAttempts, &lt.token, &lt.cancel, &owner)
	if err != nil {
		return nil, err
	}
	if owner != nil {
		lt.owner = *owner
	}
	return &lt, nil
}

// lockScenario locks a scenario row and reports whether it still accepts
// work (state running).
func lockScenario(ctx context.Context, tx pgx.Tx, run ids.RunID, scenario string) (bool, error) {
	var state string
	err := tx.QueryRow(ctx, "SELECT state FROM run_scenarios WHERE run_id = $1 AND scenario = $2 FOR UPDATE",
		string(run), scenario).Scan(&state)
	if err != nil {
		return false, err
	}
	return state == "running", nil
}

func (lt *lockedTask) holds(token int64) bool {
	return lt.state == taskLeased && lt.token != nil && *lt.token == token
}

// markStale records that a write under token arrived after the token
// stopped being current. Final outcomes (succeeded, failed, cancelled) are
// kept: they describe what the attempt itself reported.
func markStale(ctx context.Context, tx pgx.Tx, token int64, what string) error {
	_, err := tx.Exec(ctx, `
UPDATE task_attempts SET outcome = 'rejected_stale', finished_at = COALESCE(finished_at, now()),
       error = $2
WHERE fencing_token = $1 AND outcome IN ('running', 'lease_expired')`, token, what)
	return err
}

func staleError(token int64, lt *lockedTask) error {
	cur := "none"
	if lt.token != nil {
		cur = fmt.Sprint(*lt.token)
	}
	return errs.Newf(errs.KindStaleFence, "coordinator.fence",
		"token %d is stale: the task is %s with current token %s", token, lt.state, cur).
		WithSubject(ids.TrialKey{Run: lt.run, Scenario: lt.scenario, Index: lt.index}.String()).
		WithHint("the lease was lost; discard this result")
}

// Complete records the result produced under token. It is accepted only if
// token is the task's current lease; a retry of an accepted completion is
// acknowledged without change. Every blob the result references must
// already be stored.
func (c *Coordinator) Complete(ctx context.Context, token int64, req *CompleteRequest) (*Accepted, error) {
	const op = "coordinator.complete"
	var (
		acc      Accepted
		stale    error
		enqueued bool
	)
	err := pgstore.Tx(ctx, c.pool, func(tx pgx.Tx) error {
		stale, enqueued = nil, false
		lt, err := lockLease(ctx, tx, token)
		if err != nil {
			return err
		}
		if lt.state == taskSucceeded && lt.token != nil && *lt.token == token {
			acc = Accepted{Accepted: true, State: taskSucceeded}
			return nil
		}
		if !lt.holds(token) {
			stale = staleError(token, lt)
			return markStale(ctx, tx, token, "completion rejected: stale fencing token")
		}
		r := req.Result
		if r.Run != lt.run || r.Scenario != lt.scenario || r.Index != lt.index {
			return errs.Newf(errs.KindUsage, op, "result is for trial %s but lease %d is for %s",
				r.Key(), token, ids.TrialKey{Run: lt.run, Scenario: lt.scenario, Index: lt.index})
		}
		if r.Attempt == 0 {
			r.Attempt = lt.attempt
		}
		if r.Attempt != lt.attempt {
			return errs.Newf(errs.KindUsage, op, "result carries attempt %d but lease %d is attempt %d", r.Attempt, token, lt.attempt)
		}
		r.Worker = lt.tokenWorker
		need := append([]string(nil), req.Blobs...)
		if r.JournalBlob != "" {
			need = append(need, r.JournalBlob)
		}
		missing, err := pgstore.MissingBlobs(ctx, tx, need)
		if err != nil {
			return err
		}
		if len(missing) > 0 {
			return errs.Newf(errs.KindConflict, op, "%d referenced blobs are not stored (first: %s)", len(missing), missing[0]).
				WithHint("upload them with PUT /v1/blobs/{digest}, then complete again")
		}
		if _, err := pgstore.InsertTrialResult(ctx, tx, &r, &token); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
UPDATE tasks SET state = 'succeeded', lease_expires_at = NULL, last_error = NULL, updated_at = now() WHERE id = $1`, lt.id); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
UPDATE task_attempts SET outcome = 'succeeded', finished_at = now() WHERE fencing_token = $1`, token); err != nil {
			return err
		}
		enqueued, err = c.advance(ctx, tx, lt.run, lt.scenario)
		if err != nil {
			return err
		}
		acc = Accepted{Accepted: true, State: taskSucceeded}
		return c.notifyAfter(ctx, tx, lt.run, enqueued)
	})
	if err != nil {
		return nil, wrapTx(op, err)
	}
	if stale != nil {
		c.log.Info("stale completion rejected", "token", token, "error", stale)
		return nil, stale
	}
	c.wake(enqueued)
	return &acc, nil
}

// Fail ends the attempt under token. With cancellation requested (run
// cancelled) or the scenario already decided, the task is cancelled.
// Otherwise a retryable failure requeues the task with backoff while
// attempts remain; a final failure marks it failed and records an error
// result so the trial still appears in statistics and reports.
func (c *Coordinator) Fail(ctx context.Context, token int64, req *FailRequest) (*Accepted, error) {
	const op = "coordinator.fail"
	msg := truncate(req.Error, 4096)
	if msg == "" {
		msg = "worker reported failure without a message"
	}
	var (
		acc      Accepted
		stale    error
		enqueued bool
	)
	err := pgstore.Tx(ctx, c.pool, func(tx pgx.Tx) error {
		stale, enqueued = nil, false
		lt, err := lockLease(ctx, tx, token)
		if err != nil {
			return err
		}
		if !lt.holds(token) {
			if lt.token != nil && *lt.token == token && (lt.tokenOutcome == "failed" || lt.tokenOutcome == "cancelled") {
				acc = Accepted{Accepted: true, State: lt.state}
				return nil
			}
			stale = staleError(token, lt)
			return markStale(ctx, tx, token, "failure report rejected: stale fencing token")
		}
		var (
			next    string
			outcome = "failed"
		)
		switch {
		case lt.cancel || !lt.scenarioOpen:
			next, outcome = taskCancelled, "cancelled"
			_, err = tx.Exec(ctx, `
UPDATE tasks SET state = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, last_error = $2, updated_at = now()
WHERE id = $1`, lt.id, msg)
		case req.Retryable && lt.attempt < lt.maxAttempts:
			next = taskPending
			_, err = tx.Exec(ctx, `
UPDATE tasks SET state = 'pending', lease_owner = NULL, lease_expires_at = NULL, last_error = $2,
       not_before = now() + $3 * interval '1 millisecond', updated_at = now()
WHERE id = $1`, lt.id, msg, c.backoff(lt.attempt).Milliseconds())
		default:
			next = taskFailed
			_, err = tx.Exec(ctx, `
UPDATE tasks SET state = 'failed', lease_owner = NULL, lease_expires_at = NULL, last_error = $2, updated_at = now()
WHERE id = $1`, lt.id, msg)
			if err == nil {
				reason := fmt.Sprintf("attempt %d of %d failed: %s", lt.attempt, lt.maxAttempts, msg)
				err = c.recordSynthetic(ctx, tx, lt, &token, reason)
			}
		}
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
UPDATE task_attempts SET outcome = $2, finished_at = now(), error = $3 WHERE fencing_token = $1`, token, outcome, msg); err != nil {
			return err
		}
		enqueued, err = c.advance(ctx, tx, lt.run, lt.scenario)
		if err != nil {
			return err
		}
		enqueued = enqueued || next == taskPending
		acc = Accepted{Accepted: true, State: next}
		return c.notifyAfter(ctx, tx, lt.run, enqueued)
	})
	if err != nil {
		return nil, wrapTx(op, err)
	}
	if stale != nil {
		return nil, stale
	}
	c.wake(enqueued)
	return &acc, nil
}

// reapOnce expires every lease whose deadline passed by the database clock.
// Each task is handled in its own transaction so one slow scenario lock
// does not hold up the others.
func (c *Coordinator) reapOnce(ctx context.Context) (int, error) {
	rows, err := c.pool.Query(ctx, `
SELECT id, run_id, scenario FROM tasks
WHERE state = 'leased' AND lease_expires_at < now()
ORDER BY lease_expires_at LIMIT 256`)
	if err != nil {
		return 0, wrapTx("coordinator.reap", err)
	}
	type expired struct {
		id       int64
		run      string
		scenario string
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (expired, error) {
		var e expired
		err := r.Scan(&e.id, &e.run, &e.scenario)
		return e, err
	})
	if err != nil {
		return 0, wrapTx("coordinator.reap", err)
	}
	n := 0
	for _, e := range list {
		ok, err := c.reapTask(ctx, e.id, ids.RunID(e.run), e.scenario)
		if err != nil {
			return n, err
		}
		if ok {
			n++
		}
	}
	return n, nil
}

func (c *Coordinator) reapTask(ctx context.Context, id int64, run ids.RunID, scenario string) (bool, error) {
	var (
		reaped   bool
		enqueued bool
		outcome  string
		lt       lockedTask
	)
	err := pgstore.Tx(ctx, c.pool, func(tx pgx.Tx) error {
		reaped, enqueued = false, false
		open, err := lockScenario(ctx, tx, run, scenario)
		if err != nil {
			return err
		}
		lt = lockedTask{id: id, run: run, scenario: scenario, scenarioOpen: open}
		var owner *string
		err = tx.QueryRow(ctx, `
SELECT trial_index, attempt, max_attempts, fencing_token, cancel_requested, lease_owner FROM tasks
WHERE id = $1 AND state = 'leased' AND lease_expires_at < now()
FOR UPDATE SKIP LOCKED`, id).Scan(&lt.index, &lt.attempt, &lt.maxAttempts, &lt.token, &lt.cancel, &owner)
		if isNoRows(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if owner != nil {
			lt.owner = *owner
		}
		reaped = true
		if _, err := tx.Exec(ctx, `
UPDATE task_attempts SET outcome = 'lease_expired', finished_at = now(), error = 'lease expired'
WHERE fencing_token = $1 AND outcome = 'running'`, *lt.token); err != nil {
			return err
		}
		lastErr := fmt.Sprintf("lease of attempt %d expired (worker %s)", lt.attempt, lt.owner)
		switch {
		case lt.cancel || !lt.scenarioOpen:
			outcome = taskCancelled
			_, err = tx.Exec(ctx, `
UPDATE tasks SET state = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, last_error = $2, updated_at = now()
WHERE id = $1`, id, lastErr)
		case lt.attempt < lt.maxAttempts:
			outcome = taskPending
			enqueued = true
			_, err = tx.Exec(ctx, `
UPDATE tasks SET state = 'pending', lease_owner = NULL, lease_expires_at = NULL, last_error = $2,
       not_before = now() + $3 * interval '1 millisecond', updated_at = now()
WHERE id = $1`, id, lastErr, c.backoff(lt.attempt).Milliseconds())
		default:
			outcome = taskDead
			_, err = tx.Exec(ctx, `
UPDATE tasks SET state = 'dead', lease_owner = NULL, lease_expires_at = NULL, last_error = $2, updated_at = now()
WHERE id = $1`, id, lastErr)
			if err == nil {
				var lost int
				err = tx.QueryRow(ctx, `
SELECT count(*) FROM task_attempts WHERE task_id = $1 AND outcome IN ('lease_expired', 'rejected_stale')`, id).Scan(&lost)
				if err == nil {
					err = c.recordSynthetic(ctx, tx, &lt, nil, fmt.Sprintf("worker lost %d times", lost))
				}
			}
		}
		if err != nil {
			return err
		}
		adv, err := c.advance(ctx, tx, run, scenario)
		if err != nil {
			return err
		}
		enqueued = enqueued || adv
		return c.notifyAfter(ctx, tx, run, enqueued)
	})
	if err != nil {
		return false, wrapTx("coordinator.reap", err)
	}
	if reaped {
		c.log.Warn("lease expired", "trial", ids.TrialKey{Run: run, Scenario: scenario, Index: lt.index}.String(),
			"attempt", lt.attempt, "worker", lt.owner, "task", outcome)
		c.wake(enqueued)
	}
	return reaped, nil
}

// recordSynthetic records the error result of a trial that produced none
// (failed or dead task). Its journal fields are empty: no journal exists,
// and none is fabricated.
func (c *Coordinator) recordSynthetic(ctx context.Context, tx pgx.Tx, lt *lockedTask, token *int64, reason string) error {
	var (
		runSeed int64
		now     time.Time
	)
	if err := tx.QueryRow(ctx, "SELECT seed, now() FROM runs WHERE id = $1", string(lt.run)).Scan(&runSeed, &now); err != nil {
		return err
	}
	now = now.UTC()
	// The trial seed must be the one a worker would have used: a scenario
	// that pins trials.seed derives its trial seeds from that, not from the
	// run seed.
	rs, err := c.runSpec(ctx, tx, lt.run)
	if err != nil {
		return err
	}
	base := seed.Seed(uint64(runSeed))
	if sc := rs.scenarios[lt.scenario]; sc != nil {
		if base, err = sc.Spec.Trials.BaseSeed(base); err != nil {
			return errs.Wrap(errs.KindStore, "coordinator.synthesize", err, "scenario "+lt.scenario+" trials.seed")
		}
	}
	r := &model.TrialResult{
		Run:        lt.run,
		Scenario:   lt.scenario,
		Index:      lt.index,
		Attempt:    max(lt.attempt, 1),
		Seed:       seed.Trial(base, lt.scenario, lt.index),
		Verdict:    model.VerdictError,
		Reason:     reason,
		Error:      reason,
		Started:    now,
		Finished:   now,
		Sessions:   []model.SessionSummary{},
		Assertions: []model.AssertionResult{},
		Findings:   []model.Finding{},
	}
	_, err = pgstore.InsertTrialResult(ctx, tx, r, token)
	if errs.Is(err, errs.KindConflict) {
		// A result from another attempt is already recorded; it stands.
		c.log.Warn("not synthesizing an error result: the trial already has one", "trial", r.Key().String(), "reason", reason)
		return nil
	}
	return err
}

// notifyAfter queues the run-progress notification and, when tasks became
// available, the enqueue notification; both are delivered on commit.
func (c *Coordinator) notifyAfter(ctx context.Context, tx pgx.Tx, run ids.RunID, enqueued bool) error {
	if enqueued {
		if err := notify(ctx, tx, channelTasks, string(run)); err != nil {
			return err
		}
	}
	return notify(ctx, tx, channelRuns, string(run))
}

// wake wakes local waiters immediately after a commit; other coordinators
// sharing the database are woken by the PostgreSQL notification.
func (c *Coordinator) wake(enqueued bool) {
	if enqueued {
		c.tasksSignal.fire()
	}
	c.runsSignal.fire()
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	s = s[:n]
	for !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s + "..."
}
