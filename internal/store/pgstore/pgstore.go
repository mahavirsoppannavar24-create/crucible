// Package pgstore implements store.Store on PostgreSQL (schema version 1,
// internal/store/migrate). It is the persistence layer of distributed mode:
// the coordinator (internal/dist) composes the exported transaction-scoped
// helpers in this package with its own task-leasing statements so that a
// fenced completion, the trial result insert and the scenario advance commit
// atomically.
//
// Conventions:
//
//   - The pool is owned by the caller; Close does not close it.
//   - uint64 seeds are stored as their two's-complement bigint.
//   - The runs.run column holds the model.Run document; the other columns
//     are projections for queries. One extra top-level key, "bundleBlob",
//     records the content digest of the bundle blob, because run.BundleDigest
//     is the order-independent digest of the bundle's documents (spec.Bundle
//     Digest), not the digest of any stored byte string. model.Run decoding
//     ignores the key.
//   - Every timestamp written by this package comes from the database clock.
package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
	"github.com/crucible-verify/crucible/internal/store/migrate"
)

// DB is the query surface shared by *pgxpool.Pool, *pgxpool.Conn and pgx.Tx,
// so every helper can run standalone or inside a caller's transaction.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Store is the PostgreSQL implementation of store.Store.
type Store struct {
	pool  *pgxpool.Pool
	blobs *Blobs
}

var (
	_ store.Store       = (*Store)(nil)
	_ journal.BlobStore = (*Blobs)(nil)
)

// Open returns a Store over pool after checking that the database schema is
// exactly the version this binary embeds (migrate.Latest) with unmodified
// migrations. A missing, older, newer or edited schema is errs.KindConflict;
// an unreachable database is errs.KindUnavailable.
func Open(ctx context.Context, pool *pgxpool.Pool) (*Store, error) {
	if pool == nil {
		return nil, errs.New(errs.KindConfig, "pgstore.open", "no database pool configured").
			WithHint("set CRUCIBLE_DATABASE_URL")
	}
	if err := CheckSchema(ctx, pool); err != nil {
		return nil, err
	}
	return &Store{pool: pool, blobs: &Blobs{db: pool}}, nil
}

// Pool returns the underlying pool.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Close implements store.Store. The pool belongs to the caller.
func (s *Store) Close() error { return nil }

// CheckSchema verifies that every embedded migration is applied with its
// recorded checksum and that nothing newer is applied. It never creates or
// alters anything, so it is safe as a readiness probe.
func CheckSchema(ctx context.Context, db DB) error {
	const op = "pgstore.schema"
	var exists bool
	if err := db.QueryRow(ctx, "SELECT to_regclass('crucible_schema_migrations') IS NOT NULL").Scan(&exists); err != nil {
		return errs.Wrap(errs.KindUnavailable, op, err, "cannot query database")
	}
	if !exists {
		return errs.New(errs.KindConflict, op, "database has no crucible schema").
			WithHint("run `crucible migrate up` against this database")
	}
	ms, err := migrate.Migrations()
	if err != nil {
		return errs.Wrap(errs.KindInternal, op, err, "embedded migrations are invalid")
	}
	rows, err := db.Query(ctx, "SELECT version, name, checksum FROM crucible_schema_migrations ORDER BY version")
	if err != nil {
		return errs.Wrap(errs.KindUnavailable, op, err, "cannot read schema version")
	}
	type applied struct {
		version        int
		name, checksum string
	}
	got, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (applied, error) {
		var a applied
		err := r.Scan(&a.version, &a.name, &a.checksum)
		return a, err
	})
	if err != nil {
		return errs.Wrap(errs.KindUnavailable, op, err, "cannot read schema version")
	}
	byVersion := map[int]migrate.Migration{}
	for _, m := range ms {
		byVersion[m.Version] = m
	}
	have := map[int]bool{}
	for _, a := range got {
		m, ok := byVersion[a.version]
		if !ok {
			return errs.Newf(errs.KindConflict, op, "database schema version %d is newer than this binary supports (latest %d)", a.version, migrate.Latest()).
				WithHint("upgrade crucible before connecting it to this database")
		}
		if m.Checksum != a.checksum {
			return errs.Newf(errs.KindConflict, op, "migration %04d_%s applied to this database differs from the embedded file", m.Version, m.Name).
				WithHint("applied migrations must never be edited; restore the original file or use a fresh database")
		}
		have[a.version] = true
	}
	for _, m := range ms {
		if !have[m.Version] {
			return errs.Newf(errs.KindConflict, op, "database schema is at an older version: migration %04d_%s is not applied (latest %d)", m.Version, m.Name, migrate.Latest()).
				WithHint("run `crucible migrate up`")
		}
	}
	return nil
}

// Tx runs fn in a transaction on pool and retries the whole transaction on
// deadlock and serialization failures, which PostgreSQL resolves by
// aborting one participant. fn must therefore be safe to re-run: it must
// not have side effects outside the transaction.
func Tx(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) error {
	const attempts = 5
	var err error
	for i := 0; i < attempts; i++ {
		err = pgx.BeginFunc(ctx, pool, fn)
		if err == nil || !retryable(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(i+1) * 5 * time.Millisecond):
		}
	}
	return err
}

func retryable(err error) bool {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return pg.Code == "40P01" || pg.Code == "40001"
	}
	return false
}

// pgCode returns the SQLSTATE of err, or "".
func pgCode(err error) string {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return pg.Code
	}
	return ""
}

// wrapDB classifies a database error. Errors that are already typed pass
// through unchanged so callers can return helper errors as they are.
func wrapDB(op string, err error, msg string) error {
	if err == nil {
		return nil
	}
	var e *errs.Error
	if errors.As(err, &e) {
		return err
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return errs.Wrap(errs.KindStore, op, err, msg)
	}
	return errs.Wrap(errs.KindUnavailable, op, err, msg)
}

// --- runs -----------------------------------------------------------------

// CreateRun implements store.Store.
func (s *Store) CreateRun(ctx context.Context, run *model.Run, bundle *spec.Bundle) error {
	return Tx(ctx, s.pool, func(tx pgx.Tx) error { return InsertRun(ctx, tx, run, bundle) })
}

// InsertRun validates run and bundle, stores the bundle and inserts the run
// and one run_scenarios row per run.Scenarios entry. It sets
// run.BundleDigest when empty and run.Created when zero.
func InsertRun(ctx context.Context, db DB, run *model.Run, bundle *spec.Bundle) error {
	const op = "pgstore.create_run"
	if run == nil || bundle == nil {
		return errs.New(errs.KindInternal, op, "run and bundle are required")
	}
	if _, err := ids.ParseRunID(string(run.ID)); err != nil {
		return errs.Wrap(errs.KindUsage, op, err, "invalid run id")
	}
	if err := CheckBundle(bundle); err != nil {
		return err
	}
	digest := bundle.Digest()
	if run.BundleDigest == "" {
		run.BundleDigest = digest
	} else if run.BundleDigest != digest {
		return errs.Newf(errs.KindConflict, op, "run bundle digest %s does not match the bundle (%s)", run.BundleDigest, digest)
	}
	if run.EnvironmentDigest == "" {
		run.EnvironmentDigest = bundle.Environment.Digest
	}
	if run.Environment == "" {
		run.Environment = bundle.Environment.Name
	}
	if run.Mode != model.ModeLive && run.Mode != model.ModeReplay {
		return errs.Newf(errs.KindUsage, op, "invalid run mode %q", run.Mode)
	}
	if !knownState(run.State) {
		return errs.Newf(errs.KindUsage, op, "invalid run state %q", run.State)
	}
	if len(run.Scenarios) == 0 {
		return errs.New(errs.KindUsage, op, "a run needs at least one scenario")
	}
	for _, sc := range run.Scenarios {
		if _, ok := bundle.Scenario(sc.Name); !ok {
			return errs.Newf(errs.KindUsage, op, "scenario %q is not in the bundle", sc.Name)
		}
		if sc.Trials <= 0 {
			return errs.Newf(errs.KindUsage, op, "scenario %q plans %d trials; at least one is required", sc.Name, sc.Trials)
		}
	}
	var now time.Time
	if err := db.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		return wrapDB(op, err, "read database clock")
	}
	if run.Created.IsZero() {
		run.Created = now.UTC()
	}
	if run.State == model.RunRunning && run.Started == nil {
		t := run.Created
		run.Started = &t
	}

	bb, err := json.Marshal(bundle)
	if err != nil {
		return errs.Wrap(errs.KindInternal, op, err, "encode bundle")
	}
	bundleBlob, err := putBlob(ctx, db, journal.Digest(bb), bb)
	if err != nil {
		return err
	}
	doc, err := runDocument(run, bundleBlob)
	if err != nil {
		return errs.Wrap(errs.KindInternal, op, err, "encode run")
	}
	var replayOf *string
	if run.ReplayOf != "" {
		r := string(run.ReplayOf)
		replayOf = &r
	}
	var errMsg *string
	if run.Error != "" {
		errMsg = &run.Error
	}
	_, err = db.Exec(ctx, `
INSERT INTO runs (id, label, seed, mode, replay_of, environment, environment_digest, bundle_digest,
                  state, version, distributed, error, run, created_at, started_at, finished_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`,
		string(run.ID), run.Label, int64(run.Seed), string(run.Mode), replayOf, run.Environment,
		run.EnvironmentDigest, run.BundleDigest, string(run.State), run.Version, run.Distributed,
		errMsg, doc, run.Created, run.Started, run.Finished)
	if err != nil {
		if pgCode(err) == "23505" {
			return errs.Newf(errs.KindConflict, op, "run %s already exists", run.ID)
		}
		return wrapDB(op, err, "insert run")
	}
	for _, sc := range run.Scenarios {
		d, _ := bundle.Scenario(sc.Name)
		digest := sc.SpecDigest
		if digest == "" {
			digest = d.Digest
		}
		if _, err := db.Exec(ctx, `
INSERT INTO run_scenarios (run_id, scenario, spec_digest, planned_trials) VALUES ($1, $2, $3, $4)`,
			string(run.ID), sc.Name, digest, sc.Trials); err != nil {
			if pgCode(err) == "23505" {
				return errs.Newf(errs.KindUsage, op, "scenario %q is listed twice", sc.Name)
			}
			return wrapDB(op, err, "insert run scenario")
		}
	}
	return nil
}

// CheckBundle verifies that every document's digest matches its bytes.
func CheckBundle(b *spec.Bundle) error {
	const op = "pgstore.bundle"
	check := func(d *spec.Document) error {
		if got := spec.DigestBytes(d.Bytes); got != d.Digest {
			return errs.Newf(errs.KindInvalidSpec, op, "document %s (%s) has digest %s but its content digests to %s", d.Name, d.Path, d.Digest, got)
		}
		return nil
	}
	if b.Project != nil {
		if err := check(b.Project); err != nil {
			return err
		}
	}
	if err := check(&b.Environment); err != nil {
		return err
	}
	for i := range b.Scenarios {
		if err := check(&b.Scenarios[i]); err != nil {
			return err
		}
	}
	return nil
}

func runDocument(run *model.Run, bundleBlob string) ([]byte, error) {
	b, err := json.Marshal(run)
	if err != nil {
		return nil, err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	bb, _ := json.Marshal(bundleBlob)
	m["bundleBlob"] = bb
	return json.Marshal(m)
}

func knownState(s model.RunState) bool {
	switch s {
	case model.RunPending, model.RunRunning, model.RunCancelling, model.RunCancelled, model.RunCompleted, model.RunFailed:
		return true
	}
	return false
}

// GetRun implements store.Reader.
func (s *Store) GetRun(ctx context.Context, id ids.RunID) (*model.Run, error) {
	return GetRun(ctx, s.pool, id)
}

// GetRun reads one run.
func GetRun(ctx context.Context, db DB, id ids.RunID) (*model.Run, error) {
	var doc []byte
	err := db.QueryRow(ctx, "SELECT run FROM runs WHERE id = $1", string(id)).Scan(&doc)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errs.Newf(errs.KindNotFound, "pgstore.get_run", "run %s not found", id)
	}
	if err != nil {
		return nil, wrapDB("pgstore.get_run", err, "read run")
	}
	return decodeRun(doc)
}

// LockRun reads one run and locks its row until the transaction ends.
func LockRun(ctx context.Context, tx pgx.Tx, id ids.RunID) (*model.Run, error) {
	var doc []byte
	err := tx.QueryRow(ctx, "SELECT run FROM runs WHERE id = $1 FOR UPDATE", string(id)).Scan(&doc)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errs.Newf(errs.KindNotFound, "pgstore.lock_run", "run %s not found", id)
	}
	if err != nil {
		return nil, wrapDB("pgstore.lock_run", err, "read run")
	}
	return decodeRun(doc)
}

func decodeRun(doc []byte) (*model.Run, error) {
	var r model.Run
	if err := json.Unmarshal(doc, &r); err != nil {
		return nil, errs.Wrap(errs.KindStore, "pgstore.run", err, "stored run document is not valid")
	}
	return &r, nil
}

// ListRuns implements store.Reader.
func (s *Store) ListRuns(ctx context.Context, f store.RunFilter) ([]model.Run, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
SELECT run FROM runs
WHERE ($1 = '' OR label = $1) AND ($2 = '' OR state = $2)
ORDER BY created_at DESC, id DESC
LIMIT $3`, f.Label, string(f.State), limit)
	if err != nil {
		return nil, wrapDB("pgstore.list_runs", err, "list runs")
	}
	docs, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		return nil, wrapDB("pgstore.list_runs", err, "list runs")
	}
	out := make([]model.Run, 0, len(docs))
	for _, d := range docs {
		r, err := decodeRun(d)
		if err != nil {
			return nil, err
		}
		out = append(out, *r)
	}
	return out, nil
}

// SetRunState implements store.Store.
func (s *Store) SetRunState(ctx context.Context, id ids.RunID, state model.RunState, errMsg string) error {
	return Tx(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := SetRunStateTx(ctx, tx, id, state, errMsg)
		return err
	})
}

// SetRunStateTx transitions a run inside tx and returns the updated run.
// Transitions out of a terminal state are errs.KindConflict; re-setting the
// current terminal state is a no-op. A cancelling run may only become
// terminal. started is stamped on the first transition to running and
// finished on the transition to a terminal state, both from the database
// clock.
func SetRunStateTx(ctx context.Context, tx pgx.Tx, id ids.RunID, state model.RunState, errMsg string) (*model.Run, error) {
	const op = "pgstore.set_run_state"
	if !knownState(state) {
		return nil, errs.Newf(errs.KindUsage, op, "invalid run state %q", state)
	}
	var (
		doc []byte
		now time.Time
	)
	err := tx.QueryRow(ctx, "SELECT run, now() FROM runs WHERE id = $1 FOR UPDATE", string(id)).Scan(&doc, &now)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errs.Newf(errs.KindNotFound, op, "run %s not found", id)
	}
	if err != nil {
		return nil, wrapDB(op, err, "read run")
	}
	run, err := decodeRun(doc)
	if err != nil {
		return nil, err
	}
	if run.State.Terminal() {
		if run.State == state {
			return run, nil
		}
		return nil, errs.Newf(errs.KindConflict, op, "run %s is %s; it cannot become %s", id, run.State, state)
	}
	if run.State == model.RunCancelling && !state.Terminal() && state != model.RunCancelling {
		return nil, errs.Newf(errs.KindConflict, op, "run %s is cancelling; it cannot become %s", id, state)
	}
	now = now.UTC()
	patch := map[string]any{"state": state}
	run.State = state
	if state == model.RunRunning && run.Started == nil {
		run.Started = &now
		patch["started"] = now
	}
	if state.Terminal() {
		run.Finished = &now
		patch["finished"] = now
	}
	var errCol *string
	if errMsg != "" {
		run.Error = errMsg
		patch["error"] = errMsg
		errCol = &errMsg
	}
	pb, err := json.Marshal(patch)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, op, err, "encode run patch")
	}
	_, err = tx.Exec(ctx, `
UPDATE runs SET state = $2, run = run || $3::jsonb,
       error = COALESCE($4, error),
       started_at = CASE WHEN $2 = 'running' THEN COALESCE(started_at, now()) ELSE started_at END,
       finished_at = CASE WHEN $2 IN ('cancelled', 'completed', 'failed') THEN now() ELSE finished_at END
WHERE id = $1`, string(id), string(state), pb, errCol)
	if err != nil {
		return nil, wrapDB(op, err, "update run")
	}
	return run, nil
}

// --- bundles --------------------------------------------------------------

// GetBundle implements store.Reader.
func (s *Store) GetBundle(ctx context.Context, id ids.RunID) (*spec.Bundle, error) {
	return GetBundle(ctx, s.pool, id)
}

// GetBundle reads the bundle a run executes and verifies it against the
// run's bundle digest and every document's own digest.
func GetBundle(ctx context.Context, db DB, id ids.RunID) (*spec.Bundle, error) {
	const op = "pgstore.get_bundle"
	var (
		blob   *string
		digest string
	)
	err := db.QueryRow(ctx, "SELECT run->>'bundleBlob', bundle_digest FROM runs WHERE id = $1", string(id)).Scan(&blob, &digest)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errs.Newf(errs.KindNotFound, op, "run %s not found", id)
	}
	if err != nil {
		return nil, wrapDB(op, err, "read run")
	}
	if blob == nil {
		return nil, errs.Newf(errs.KindStore, op, "run %s has no bundle reference", id)
	}
	data, err := getBlob(ctx, db, *blob)
	if err != nil {
		return nil, err
	}
	var b spec.Bundle
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, errs.Wrap(errs.KindStore, op, err, "stored bundle is not valid JSON")
	}
	if err := CheckBundle(&b); err != nil {
		return nil, errs.Wrap(errs.KindStore, op, err, "stored bundle failed verification")
	}
	if got := b.Digest(); got != digest {
		return nil, errs.Newf(errs.KindStore, op, "stored bundle digests to %s, run records %s", got, digest)
	}
	return &b, nil
}

// --- audit ----------------------------------------------------------------

// Audit implements store.Store and core.AuditSink.
func (s *Store) Audit(ctx context.Context, r model.AuditRecord) error {
	return Audit(ctx, s.pool, r)
}

// Audit appends one record to audit_log. A zero At is stamped by the
// database clock.
func Audit(ctx context.Context, db DB, r model.AuditRecord) error {
	const op = "pgstore.audit"
	if r.Decision != model.AuditAllow && r.Decision != model.AuditRefuse {
		return errs.Newf(errs.KindUsage, op, "audit decision must be %q or %q, got %q", model.AuditAllow, model.AuditRefuse, r.Decision)
	}
	if r.Actor == "" || r.Action == "" || r.Subject == "" {
		return errs.New(errs.KindUsage, op, "audit records need actor, action and subject")
	}
	var detail []byte
	if r.Detail != nil {
		b, err := json.Marshal(r.Detail)
		if err != nil {
			return errs.Wrap(errs.KindUsage, op, err, "audit detail is not JSON-encodable")
		}
		detail = b
	}
	var at *time.Time
	if !r.At.IsZero() {
		at = &r.At
	}
	_, err := db.Exec(ctx, `
INSERT INTO audit_log (at, run_id, actor, action, decision, subject, environment, reason, detail)
VALUES (COALESCE($1, now()), NULLIF($2, ''), $3, $4, $5, $6, NULLIF($7, ''), NULLIF($8, ''), $9)`,
		at, string(r.Run), r.Actor, r.Action, r.Decision, r.Subject, r.Environment, r.Reason, detail)
	return wrapDB(op, err, "append audit record")
}

// ListAudit returns the audit records of a run in insertion order (for
// operators and tests; the audit log itself is append-only).
func ListAudit(ctx context.Context, db DB, run ids.RunID) ([]model.AuditRecord, error) {
	rows, err := db.Query(ctx, `
SELECT at, COALESCE(run_id, ''), actor, action, decision, subject, COALESCE(environment, ''), COALESCE(reason, ''), detail
FROM audit_log WHERE ($1 = '' OR run_id = $1) ORDER BY id`, string(run))
	if err != nil {
		return nil, wrapDB("pgstore.audit", err, "list audit records")
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (model.AuditRecord, error) {
		var (
			a      model.AuditRecord
			runID  string
			detail []byte
		)
		if err := r.Scan(&a.At, &runID, &a.Actor, &a.Action, &a.Decision, &a.Subject, &a.Environment, &a.Reason, &detail); err != nil {
			return a, err
		}
		a.Run = ids.RunID(runID)
		if detail != nil {
			var d any
			if err := json.Unmarshal(detail, &d); err != nil {
				return a, fmt.Errorf("decode audit detail: %w", err)
			}
			a.Detail = d
		}
		return a, nil
	})
}
