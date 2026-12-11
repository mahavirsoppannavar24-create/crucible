package pgstore

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
)

// RecordTrial implements store.Store. Recording is idempotent per attempt:
// re-recording the attempt that is already stored returns nil without
// change, and any other attempt for the same trial is errs.KindConflict.
// The primary key on (run, scenario, index) is what makes a second result
// for a trial impossible, independent of the caller.
func (s *Store) RecordTrial(ctx context.Context, r *model.TrialResult) error {
	_, err := InsertTrialResult(ctx, s.pool, r, nil)
	return err
}

// InsertTrialResult records r. fencingToken is the lease token under which
// the result was produced (nil for results recorded without a lease, such as
// coordinator-synthesized results of dead tasks and local runs). It reports
// whether a row was inserted; an identical attempt already stored yields
// (false, nil).
func InsertTrialResult(ctx context.Context, db DB, r *model.TrialResult, fencingToken *int64) (bool, error) {
	const op = "pgstore.record_trial"
	if err := checkResult(r); err != nil {
		return false, err
	}
	doc, err := json.Marshal(r)
	if err != nil {
		return false, errs.Wrap(errs.KindInternal, op, err, "encode trial result")
	}
	var worker *string
	if r.Worker != "" {
		worker = &r.Worker
	}
	tag, err := db.Exec(ctx, `
INSERT INTO trial_results (run_id, scenario, trial_index, attempt, fencing_token, verdict,
                           journal_head, journal_blob, result, worker_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (run_id, scenario, trial_index) DO NOTHING`,
		string(r.Run), r.Scenario, r.Index, r.Attempt, fencingToken, string(r.Verdict),
		r.JournalHead, r.JournalBlob, doc, worker)
	if err != nil {
		if pgCode(err) == "23503" {
			return false, errs.Newf(errs.KindNotFound, op, "run %s has no scenario %q", r.Run, r.Scenario).WithSubject(r.Key().String())
		}
		return false, wrapDB(op, err, "insert trial result")
	}
	if tag.RowsAffected() == 1 {
		return true, nil
	}
	var attempt int
	err = db.QueryRow(ctx, "SELECT attempt FROM trial_results WHERE run_id = $1 AND scenario = $2 AND trial_index = $3",
		string(r.Run), r.Scenario, r.Index).Scan(&attempt)
	if err != nil {
		return false, wrapDB(op, err, "read existing trial result")
	}
	if attempt == r.Attempt {
		return false, nil
	}
	return false, errs.Newf(errs.KindConflict, op, "a result from attempt %d is already recorded; attempt %d is rejected", attempt, r.Attempt).
		WithSubject(r.Key().String())
}

func checkResult(r *model.TrialResult) error {
	const op = "pgstore.record_trial"
	if r == nil {
		return errs.New(errs.KindInternal, op, "nil trial result")
	}
	if _, err := ids.ParseRunID(string(r.Run)); err != nil {
		return errs.Wrap(errs.KindUsage, op, err, "invalid run id")
	}
	if r.Scenario == "" || r.Index < 0 {
		return errs.Newf(errs.KindUsage, op, "trial key %s is incomplete", r.Key())
	}
	if r.Attempt < 1 {
		return errs.Newf(errs.KindUsage, op, "attempt must be at least 1, got %d", r.Attempt).WithSubject(r.Key().String())
	}
	switch r.Verdict {
	case model.VerdictPass, model.VerdictFail, model.VerdictError, model.VerdictDiverged, model.VerdictCancelled:
	default:
		return errs.Newf(errs.KindUsage, op, "unknown verdict %q", r.Verdict).WithSubject(r.Key().String())
	}
	return nil
}

// ListTrials implements store.Reader.
func (s *Store) ListTrials(ctx context.Context, id ids.RunID, scenario string) ([]model.TrialResult, error) {
	return ListTrials(ctx, s.pool, id, scenario)
}

// ListTrials returns results ordered by scenario then index. A missing run
// is errs.KindNotFound; a run without results yields an empty slice.
func ListTrials(ctx context.Context, db DB, id ids.RunID, scenario string) ([]model.TrialResult, error) {
	const op = "pgstore.list_trials"
	var one int
	err := db.QueryRow(ctx, "SELECT 1 FROM runs WHERE id = $1", string(id)).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errs.Newf(errs.KindNotFound, op, "run %s not found", id)
	}
	if err != nil {
		return nil, wrapDB(op, err, "read run")
	}
	rows, err := db.Query(ctx, `
SELECT result FROM trial_results
WHERE run_id = $1 AND ($2 = '' OR scenario = $2)
ORDER BY scenario, trial_index`, string(id), scenario)
	if err != nil {
		return nil, wrapDB(op, err, "list trial results")
	}
	docs, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		return nil, wrapDB(op, err, "list trial results")
	}
	out := make([]model.TrialResult, 0, len(docs))
	for _, d := range docs {
		var r model.TrialResult
		if err := json.Unmarshal(d, &r); err != nil {
			return nil, errs.Wrap(errs.KindStore, op, err, "stored trial result is not valid")
		}
		out = append(out, r)
	}
	return out, nil
}
