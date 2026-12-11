// Package store declares the persistence contract for runs, trial results,
// blobs and audit records. Two implementations exist: the local run
// directory (internal/store/rundir) and PostgreSQL for distributed mode
// (internal/store/pgstore). Schema migrations for PostgreSQL live in
// internal/store/migrate.
package store

import (
	"context"

	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

// Reader reads runs and results. It is implemented by both stores and by
// the coordinator client, so reports, comparisons and explanations are built
// the same way from a local run directory or a remote coordinator.
type Reader interface {
	GetRun(ctx context.Context, id ids.RunID) (*model.Run, error)
	// GetBundle returns the bundle a run executed.
	GetBundle(ctx context.Context, id ids.RunID) (*spec.Bundle, error)
	ListRuns(ctx context.Context, filter RunFilter) ([]model.Run, error)
	// ListTrials returns results for a scenario (all scenarios when empty),
	// ordered by scenario then index.
	ListTrials(ctx context.Context, id ids.RunID, scenario string) ([]model.TrialResult, error)
	// Blobs reads journals, bodies and snapshots by digest.
	Blobs() journal.BlobReader
}

// Store persists runs and their results.
//
// Idempotency contract: RecordTrial with an identical (run, scenario,
// index, attempt) as an already recorded result returns nil without
// change; a different attempt for an already recorded trial returns an
// error of kind errs.KindConflict. Exactly one result is recorded per trial.
// Missing runs are errs.KindNotFound.
type Store interface {
	Reader
	// CreateRun persists a new run and its bundle.
	CreateRun(ctx context.Context, run *model.Run, bundle *spec.Bundle) error
	// SetRunState transitions a run; transitions out of a terminal state
	// are rejected with errs.KindConflict.
	SetRunState(ctx context.Context, id ids.RunID, state model.RunState, errMsg string) error
	RecordTrial(ctx context.Context, result *model.TrialResult) error
	// BlobStore returns the writable blob store of the run's storage.
	BlobStore() journal.BlobStore
	Audit(ctx context.Context, r model.AuditRecord) error
	Close() error
}

// RunFilter selects runs.
type RunFilter struct {
	Label string
	State model.RunState
	// Limit bounds the result (most recent first); 0 means 50.
	Limit int
}
