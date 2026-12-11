package migrate_test

import (
	"context"
	"testing"

	"github.com/crucible-verify/crucible/internal/store/migrate"
	"github.com/crucible-verify/crucible/internal/testkit"
)

func TestEmbeddedMigrations(t *testing.T) {
	ms, err := migrate.Migrations()
	if err != nil {
		t.Fatal(err)
	}
	if len(ms) == 0 || ms[0].Version != 1 || migrate.Latest() != len(ms) {
		t.Fatalf("migrations = %d, latest %d", len(ms), migrate.Latest())
	}
}

func TestApplyIsIdempotent(t *testing.T) {
	pg := testkit.NewPG(t)
	ctx := context.Background()
	ran, err := migrate.Apply(ctx, pg.Pool)
	if err != nil {
		t.Fatal(err)
	}
	if len(ran) != migrate.Latest() {
		t.Fatalf("applied %v", ran)
	}
	again, err := migrate.Apply(ctx, pg.Pool)
	if err != nil || len(again) != 0 {
		t.Fatalf("second apply = %v, %v", again, err)
	}
	st, err := migrate.Status(ctx, pg.Pool)
	if err != nil || len(st) != migrate.Latest() {
		t.Fatalf("status = %v, %v", st, err)
	}
	// The audit log is append-only.
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO audit_log (actor, action, decision, subject) VALUES ('t', 'guard', 'allow', 'x')`); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, `DELETE FROM audit_log`); err == nil {
		t.Fatal("audit_log delete succeeded")
	}
	// A leased task must carry its lease fields.
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO runs (id, seed, mode, environment, environment_digest, bundle_digest, state, version, run)
		VALUES ('r1', -1, 'live', 'local', 'sha256:x', 'sha256:y', 'running', 'test', '{}')`); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO run_scenarios (run_id, scenario, spec_digest, planned_trials) VALUES ('r1', 's', 'sha256:z', 10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO tasks (run_id, scenario, trial_index, concurrency_key, state) VALUES ('r1', 's', 0, 'local', 'leased')`); err == nil {
		t.Fatal("leased task without lease fields accepted")
	}
}

// Status only reads: on a never-migrated database it reports nothing
// applied (every embedded migration pending) and creates nothing.
func TestStatusOnFreshDatabaseCreatesNothing(t *testing.T) {
	pg := testkit.NewPG(t)
	ctx := context.Background()
	st, err := migrate.Status(ctx, pg.Pool)
	if err != nil || len(st) != 0 {
		t.Fatalf("status = %v, %v", st, err)
	}
	var exists bool
	if err := pg.Pool.QueryRow(ctx, "SELECT to_regclass('crucible_schema_migrations') IS NOT NULL").Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("Status created the migrations table")
	}
}

func TestChecksumMismatchIsRefused(t *testing.T) {
	pg := testkit.NewPG(t)
	ctx := context.Background()
	if _, err := migrate.Apply(ctx, pg.Pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, `UPDATE crucible_schema_migrations SET checksum = 'edited' WHERE version = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := migrate.Apply(ctx, pg.Pool); err == nil {
		t.Fatal("checksum mismatch not detected")
	}
}
