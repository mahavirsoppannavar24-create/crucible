package main

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/crucible-verify/crucible/internal/testkit"
)

func TestMigrateIsIdempotentAndRecordsHistory(t *testing.T) {
	pg := testkit.NewPG(t)
	for range 2 {
		if err := migrate(t.Context(), pg.Pool); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := pg.Pool.QueryRow(t.Context(), "SELECT count(*) FROM calendar_schema_migrations").Scan(&n); err != nil || n != 1 {
		t.Fatalf("history rows = %d, %v", n, err)
	}
}

func TestMigrateRefusesEditedHistory(t *testing.T) {
	pg := testkit.NewPG(t)
	if err := migrate(t.Context(), pg.Pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(t.Context(), "UPDATE calendar_schema_migrations SET checksum = 'edited'"); err != nil {
		t.Fatal(err)
	}
	if err := migrate(t.Context(), pg.Pool); err == nil || !strings.Contains(err.Error(), "edited") {
		t.Fatalf("err = %v, want an edited-migration error", err)
	}
}

func TestMigrateRefusesDatabasesFromNewerBinaries(t *testing.T) {
	pg := testkit.NewPG(t)
	if err := migrate(t.Context(), pg.Pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(t.Context(), "INSERT INTO calendar_schema_migrations (version, name, checksum) VALUES (99, 'future', 'x')"); err != nil {
		t.Fatal(err)
	}
	if err := migrate(t.Context(), pg.Pool); err == nil || !strings.Contains(err.Error(), "99") {
		t.Fatalf("err = %v, want unknown-migration error", err)
	}
}

func TestConcurrentMigratorsApplyEachMigrationOnce(t *testing.T) {
	pg := testkit.NewPG(t)
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- migrate(context.Background(), pg.Pool)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestSchemaConstraintsHoldBelowTheAPI(t *testing.T) {
	pg := testkit.NewPG(t)
	if err := migrate(t.Context(), pg.Pool); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := pg.Pool.Exec(ctx, "INSERT INTO calendars (name) VALUES ('c')"); err != nil {
		t.Fatal(err)
	}
	bad := []string{
		"INSERT INTO events (calendar, summary, start_at, end_at) VALUES ('c', 'x', '2027-01-01T11:00Z', '2027-01-01T10:00Z')",
		"INSERT INTO events (calendar, summary, start_at, end_at) VALUES ('c', '', '2027-01-01T10:00Z', '2027-01-01T11:00Z')",
		"INSERT INTO events (calendar, summary, start_at, end_at) VALUES ('missing', 'x', '2027-01-01T10:00Z', '2027-01-01T11:00Z')",
	}
	for _, q := range bad {
		if _, err := pg.Pool.Exec(ctx, q); err == nil {
			t.Errorf("accepted: %s", q)
		}
	}
	var id string
	if err := pg.Pool.QueryRow(ctx, "INSERT INTO events (calendar, summary, start_at, end_at) VALUES ('c', 'x', '2027-01-01T10:00Z', '2027-01-01T11:00Z') RETURNING id").Scan(&id); err != nil || !strings.HasPrefix(id, "evt_") {
		t.Fatalf("generated id %q: %v", id, err)
	}
}

func TestMigrationFilesAreWellFormed(t *testing.T) {
	if _, err := loadMigrations(migrationFS); err != nil {
		t.Fatal(err)
	}
	bad := fstest.MapFS{"migrations/oops.sql": {Data: []byte("select 1")}}
	if _, err := loadMigrations(bad); err == nil {
		t.Fatal("accepted a migration file without a version prefix")
	}
	dup := fstest.MapFS{
		"migrations/0001_a.sql": {Data: []byte("select 1")},
		"migrations/0001_b.sql": {Data: []byte("select 2")},
	}
	if _, err := loadMigrations(dup); err == nil {
		t.Fatal("accepted duplicate versions")
	}
}
