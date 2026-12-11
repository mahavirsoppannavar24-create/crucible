// Package migrate applies Crucible's PostgreSQL schema migrations.
//
// Migrations are embedded SQL files named NNNN_description.sql, applied in
// version order, each in its own transaction, under a session-level
// advisory lock so that concurrently starting coordinators cannot race. The
// checksum of every applied migration is recorded; a mismatch (an applied
// file was edited) or a database newer than the binary stops startup rather
// than guessing.
package migrate

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"sort"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/crucible-verify/crucible/internal/errs"
)

//go:embed migrations/*.sql
var files embed.FS

// lockKey is the advisory lock key ("crucible" as int64 bytes).
const lockKey int64 = 0x6372756369626c65

// Migration is one embedded schema migration.
type Migration struct {
	Version  int
	Name     string
	SQL      string
	Checksum string
}

// Applied is a migration recorded in the database.
type Applied struct {
	Version   int
	Name      string
	Checksum  string
	AppliedAt time.Time
}

var fileName = regexp.MustCompile(`^(\d{4})_([a-z0-9_]+)\.sql$`)

// Migrations returns the embedded migrations in version order.
func Migrations() ([]Migration, error) {
	entries, err := fs.ReadDir(files, "migrations")
	if err != nil {
		return nil, err
	}
	var out []Migration
	seen := map[int]bool{}
	for _, e := range entries {
		m := fileName.FindStringSubmatch(e.Name())
		if m == nil {
			return nil, fmt.Errorf("migrate: unexpected file %s", e.Name())
		}
		v, _ := strconv.Atoi(m[1])
		if seen[v] {
			return nil, fmt.Errorf("migrate: duplicate version %d", v)
		}
		seen[v] = true
		b, err := files.ReadFile(path.Join("migrations", e.Name()))
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(b)
		out = append(out, Migration{Version: v, Name: m[2], SQL: string(b), Checksum: hex.EncodeToString(sum[:])})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	for i, m := range out {
		if m.Version != i+1 {
			return nil, fmt.Errorf("migrate: versions must be contiguous from 1; found %d at position %d", m.Version, i+1)
		}
	}
	return out, nil
}

const createTable = `CREATE TABLE IF NOT EXISTS crucible_schema_migrations (
    version     integer PRIMARY KEY,
    name        text NOT NULL,
    checksum    text NOT NULL,
    applied_at  timestamptz NOT NULL DEFAULT now()
)`

// Apply brings the database schema up to date and returns the versions it
// applied (empty when already current).
func Apply(ctx context.Context, pool *pgxpool.Pool) ([]int, error) {
	ms, err := Migrations()
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, "migrate", err, "embedded migrations are invalid")
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, errs.Wrap(errs.KindUnavailable, "migrate", err, "cannot connect to database")
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", lockKey); err != nil {
		return nil, errs.Wrap(errs.KindStore, "migrate", err, "cannot take migration lock")
	}
	defer func() {
		// Use a fresh context: the caller's may be cancelled, and the lock
		// must not outlive this call on a pooled connection.
		uctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(uctx, "SELECT pg_advisory_unlock($1)", lockKey)
	}()
	if _, err := conn.Exec(ctx, createTable); err != nil {
		return nil, errs.Wrap(errs.KindStore, "migrate", err, "cannot create migrations table")
	}
	applied, err := status(ctx, conn.Conn())
	if err != nil {
		return nil, err
	}
	byVersion := map[int]Migration{}
	for _, m := range ms {
		byVersion[m.Version] = m
	}
	done := map[int]bool{}
	for _, a := range applied {
		m, ok := byVersion[a.Version]
		if !ok {
			return nil, errs.Newf(errs.KindConflict, "migrate",
				"database schema version %d is newer than this binary supports (latest %d)", a.Version, len(ms)).
				WithHint("upgrade crucible before connecting it to this database")
		}
		if m.Checksum != a.Checksum {
			return nil, errs.Newf(errs.KindConflict, "migrate",
				"migration %04d_%s differs from the version applied on %s", m.Version, m.Name, a.AppliedAt.Format(time.RFC3339))
		}
		done[a.Version] = true
	}
	var ran []int
	for _, m := range ms {
		if done[m.Version] {
			continue
		}
		if err := applyOne(ctx, conn.Conn(), m); err != nil {
			return ran, err
		}
		ran = append(ran, m.Version)
	}
	return ran, nil
}

func applyOne(ctx context.Context, conn *pgx.Conn, m Migration) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return errs.Wrap(errs.KindStore, "migrate", err, "begin")
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit
	// Simple protocol: migration files contain multiple statements.
	if _, err := tx.Conn().PgConn().Exec(ctx, m.SQL).ReadAll(); err != nil {
		return errs.Wrap(errs.KindStore, "migrate", err, fmt.Sprintf("migration %04d_%s failed", m.Version, m.Name))
	}
	if _, err := tx.Exec(ctx, "INSERT INTO crucible_schema_migrations (version, name, checksum) VALUES ($1, $2, $3)", m.Version, m.Name, m.Checksum); err != nil {
		return errs.Wrap(errs.KindStore, "migrate", err, "record migration")
	}
	if err := tx.Commit(ctx); err != nil {
		return errs.Wrap(errs.KindStore, "migrate", err, "commit")
	}
	return nil
}

// Status returns the applied migrations. It only reads: on a database that
// was never migrated (no migrations table) it returns none, so every
// embedded migration is pending, and it needs no CREATE privilege.
func Status(ctx context.Context, pool *pgxpool.Pool) ([]Applied, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, errs.Wrap(errs.KindUnavailable, "migrate", err, "cannot connect to database")
	}
	defer conn.Release()
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT to_regclass('crucible_schema_migrations') IS NOT NULL").Scan(&exists); err != nil {
		return nil, errs.Wrap(errs.KindStore, "migrate", err, "read migrations table")
	}
	if !exists {
		return nil, nil
	}
	return status(ctx, conn.Conn())
}

func status(ctx context.Context, conn *pgx.Conn) ([]Applied, error) {
	rows, err := conn.Query(ctx, "SELECT version, name, checksum, applied_at FROM crucible_schema_migrations ORDER BY version")
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, "migrate", err, "read migrations table")
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Applied, error) {
		var a Applied
		err := r.Scan(&a.Version, &a.Name, &a.Checksum, &a.AppliedAt)
		return a, err
	})
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, "migrate", err, "read migrations table")
	}
	return out, nil
}

// Latest returns the newest embedded schema version.
func Latest() int {
	ms, err := Migrations()
	if err != nil || len(ms) == 0 {
		return 0
	}
	return ms[len(ms)-1].Version
}
