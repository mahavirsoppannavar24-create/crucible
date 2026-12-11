package deploy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/store/migrate"
	"github.com/crucible-verify/crucible/internal/store/pgstore"
)

// TestDatabaseRolesKeepTheAuditLogAppendOnly applies initdb/crucible-roles.psql
// to a scratch database with psql, migrates it as the owner role, and checks
// that the coordinator's role can do what the coordinator does but cannot
// undo the audit log's append-only guarantee.
func TestDatabaseRolesKeepTheAuditLogAppendOnly(t *testing.T) {
	admin := os.Getenv("CRUCIBLE_TEST_PG")
	if admin == "" {
		t.Skip("CRUCIBLE_TEST_PG is not set; skipping the PostgreSQL role test")
	}
	psql, err := exec.LookPath("psql")
	if err != nil {
		t.Skip("psql is not on PATH; skipping the PostgreSQL role test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	// Roles are cluster-wide, so they carry the same unique suffix as the
	// database and are dropped with it.
	sfx := hex.EncodeToString(b)
	database, owner, app := "crucible_test_roles_"+sfx, "crucible_test_owner_"+sfx, "crucible_test_app_"+sfx
	ownerPW, appPW := "owner-"+sfx, "app-"+sfx

	run := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, psql, append([]string{admin, "--no-psqlrc", "-v", "ON_ERROR_STOP=1", "-q"}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("psql %v: %v\n%s", args, err, out)
		}
	}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), time.Minute)
		defer ccancel()
		cmd := exec.CommandContext(cctx, psql, admin, "--no-psqlrc", "-q",
			"-c", `DROP DATABASE IF EXISTS "`+database+`" WITH (FORCE)`,
			"-c", `DROP ROLE IF EXISTS "`+app+`"`,
			"-c", `DROP ROLE IF EXISTS "`+owner+`"`)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("cleanup: %v\n%s", err, out)
		}
	})
	run("-v", "database="+database, "-v", "owner_role="+owner, "-v", "owner_password="+ownerPW,
		"-v", "app_role="+app, "-v", "app_password="+appPW, "-f", filepath.Join("initdb", "crucible-roles.psql"))

	connect := func(role, password string) *pgxpool.Pool {
		t.Helper()
		u, err := url.Parse(admin)
		if err != nil {
			t.Fatal(err)
		}
		u.User = url.UserPassword(role, password)
		u.Path = "/" + database
		pool, err := pgxpool.New(ctx, u.String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		return pool
	}

	ownerPool := connect(owner, ownerPW)
	if _, err := migrate.Apply(ctx, ownerPool); err != nil {
		t.Fatalf("migrate up as the owner role: %v", err)
	}

	appPool := connect(app, appPW)
	st, err := pgstore.Open(ctx, appPool)
	if err != nil {
		t.Fatalf("the coordinator role cannot open the store: %v", err)
	}
	if err := st.Audit(ctx, model.AuditRecord{
		At: time.Now(), Actor: "test", Action: "guard", Decision: model.AuditAllow, Subject: "upstream calendar",
	}); err != nil {
		t.Fatalf("the coordinator role cannot append to the audit log: %v", err)
	}
	var token int64
	if err := appPool.QueryRow(ctx, "SELECT nextval('fencing_token_seq')").Scan(&token); err != nil {
		t.Fatalf("the coordinator role cannot draw a fencing token: %v", err)
	}

	for _, c := range []struct {
		stmt string
		code string
	}{
		{"DROP TRIGGER audit_log_immutable ON audit_log", "42501"},
		{"ALTER TABLE audit_log DISABLE TRIGGER audit_log_immutable", "42501"},
		{"TRUNCATE audit_log", "42501"},
		{"DELETE FROM audit_log", "42501"},
		{"DROP TABLE runs", "42501"},
		{"CREATE TABLE scratch (x int)", "42501"},
		// UPDATE is granted on every table; the trigger refuses it here.
		{"UPDATE audit_log SET reason = 'rewritten'", "P0001"},
	} {
		_, err := appPool.Exec(ctx, c.stmt)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != c.code {
			t.Errorf("%s as the coordinator role: got %v, want SQLSTATE %s", c.stmt, err, c.code)
		} else if c.code == "P0001" && !strings.Contains(pgErr.Message, "append-only") {
			t.Errorf("%s: %v", c.stmt, err)
		}
	}
	var n int
	if err := ownerPool.QueryRow(ctx, "SELECT count(*) FROM audit_log WHERE reason IS NULL").Scan(&n); err != nil || n != 1 {
		t.Errorf("audit log rows after the attempts = %d (%v), want the one record unchanged", n, err)
	}
}
