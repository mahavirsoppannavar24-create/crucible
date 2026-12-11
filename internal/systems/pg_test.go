package systems

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/testkit"
)

// pgFixture creates a database, declares it in the environment through a
// secret reference (the DSN never appears in the spec), and returns the
// fixture.
func pgFixture(t *testing.T) (*fixture, *testkit.PG) {
	t.Helper()
	pg := testkit.NewPG(t)
	env := spec.EnvironmentSpec{Databases: []spec.Database{{Name: "main", Driver: "postgres", DSN: "${env:CRUCIBLE_TEST_DSN}"}}}
	return open(t, env, map[string]string{"CRUCIBLE_TEST_DSN": pg.DSN}), pg
}

func sqlProbe(name, q string, args ...any) spec.Probe {
	return spec.Probe{Name: name, SQL: &spec.SQLProbe{Database: "main", Query: q, Args: args}}
}

func sqlStep(name, stmt string, args ...any) spec.Step {
	return spec.Step{Name: name, SQL: &spec.SQLExec{Database: "main", Statement: stmt, Args: args}}
}

func mustExec(t *testing.T, pg *testkit.PG, stmt string) {
	t.Helper()
	if _, err := pg.Pool.Exec(context.Background(), stmt); err != nil {
		t.Fatalf("%s: %v", stmt, err)
	}
}

func TestSQLProbeNormalizesValues(t *testing.T) {
	f, pg := pgFixture(t)
	mustExec(t, pg, `CREATE TABLE kinds (
		id bigint PRIMARY KEY, small smallint, i4 int, f8 float8, f4 float4,
		n_int numeric(10,0), n_dec numeric(10,2), n_big numeric(30,10), n_nan numeric,
		u uuid, ts timestamptz, d date, t time, iv interval, b bytea, j jsonb, js json,
		flag bool, txt text, tags text[], nums int[], ip inet, nothing text)`)
	mustExec(t, pg, `INSERT INTO kinds VALUES (
		9007199254740993, 7, 70000, 2.5, 0.5,
		12, 12.50, 12345678901234567890.1234567890, 'NaN',
		'3f2b8a52-6c0e-4b6f-9d33-1c1f6a7c0a11', '2026-12-10 16:19:00.123456+02', '2026-12-10', '16:19:05.5', '1 day 2 hours', '\xdeadbeef',
		'{"a": [1, 2.5, {"b": null}], "s": "x"}', '{"k": 1}',
		true, 'héllo', ARRAY['a','b'], ARRAY[1,2,3], '10.0.0.1', NULL)`)
	snap, err := f.snapshot(sqlProbe("kinds", `SELECT * FROM kinds`), state.Before)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Rows) != 1 {
		t.Fatalf("rows = %+v", snap.Rows)
	}
	r := snap.Rows[0]
	want := map[string]any{
		"id": int64(9007199254740993), "small": int64(7), "i4": int64(70000), "f8": 2.5, "f4": 0.5,
		"n_int": int64(12), "n_dec": 12.5, "n_big": "12345678901234567890.1234567890", "n_nan": "NaN",
		"u": "3f2b8a52-6c0e-4b6f-9d33-1c1f6a7c0a11", "ts": "2026-12-10T14:19:00.123456Z", "d": "2026-12-10T00:00:00Z",
		"t": "16:19:05.500000", "b": "3q2+7w==", "flag": true, "txt": "héllo", "ip": "10.0.0.1/32", "nothing": nil,
	}
	for k, w := range want {
		if got, ok := r[k]; !ok || got != w {
			t.Errorf("%s = %#v (present=%v), want %#v", k, got, ok, w)
		}
	}
	if tags, _ := r["tags"].([]any); len(tags) != 2 || tags[0] != "a" || tags[1] != "b" {
		t.Errorf("tags = %#v", r["tags"])
	}
	if nums, _ := r["nums"].([]any); len(nums) != 3 || nums[2] != int64(3) {
		t.Errorf("nums = %#v", r["nums"])
	}
	j, _ := r["j"].(map[string]any)
	if arr, _ := j["a"].([]any); len(arr) != 3 || arr[0] != int64(1) || arr[1] != 2.5 || arr[2].(map[string]any)["b"] != nil || j["s"] != "x" {
		t.Errorf("jsonb = %#v", r["j"])
	}
	if js, _ := r["js"].(map[string]any); js["k"] != int64(1) {
		t.Errorf("json = %#v", r["js"])
	}
	if iv, _ := r["iv"].(string); !strings.Contains(iv, "1 days") {
		t.Errorf("interval = %#v", r["iv"])
	}
	// What the journal holds is what the runner got.
	js := f.events(journal.KindSnapshot)[0].Snapshot
	if rows := f.blobRows(js); len(rows) != 1 || rows[0]["u"] != want["u"] || rows[0]["n_big"] != want["n_big"] {
		t.Fatalf("blob rows = %+v", rows)
	}
}

func TestSQLProbeArgsAreTemplatedAndTyped(t *testing.T) {
	f, pg := pgFixture(t)
	mustExec(t, pg, `CREATE TABLE ev (id int PRIMARY KEY, owner text, at timestamptz)`)
	mustExec(t, pg, `INSERT INTO ev VALUES (1,'u123','2026-12-10T09:00:00Z'), (2,'other','2026-12-10T10:00:00Z'), (3,'u123','2026-12-11T09:00:00Z')`)
	// A templated string for a text column, a string for a timestamptz
	// column, and a JSON number (float64 3.0) for an integer column.
	snap, err := f.snapshot(sqlProbe("by-owner", `SELECT id FROM ev WHERE owner = $1 AND at >= $2 AND id < $3 ORDER BY id`,
		"${trial.uid}", "2026-12-10T00:00:00Z", float64(3)), state.Before)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Rows) != 1 || snap.Rows[0]["id"] != int64(1) {
		t.Fatalf("rows = %+v", snap.Rows)
	}
	// An argument is data: it cannot change the statement.
	snap, err = f.snapshot(sqlProbe("injection", `SELECT id FROM ev WHERE owner = $1`, "x' OR '1'='1"), state.Before)
	if err != nil || len(snap.Rows) != 0 {
		t.Fatalf("snap=%+v err=%v", snap, err)
	}
	// Missing template variable.
	_, err = f.snapshot(sqlProbe("bad", `SELECT $1::text`, "${trial.nope}"), state.Before)
	wantKind(t, err, errs.KindInvalidSpec)
}

func TestSQLProbeIsReadOnly(t *testing.T) {
	f, pg := pgFixture(t)
	mustExec(t, pg, `CREATE TABLE ledger (id int PRIMARY KEY, amount int)`)
	mustExec(t, pg, `INSERT INTO ledger VALUES (1, 100)`)

	attempts := map[string]string{
		"insert":              `INSERT INTO ledger VALUES (2, 5) RETURNING *`,
		"writable CTE":        `WITH x AS (INSERT INTO ledger VALUES (3, 5) RETURNING id) SELECT * FROM x`,
		"update":              `UPDATE ledger SET amount = 0 RETURNING *`,
		"delete":              `DELETE FROM ledger RETURNING *`,
		"ddl":                 `CREATE TABLE sneaky (id int)`,
		"truncate":            `TRUNCATE ledger`,
		"function with write": `SELECT nextval('ledger_seq')`,
	}
	mustExec(t, pg, `CREATE SEQUENCE ledger_seq`)
	for name, q := range attempts {
		t.Run(name, func(t *testing.T) {
			_, err := f.snapshot(sqlProbe("write", q), state.Before)
			wantKind(t, err, errs.KindProbe)
			mustContain(t, err.Error(), "SQLSTATE 25006")
		})
	}
	// A probe is one statement: a script that tries to leave read-only mode
	// and then write is refused as a whole, not run.
	_, err := f.snapshot(sqlProbe("script", `SET TRANSACTION READ WRITE; INSERT INTO ledger VALUES (4, 4)`), state.Before)
	wantKind(t, err, errs.KindProbe)
	rows, err := pg.Pool.Query(context.Background(), `SELECT id, amount FROM ledger ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var n int
	for rows.Next() {
		var id, amt int
		if err := rows.Scan(&id, &amt); err != nil {
			t.Fatal(err)
		}
		if id != 1 || amt != 100 {
			t.Fatalf("row %d/%d was modified by a probe", id, amt)
		}
		n++
	}
	if n != 1 {
		t.Fatalf("ledger has %d rows", n)
	}
	var exists bool
	if err := pg.Pool.QueryRow(context.Background(), `SELECT to_regclass('sneaky') IS NOT NULL`).Scan(&exists); err != nil || exists {
		t.Fatalf("DDL ran inside a probe: exists=%v err=%v", exists, err)
	}
	// The error text carries the server's reason, and each failure is journaled.
	for _, e := range f.events(journal.KindSnapshot) {
		if e.Snapshot.Error == "" || e.Snapshot.Rows != nil {
			t.Fatalf("failed probes journal an error and no rows: %+v", e.Snapshot)
		}
	}
	// The pool still works after the failed transactions.
	if _, err := f.snapshot(sqlProbe("ok", `SELECT 1 AS one`), state.After); err != nil {
		t.Fatal(err)
	}
}

func TestSQLProbeErrors(t *testing.T) {
	f, pg := pgFixture(t)
	_ = pg
	t.Run("syntax error", func(t *testing.T) {
		_, err := f.snapshot(sqlProbe("p", `SELEC 1`), state.Before)
		wantKind(t, err, errs.KindProbe)
		mustContain(t, err.Error(), "SQLSTATE 42601", `probe "p"`)
	})
	t.Run("duplicate column names", func(t *testing.T) {
		_, err := f.snapshot(sqlProbe("p", `SELECT 1 AS a, 2 AS a`), state.Before)
		wantKind(t, err, errs.KindProbe)
		mustContain(t, err.Error(), `"a" more than once`)
	})
	t.Run("row cap", func(t *testing.T) {
		_, err := f.snapshot(sqlProbe("p", `SELECT g FROM generate_series(1, 100001) g`), state.Before)
		wantKind(t, err, errs.KindProbe)
		mustContain(t, err.Error(), "more than 100000 rows")
	})
	t.Run("empty result is an empty list", func(t *testing.T) {
		snap, err := f.snapshot(sqlProbe("p", `SELECT 1 AS x WHERE false`), state.Before)
		if err != nil || snap.Rows == nil || len(snap.Rows) != 0 {
			t.Fatalf("snap=%+v err=%v", snap, err)
		}
		js := f.events(journal.KindSnapshot)
		last := js[len(js)-1].Snapshot
		data, _ := f.j.Blobs.Get(context.Background(), last.Rows.Digest)
		if string(data) != "[]" || last.RowCount != 0 {
			t.Fatalf("blob = %s count = %d", data, last.RowCount)
		}
	})
	t.Run("timeout", func(t *testing.T) {
		shortProbeTimeout(f.trial, 300*time.Millisecond)
		defer func() { f.trial.Scenario.Spec.Timeouts.Probe = "30s" }()
		start := time.Now()
		_, err := f.snapshot(sqlProbe("slow", `SELECT pg_sleep(10)`), state.Before)
		wantKind(t, err, errs.KindTimeout)
		if time.Since(start) > 5*time.Second {
			t.Fatalf("took %v", time.Since(start))
		}
		// The cancelled query released its connection.
		if _, err := f.snapshot(sqlProbe("ok", `SELECT 1 AS one`), state.Before); err != nil {
			t.Fatal(err)
		}
	})
}

func TestSQLSnapshotKeyAndRedaction(t *testing.T) {
	f, pg := pgFixture(t)
	mustExec(t, pg, `CREATE TABLE people (id int PRIMARY KEY, email text)`)
	mustExec(t, pg, `INSERT INTO people VALUES (1, 'SECRET-VALUE-9@example.com')`)
	f.trial.Redactor = maskRedactor{"SECRET-VALUE-9"}
	p := sqlProbe("people", `SELECT id, email FROM people`)
	p.Key = []string{"id"}
	snap, err := f.snapshot(p, state.After)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Rows[0]["email"] != "[REDACTED]@example.com" || snap.Key[0] != "id" {
		t.Fatalf("snapshot = %+v", snap)
	}
	js := f.events(journal.KindSnapshot)[0].Snapshot
	if js.Phase != state.After || js.Key[0] != "id" || js.RowCount != 1 {
		t.Fatalf("journal = %+v", js)
	}
	data, _ := f.j.Blobs.Get(context.Background(), js.Rows.Digest)
	if strings.Contains(string(data), "SECRET-VALUE-9") {
		t.Fatalf("unredacted rows stored: %s", data)
	}
}

func TestSQLStepsJournalAndCommit(t *testing.T) {
	f, pg := pgFixture(t)
	mustExec(t, pg, `CREATE TABLE users (id int PRIMARY KEY, name text UNIQUE)`)

	if err := f.step("setup", sqlStep("seed", `INSERT INTO users VALUES ($1, $2), ($3, $4)`, float64(1), "${trial.uid}", 2, "bob")); err != nil {
		t.Fatal(err)
	}
	// A multi-statement script, no arguments.
	if err := f.step("setup", sqlStep("script", `INSERT INTO users VALUES (10, 'x'); INSERT INTO users VALUES (11, 'y'); UPDATE users SET name = 'z' WHERE id = 11`)); err != nil {
		t.Fatal(err)
	}
	snap, err := f.snapshot(sqlProbe("users", `SELECT id, name FROM users ORDER BY id`), state.Before)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Rows) != 4 || snap.Rows[0]["name"] != "u123" || snap.Rows[3]["name"] != "z" {
		t.Fatalf("rows = %+v", snap.Rows)
	}

	// A failing statement: nothing is committed (the whole step is one
	// transaction) and the failure is journaled.
	err = f.step("setup", sqlStep("dup", `INSERT INTO users VALUES (20, 'new'); INSERT INTO users VALUES (21, 'bob')`))
	wantKind(t, err, errs.KindProbe)
	mustContain(t, err.Error(), "SQLSTATE 23505", `setup step "dup"`)
	snap, _ = f.snapshot(sqlProbe("users", `SELECT id FROM users WHERE id >= 20`), state.After)
	if len(snap.Rows) != 0 {
		t.Fatalf("a failed step left rows behind: %+v", snap.Rows)
	}

	err = f.step("teardown", sqlStep("cleanup", `DELETE FROM users WHERE id >= 10`))
	if err != nil {
		t.Fatal(err)
	}

	st := f.events(journal.KindStep)
	if len(st) != 4 {
		t.Fatalf("step events = %d", len(st))
	}
	if s := st[0].Step; !s.OK || s.Kind != "sql" || s.Phase != "setup" || s.Name != "seed" || s.Detail != "2 rows affected" || s.Duration <= 0 {
		t.Fatalf("seed event = %+v", s)
	}
	if s := st[2].Step; s.OK || s.Name != "dup" || !strings.Contains(s.Detail, "23505") {
		t.Fatalf("failed event = %+v", s)
	}
	if s := st[3].Step; !s.OK || s.Phase != "teardown" || s.Detail != "2 rows affected" {
		t.Fatalf("teardown event = %+v", s)
	}
}

func TestSQLStepTimeoutAndCancellation(t *testing.T) {
	f, _ := pgFixture(t)
	f.trial.Scenario.Spec.Timeouts.Setup = "300ms"
	start := time.Now()
	err := f.step("setup", sqlStep("slow", `SELECT pg_sleep(10)`))
	wantKind(t, err, errs.KindTimeout)
	mustContain(t, err.Error(), "300ms")
	if time.Since(start) > 5*time.Second {
		t.Fatalf("took %v", time.Since(start))
	}
	st := f.events(journal.KindStep)
	if len(st) != 1 || st[0].Step.OK {
		t.Fatalf("a timed-out step is journaled as failed: %+v", st)
	}

	f.trial.Scenario.Spec.Timeouts.Setup = "60s"
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(150 * time.Millisecond); cancel() }()
	st2 := sqlStep("slow2", `SELECT pg_sleep(10)`)
	err = f.sys.Steps().Run(ctx, f.trial, "setup", &st2)
	wantKind(t, err, errs.KindCancelled)
	if n := len(f.events(journal.KindStep)); n != 2 {
		t.Fatalf("the cancelled step must still be journaled; events = %d", n)
	}
}

func TestSQLUnreachableDatabaseDoesNotLeakTheDSN(t *testing.T) {
	env := spec.EnvironmentSpec{Databases: []spec.Database{{Name: "main", DSN: "${env:CRUCIBLE_TEST_DSN}"}}}
	f := open(t, env, map[string]string{"CRUCIBLE_TEST_DSN": "postgres://app:pw-s3cret@127.0.0.1:1/shop?sslmode=disable&connect_timeout=2"})
	_, err := f.snapshot(sqlProbe("p", `SELECT 1`), state.Before)
	wantKind(t, err, errs.KindProbe)
	if strings.Contains(err.Error(), "pw-s3cret") {
		t.Fatalf("password in error: %v", err)
	}
	err = f.step("setup", sqlStep("s", `SELECT 1`))
	wantKind(t, err, errs.KindProbe)
	for _, e := range f.j.Recorder.Events() {
		if b, _ := json.Marshal(e); strings.Contains(string(b), "pw-s3cret") {
			t.Fatalf("password in journal: %s", b)
		}
	}
}

func TestSQLDSNErrors(t *testing.T) {
	_, err := Open(context.Background(), &spec.Environment{Spec: spec.EnvironmentSpec{Databases: []spec.Database{{Name: "main", DSN: "${env:CRUCIBLE_TEST_NOPE}"}}}}, testSecrets(nil))
	wantKind(t, err, errs.KindConfig)
	mustContain(t, err.Error(), "CRUCIBLE_TEST_NOPE")

	_, err = Open(context.Background(), &spec.Environment{Spec: spec.EnvironmentSpec{Databases: []spec.Database{{Name: "main", DSN: "postgres://u:hunter2@h:notaport/db"}}}}, testSecrets(nil))
	wantKind(t, err, errs.KindConfig)
	if strings.Contains(err.Error(), "hunter2") {
		t.Fatalf("password in error: %v", err)
	}
	_, err = Open(context.Background(), &spec.Environment{Spec: spec.EnvironmentSpec{Databases: []spec.Database{{Name: "main", Driver: "mysql", DSN: "x"}}}}, testSecrets(nil))
	wantKind(t, err, errs.KindInvalidSpec)
	_, err = Open(context.Background(), &spec.Environment{Spec: spec.EnvironmentSpec{Databases: []spec.Database{
		{Name: "main", DSN: "postgres://u@127.0.0.1:1/x"}, {Name: "main", DSN: "postgres://u@127.0.0.1:1/y"}}}}, testSecrets(nil))
	wantKind(t, err, errs.KindInvalidSpec)
}

func TestSQLPoolIsBoundedAndConcurrent(t *testing.T) {
	f, pg := pgFixture(t)
	mustExec(t, pg, `CREATE TABLE c (n int)`)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f.step("setup", sqlStep("ins", `INSERT INTO c VALUES (1)`)); err != nil {
				t.Error(err)
			}
			if _, err := f.snapshot(sqlProbe("n", `SELECT count(*) AS n FROM c`), state.Before); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	snap, err := f.snapshot(sqlProbe("n", `SELECT count(*) AS n FROM c`), state.After)
	if err != nil || snap.Rows[0]["n"] != int64(32) {
		t.Fatalf("snap=%+v err=%v", snap, err)
	}
	var conns int
	if err := pg.Pool.QueryRow(context.Background(), `SELECT count(*) FROM pg_stat_activity WHERE application_name = 'crucible' AND datname = current_database()`).Scan(&conns); err != nil {
		t.Fatal(err)
	}
	if conns > poolSize {
		t.Fatalf("%d connections from one Systems, pool size is %d", conns, poolSize)
	}
}
