package pgstore_test

import (
	"context"
	"errors"
	"io/fs"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
	"github.com/crucible-verify/crucible/internal/store/migrate"
	"github.com/crucible-verify/crucible/internal/store/pgstore"
	"github.com/crucible-verify/crucible/internal/testkit"
)

const envYAML = `apiVersion: crucible/v1alpha1
kind: Environment
metadata:
  name: ci
spec:
  designation: test
  upstreams:
    - name: calendar
      url: http://127.0.0.1:18250
  target:
    http:
      url: http://127.0.0.1:18251/run
`

const scenarioYAML = `apiVersion: crucible/v1alpha1
kind: Scenario
metadata:
  name: %s
spec:
  upstreams: [calendar]
  sessions:
    - name: booker
  trials:
    count: 4
`

func scenarioDoc(t *testing.T, name string) *spec.Scenario {
	t.Helper()
	s, err := spec.ParseScenario(name+".yaml", []byte(sprintf(scenarioYAML, name)), nil)
	if err != nil {
		t.Fatalf("scenario: %v", err)
	}
	return s
}

func testBundle(t *testing.T, scenarios ...string) *spec.Bundle {
	t.Helper()
	env, err := spec.ParseEnvironment("ci.yaml", []byte(envYAML))
	if err != nil {
		t.Fatalf("environment: %v", err)
	}
	var ss []*spec.Scenario
	for _, n := range scenarios {
		ss = append(ss, scenarioDoc(t, n))
	}
	b, err := spec.NewBundle(env, ss, nil)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func newRun(t *testing.T, b *spec.Bundle) *model.Run {
	t.Helper()
	id, err := ids.NewRunID(time.Now(), randReader{})
	if err != nil {
		t.Fatal(err)
	}
	r := &model.Run{
		ID:    id,
		Label: "nightly",
		// High bit set: exercises the two's-complement bigint mapping.
		Seed:    seed.Seed(0xfedcba9876543210),
		Mode:    model.ModeLive,
		State:   model.RunRunning,
		Version: "test",
	}
	for _, d := range b.Scenarios {
		r.Scenarios = append(r.Scenarios, model.ScenarioRef{Name: d.Name, SpecDigest: d.Digest, Trials: 4})
	}
	return r
}

func openStore(t *testing.T) (*pgstore.Store, *testkit.PG) {
	t.Helper()
	pg := testkit.NewPG(t)
	ctx := context.Background()
	if _, err := migrate.Apply(ctx, pg.Pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	s, err := pgstore.Open(ctx, pg.Pool)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return s, pg
}

func wantKind(t *testing.T, err error, k errs.Kind) {
	t.Helper()
	if !errs.Is(err, k) {
		t.Fatalf("error = %v (kind %v), want kind %v", err, errs.KindOf(err), k)
	}
}

func TestOpenChecksSchema(t *testing.T) {
	pg := testkit.NewPG(t)
	ctx := context.Background()
	_, err := pgstore.Open(ctx, pg.Pool)
	wantKind(t, err, errs.KindConflict)

	if _, err := migrate.Apply(ctx, pg.Pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pgstore.Open(ctx, pg.Pool); err != nil {
		t.Fatalf("open after migrate: %v", err)
	}

	if _, err := pg.Pool.Exec(ctx, "UPDATE crucible_schema_migrations SET checksum = 'edited' WHERE version = 1"); err != nil {
		t.Fatal(err)
	}
	_, err = pgstore.Open(ctx, pg.Pool)
	wantKind(t, err, errs.KindConflict)

	if _, err := pg.Pool.Exec(ctx, "UPDATE crucible_schema_migrations SET checksum = $1 WHERE version = 1", mustMigration(t).Checksum); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, "INSERT INTO crucible_schema_migrations (version, name, checksum) VALUES ($1, 'future', 'x')", migrate.Latest()+1); err != nil {
		t.Fatal(err)
	}
	_, err = pgstore.Open(ctx, pg.Pool)
	wantKind(t, err, errs.KindConflict)
}

func mustMigration(t *testing.T) migrate.Migration {
	ms, err := migrate.Migrations()
	if err != nil {
		t.Fatal(err)
	}
	return ms[0]
}

func TestRunRoundTripAndBundle(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	b := testBundle(t, "alpha", "beta")
	run := newRun(t, b)
	if err := s.CreateRun(ctx, run, b); err != nil {
		t.Fatalf("create: %v", err)
	}
	wantKind(t, s.CreateRun(ctx, run, b), errs.KindConflict)

	got, err := s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Seed != run.Seed || got.BundleDigest != b.Digest() || got.State != model.RunRunning || got.Started == nil {
		t.Fatalf("run round trip = %+v", got)
	}
	gb, err := s.GetBundle(ctx, run.ID)
	if err != nil {
		t.Fatalf("bundle: %v", err)
	}
	if gb.Digest() != b.Digest() || len(gb.Scenarios) != 2 {
		t.Fatalf("bundle round trip digest %s want %s", gb.Digest(), b.Digest())
	}
	if _, _, _, err := gb.Load(); err != nil {
		t.Fatalf("stored bundle does not load: %v", err)
	}

	list, err := s.ListRuns(ctx, store.RunFilter{Label: "nightly"})
	if err != nil || len(list) != 1 || list[0].ID != run.ID {
		t.Fatalf("list = %v, %v", list, err)
	}
	list, err = s.ListRuns(ctx, store.RunFilter{State: model.RunCompleted})
	if err != nil || len(list) != 0 {
		t.Fatalf("list by state = %v, %v", list, err)
	}

	_, err = s.GetRun(ctx, "20260101T000000Z-00000000")
	wantKind(t, err, errs.KindNotFound)

	// A bundle whose document bytes do not match the declared digest is
	// refused before anything is written.
	bad := testBundle(t, "gamma")
	bad.Scenarios[0].Bytes = append([]byte(nil), bad.Scenarios[0].Bytes...)
	bad.Scenarios[0].Bytes[0] ^= 1
	badRun := newRun(t, testBundle(t, "gamma"))
	wantKind(t, s.CreateRun(ctx, badRun, bad), errs.KindInvalidSpec)
}

func TestSetRunStateRefusesLeavingTerminal(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	b := testBundle(t, "alpha")
	run := newRun(t, b)
	if err := s.CreateRun(ctx, run, b); err != nil {
		t.Fatal(err)
	}
	if err := s.SetRunState(ctx, run.ID, model.RunCancelling, ""); err != nil {
		t.Fatal(err)
	}
	wantKind(t, s.SetRunState(ctx, run.ID, model.RunRunning, ""), errs.KindConflict)
	if err := s.SetRunState(ctx, run.ID, model.RunCancelled, "operator cancelled"); err != nil {
		t.Fatal(err)
	}
	got, _ := s.GetRun(ctx, run.ID)
	if got.State != model.RunCancelled || got.Finished == nil || got.Error != "operator cancelled" {
		t.Fatalf("run = %+v", got)
	}
	if err := s.SetRunState(ctx, run.ID, model.RunCancelled, ""); err != nil {
		t.Fatalf("re-setting the terminal state should be a no-op: %v", err)
	}
	for _, st := range []model.RunState{model.RunRunning, model.RunCompleted, model.RunFailed} {
		wantKind(t, s.SetRunState(ctx, run.ID, st, ""), errs.KindConflict)
	}
	wantKind(t, s.SetRunState(ctx, "20260101T000000Z-00000000", model.RunRunning, ""), errs.KindNotFound)
}

func result(run ids.RunID, scenario string, index, attempt int, v model.Verdict) *model.TrialResult {
	return &model.TrialResult{
		Run: run, Scenario: scenario, Index: index, Attempt: attempt, Verdict: v,
		Seed:        seed.Trial(1, scenario, index),
		JournalHead: "sha256:" + hex64('a'), JournalBlob: "sha256:" + hex64('b'),
		Sessions: []model.SessionSummary{}, Assertions: []model.AssertionResult{}, Findings: []model.Finding{},
	}
}

func hex64(c byte) string {
	b := make([]byte, 64)
	for i := range b {
		b[i] = c
	}
	return string(b)
}

func TestRecordTrialIdempotentPerAttempt(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	b := testBundle(t, "alpha", "beta")
	run := newRun(t, b)
	if err := s.CreateRun(ctx, run, b); err != nil {
		t.Fatal(err)
	}
	r := result(run.ID, "beta", 1, 2, model.VerdictPass)
	if err := s.RecordTrial(ctx, r); err != nil {
		t.Fatal(err)
	}
	// Same attempt again: no-op, even with a different body.
	again := result(run.ID, "beta", 1, 2, model.VerdictFail)
	if err := s.RecordTrial(ctx, again); err != nil {
		t.Fatalf("idempotent re-record: %v", err)
	}
	// Different attempt: conflict.
	wantKind(t, s.RecordTrial(ctx, result(run.ID, "beta", 1, 3, model.VerdictPass)), errs.KindConflict)
	wantKind(t, s.RecordTrial(ctx, result(run.ID, "nope", 0, 1, model.VerdictPass)), errs.KindNotFound)
	wantKind(t, s.RecordTrial(ctx, result(run.ID, "beta", 0, 0, model.VerdictPass)), errs.KindUsage)

	for _, k := range []struct {
		sc string
		i  int
	}{{"beta", 0}, {"alpha", 3}, {"alpha", 0}} {
		if err := s.RecordTrial(ctx, result(run.ID, k.sc, k.i, 1, model.VerdictFail)); err != nil {
			t.Fatal(err)
		}
	}
	all, err := s.ListTrials(ctx, run.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, r := range all {
		keys = append(keys, r.Key().String()[len(run.ID)+1:])
	}
	want := []string{"alpha/0", "alpha/3", "beta/0", "beta/1"}
	if sprintf("%v", keys) != sprintf("%v", want) {
		t.Fatalf("order = %v, want %v", keys, want)
	}
	if all[3].Verdict != model.VerdictPass || all[3].Attempt != 2 {
		t.Fatalf("stored result was changed by a duplicate: %+v", all[3])
	}
	beta, err := s.ListTrials(ctx, run.ID, "beta")
	if err != nil || len(beta) != 2 {
		t.Fatalf("beta = %d, %v", len(beta), err)
	}
	_, err = s.ListTrials(ctx, "20260101T000000Z-00000000", "")
	wantKind(t, err, errs.KindNotFound)
}

func TestBlobsVerifyDigests(t *testing.T) {
	s, pg := openStore(t)
	ctx := context.Background()
	bs := s.BlobStore()
	data := []byte(`{"hello":"world"}`)
	d, err := bs.Put(ctx, data)
	if err != nil || d != journal.Digest(data) {
		t.Fatalf("put = %s, %v", d, err)
	}
	if _, err := bs.Put(ctx, data); err != nil {
		t.Fatalf("idempotent put: %v", err)
	}
	got, err := bs.Get(ctx, d)
	if err != nil || string(got) != string(data) {
		t.Fatalf("get = %q, %v", got, err)
	}
	if ok, err := bs.Has(ctx, d); !ok || err != nil {
		t.Fatalf("has = %v, %v", ok, err)
	}
	other := journal.Digest([]byte("other"))
	if ok, _ := bs.Has(ctx, other); ok {
		t.Fatal("has reports a missing blob")
	}
	_, err = bs.Get(ctx, other)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing blob error = %v, want fs.ErrNotExist", err)
	}
	pb := pgstore.BlobsOn(pg.Pool)
	wantKind(t, pb.PutDigest(ctx, other, data), errs.KindUsage)
	missing, err := pb.Missing(ctx, []string{d, other, other})
	if err != nil || len(missing) != 1 || missing[0] != other {
		t.Fatalf("missing = %v, %v", missing, err)
	}
	_, err = pb.Missing(ctx, []string{"md5:abc"})
	wantKind(t, err, errs.KindUsage)

	// Corrupt the stored row: reads must refuse it.
	if _, err := pg.Pool.Exec(ctx, "UPDATE blobs SET content = $2 WHERE digest = $1", d, []byte("tampered")); err != nil {
		t.Fatal(err)
	}
	_, err = bs.Get(ctx, d)
	if !errors.Is(err, journal.ErrCorrupt) {
		t.Fatalf("corrupt blob error = %v, want journal.ErrCorrupt", err)
	}
}

func TestAuditAppendOnly(t *testing.T) {
	s, pg := openStore(t)
	ctx := context.Background()
	run := ids.RunID("20261210T161900Z-7f3a9c21")
	recs := []model.AuditRecord{
		{Run: run, Actor: "guard", Action: "interpose", Decision: model.AuditAllow, Subject: "upstream calendar", Environment: "ci", Detail: map[string]any{"designation": "test"}},
		{Run: run, Actor: "guard", Action: "interpose", Decision: model.AuditRefuse, Subject: "upstream payments", Environment: "ci", Reason: "production host"},
	}
	for _, r := range recs {
		if err := s.Audit(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	wantKind(t, s.Audit(ctx, model.AuditRecord{Actor: "x", Action: "y", Subject: "z", Decision: "maybe"}), errs.KindUsage)
	got, err := pgstore.ListAudit(ctx, pg.Pool, run)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[1].Decision != model.AuditRefuse || got[1].Reason != "production host" || got[0].At.IsZero() {
		t.Fatalf("audit = %+v", got)
	}
	if d, ok := got[0].Detail.(map[string]any); !ok || d["designation"] != "test" {
		t.Fatalf("detail = %#v", got[0].Detail)
	}
	if _, err := pg.Pool.Exec(ctx, "UPDATE audit_log SET reason = 'rewritten'"); err == nil {
		t.Fatal("audit_log accepted an UPDATE")
	}
	if _, err := pg.Pool.Exec(ctx, "DELETE FROM audit_log"); err == nil {
		t.Fatal("audit_log accepted a DELETE")
	}
}

func TestGetBundleDetectsTampering(t *testing.T) {
	s, pg := openStore(t)
	ctx := context.Background()
	b := testBundle(t, "alpha")
	run := newRun(t, b)
	if err := s.CreateRun(ctx, run, b); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, "UPDATE runs SET bundle_digest = $2 WHERE id = $1", string(run.ID), "sha256:"+hex64('0')); err != nil {
		t.Fatal(err)
	}
	_, err := s.GetBundle(ctx, run.ID)
	wantKind(t, err, errs.KindStore)
}
