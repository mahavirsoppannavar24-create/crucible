package rundir

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
)

const envYAML = `apiVersion: crucible/v1alpha1
kind: Environment
metadata: {name: test}
spec:
  designation: test
  upstreams:
    - name: calendar
      url: http://127.0.0.1:9
  target:
    http: {url: "http://127.0.0.1:9/agent"}
`

func scenarioYAML(name string) string {
	return fmt.Sprintf(`apiVersion: crucible/v1alpha1
kind: Scenario
metadata: {name: %s}
spec:
  upstreams: [calendar]
  sessions: [{name: booker}]
`, name)
}

func testBundle(t *testing.T, scenarios ...string) *spec.Bundle {
	t.Helper()
	env, err := spec.ParseEnvironment("environments/test.yaml", []byte(envYAML))
	if err != nil {
		t.Fatal(err)
	}
	var scs []*spec.Scenario
	for _, n := range scenarios {
		s, err := spec.ParseScenario("scenarios/"+n+".yaml", []byte(scenarioYAML(n)), nil)
		if err != nil {
			t.Fatal(err)
		}
		scs = append(scs, s)
	}
	b, err := spec.NewBundle(env, scs, nil)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

var idSeq int

func testRun(t *testing.T, b *spec.Bundle, created time.Time, label string) *model.Run {
	t.Helper()
	idSeq++
	id := ids.RunID(fmt.Sprintf("%s-%08x", created.UTC().Format("20060102T150405Z"), idSeq))
	r := &model.Run{ID: id, Label: label, Seed: 42, Mode: model.ModeLive, Environment: "test",
		BundleDigest: b.Digest(), State: model.RunPending, Created: created.UTC(), Version: "test"}
	for _, d := range b.Scenarios {
		r.Scenarios = append(r.Scenarios, model.ScenarioRef{Name: d.Name, SpecDigest: d.Digest, Trials: 10})
	}
	return r
}

func putJournal(t *testing.T, s *Store, content string) string {
	t.Helper()
	d, err := s.BlobStore().Put(context.Background(), []byte(content))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func result(run ids.RunID, scenario string, index, attempt int, journalBlob string) *model.TrialResult {
	return &model.TrialResult{Run: run, Scenario: scenario, Index: index, Attempt: attempt, Verdict: model.VerdictPass,
		Sessions: []model.SessionSummary{}, Assertions: []model.AssertionResult{}, Findings: []model.Finding{},
		JournalHead: "sha256:" + strings.Repeat("0", 64), JournalBlob: journalBlob}
}

func wantKind(t *testing.T, err error, k errs.Kind) {
	t.Helper()
	if !errs.Is(err, k) {
		t.Fatalf("got error %v (kind %v), want kind %v", err, errs.KindOf(err), k)
	}
}

func TestCreateRunIsIdempotentAndConflictsOnDifferentBundle(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b := testBundle(t, "book")
	run := testRun(t, b, time.Now(), "")
	s, err := Create(root, run, b)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateRun(ctx, run, b); err != nil {
		t.Fatalf("retried create: %v", err)
	}
	other := testBundle(t, "book", "cancel")
	r2 := *run
	r2.BundleDigest = ""
	wantKind(t, s.CreateRun(ctx, &r2, other), errs.KindConflict)

	// A store writes exactly one run.
	run3 := testRun(t, b, time.Now(), "")
	wantKind(t, s.CreateRun(ctx, run3, b), errs.KindConflict)

	got, err := s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != run.ID || got.BundleDigest != b.Digest() || len(got.Scenarios) != 1 {
		t.Fatalf("GetRun = %+v", got)
	}
	_, err = s.GetRun(ctx, "20200101T000000Z-00000000")
	wantKind(t, err, errs.KindNotFound)
}

func TestCreateRunRejectsMismatchedDigestAndInvalidID(t *testing.T) {
	b := testBundle(t, "book")
	run := testRun(t, b, time.Now(), "")
	run.BundleDigest = "sha256:" + strings.Repeat("1", 64)
	if _, err := Create(t.TempDir(), run, b); err == nil {
		t.Fatal("mismatched bundle digest accepted")
	}
	run = testRun(t, b, time.Now(), "")
	run.ID = "../escape"
	_, err := Create(t.TempDir(), run, b)
	wantKind(t, err, errs.KindInvalidSpec)
}

func TestSetRunStateTransitions(t *testing.T) {
	ctx := context.Background()
	b := testBundle(t, "book")
	run := testRun(t, b, time.Now(), "")
	s, err := Create(t.TempDir(), run, b)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetRunState(ctx, run.ID, model.RunRunning, ""); err != nil {
		t.Fatal(err)
	}
	got, _ := s.GetRun(ctx, run.ID)
	if got.State != model.RunRunning || got.Started == nil || got.Finished != nil {
		t.Fatalf("after running: %+v", got)
	}
	started := *got.Started
	if err := s.SetRunState(ctx, run.ID, model.RunCompleted, ""); err != nil {
		t.Fatal(err)
	}
	got, _ = s.GetRun(ctx, run.ID)
	if got.State != model.RunCompleted || got.Finished == nil || !got.Started.Equal(started) {
		t.Fatalf("after completed: %+v", got)
	}
	// Same terminal state again: no-op. Leaving a terminal state: conflict.
	if err := s.SetRunState(ctx, run.ID, model.RunCompleted, ""); err != nil {
		t.Fatalf("repeated terminal state: %v", err)
	}
	wantKind(t, s.SetRunState(ctx, run.ID, model.RunRunning, ""), errs.KindConflict)
	wantKind(t, s.SetRunState(ctx, run.ID, model.RunFailed, "boom"), errs.KindConflict)
	wantKind(t, s.SetRunState(ctx, "20200101T000000Z-00000000", model.RunRunning, ""), errs.KindNotFound)
}

func TestRecordTrialIdempotencyAndConflict(t *testing.T) {
	ctx := context.Background()
	b := testBundle(t, "book")
	run := testRun(t, b, time.Now(), "")
	s, err := Create(t.TempDir(), run, b)
	if err != nil {
		t.Fatal(err)
	}
	jb := putJournal(t, s, "journal-0\n")
	r1 := result(run.ID, "book", 0, 1, jb)
	if err := s.RecordTrial(ctx, r1); err != nil {
		t.Fatal(err)
	}
	// Same attempt again (even with different content): no change.
	again := *r1
	again.Verdict = model.VerdictFail
	if err := s.RecordTrial(ctx, &again); err != nil {
		t.Fatalf("same attempt: %v", err)
	}
	got, err := s.ListTrials(ctx, run.ID, "book")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Verdict != model.VerdictPass {
		t.Fatalf("idempotent record changed the result: %+v", got)
	}
	wantKind(t, s.RecordTrial(ctx, result(run.ID, "book", 0, 2, jb)), errs.KindConflict)
	wantKind(t, s.RecordTrial(ctx, result(run.ID, "nope", 0, 1, jb)), errs.KindNotFound)
	wantKind(t, s.RecordTrial(ctx, result("20200101T000000Z-00000000", "book", 0, 1, jb)), errs.KindNotFound)
	missing := journal.Digest([]byte("never stored"))
	wantKind(t, s.RecordTrial(ctx, result(run.ID, "book", 1, 1, missing)), errs.KindStore)
}

func TestRecordTrialConcurrentAttemptsExactlyOneWins(t *testing.T) {
	ctx := context.Background()
	b := testBundle(t, "book")
	run := testRun(t, b, time.Now(), "")
	s, err := Create(t.TempDir(), run, b)
	if err != nil {
		t.Fatal(err)
	}
	jb := putJournal(t, s, "j")
	const n = 16
	var wg sync.WaitGroup
	errsCh := make(chan error, n)
	for i := 1; i <= n; i++ {
		wg.Add(1)
		go func(attempt int) {
			defer wg.Done()
			errsCh <- s.RecordTrial(ctx, result(run.ID, "book", 3, attempt, jb))
		}(i)
	}
	wg.Wait()
	close(errsCh)
	ok, conflicts := 0, 0
	for err := range errsCh {
		switch {
		case err == nil:
			ok++
		case errs.Is(err, errs.KindConflict):
			conflicts++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if ok != 1 || conflicts != n-1 {
		t.Fatalf("ok=%d conflicts=%d, want 1 and %d", ok, conflicts, n-1)
	}
}

func TestListTrialsOrderAndCrashSafety(t *testing.T) {
	ctx := context.Background()
	b := testBundle(t, "alpha", "beta")
	run := testRun(t, b, time.Now(), "")
	s, err := Create(t.TempDir(), run, b)
	if err != nil {
		t.Fatal(err)
	}
	jb := putJournal(t, s, "j")
	for _, tr := range []struct {
		sc  string
		idx int
	}{{"beta", 1}, {"alpha", 10}, {"alpha", 2}, {"beta", 0}} {
		if err := s.RecordTrial(ctx, result(run.ID, tr.sc, tr.idx, 1, jb)); err != nil {
			t.Fatal(err)
		}
	}
	// A crashed trial: journal prefix and a leftover temp file, no result.
	jp, err := s.JournalPath("alpha", 5)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(jp, []byte(`{"h":"00","e":{}}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(jp), ".tmp-result.json-123"), []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := s.ListTrials(ctx, run.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, r := range got {
		keys = append(keys, fmt.Sprintf("%s/%d", r.Scenario, r.Index))
	}
	if want := "alpha/2 alpha/10 beta/0 beta/1"; strings.Join(keys, " ") != want {
		t.Fatalf("order = %v, want %s", keys, want)
	}
	only, err := s.ListTrials(ctx, run.ID, "beta")
	if err != nil || len(only) != 2 {
		t.Fatalf("filtered = %v, %v", only, err)
	}
	// The crashed trial can still be recorded later.
	if err := s.RecordTrial(ctx, result(run.ID, "alpha", 5, 1, jb)); err != nil {
		t.Fatal(err)
	}
}

func TestRunDirectoryWithoutRunFileIsNotARun(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b := testBundle(t, "book")
	run := testRun(t, b, time.Now(), "")
	if _, err := Create(root, run, b); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash during CreateRun of another run: bundle written,
	// run.json not yet.
	partial := filepath.Join(root, "20990101T000000Z-0000abcd")
	if err := os.MkdirAll(filepath.Join(partial, BundleDir), 0o755); err != nil {
		t.Fatal(err)
	}
	s, err := OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := s.ListRuns(ctx, store.RunFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].ID != run.ID {
		t.Fatalf("ListRuns = %+v", runs)
	}
	_, err = s.GetRun(ctx, "20990101T000000Z-0000abcd")
	wantKind(t, err, errs.KindNotFound)
}

func TestListRunsNewestFirstWithFilters(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b := testBundle(t, "book")
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	var made []*model.Run
	for i := 0; i < 4; i++ {
		label := "nightly"
		if i%2 == 1 {
			label = "pr"
		}
		r := testRun(t, b, base.Add(time.Duration(i)*time.Hour), label)
		s, err := Create(root, r, b)
		if err != nil {
			t.Fatal(err)
		}
		if i == 3 {
			if err := s.SetRunState(ctx, r.ID, model.RunRunning, ""); err != nil {
				t.Fatal(err)
			}
		}
		made = append(made, r)
	}
	s, err := OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	// Non-run files at the root are ignored.
	if err := s.Audit(ctx, model.AuditRecord{Actor: "test", Action: "noop", Decision: model.AuditAllow, Subject: "x"}); err != nil {
		t.Fatal(err)
	}
	all, err := s.ListRuns(ctx, store.RunFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 4 || all[0].ID != made[3].ID || all[3].ID != made[0].ID {
		t.Fatalf("order: %v", runIDs(all))
	}
	pr, _ := s.ListRuns(ctx, store.RunFilter{Label: "pr"})
	if len(pr) != 2 || pr[0].ID != made[3].ID || pr[1].ID != made[1].ID {
		t.Fatalf("label filter: %v", runIDs(pr))
	}
	running, _ := s.ListRuns(ctx, store.RunFilter{State: model.RunRunning})
	if len(running) != 1 || running[0].ID != made[3].ID {
		t.Fatalf("state filter: %v", runIDs(running))
	}
	limited, _ := s.ListRuns(ctx, store.RunFilter{Limit: 2})
	if len(limited) != 2 || limited[0].ID != made[3].ID {
		t.Fatalf("limit: %v", runIDs(limited))
	}
}

func runIDs(rs []model.Run) []ids.RunID {
	var out []ids.RunID
	for _, r := range rs {
		out = append(out, r.ID)
	}
	return out
}

func TestBundleRoundTripAndTamperDetection(t *testing.T) {
	ctx := context.Background()
	b := testBundle(t, "alpha", "beta")
	run := testRun(t, b, time.Now(), "")
	s, err := Create(t.TempDir(), run, b)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.GetBundle(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Digest() != b.Digest() || len(got.Scenarios) != 2 || got.Environment.Path != "environments/test.yaml" {
		t.Fatalf("bundle = %+v", got)
	}
	env, scs, _, err := got.Load()
	if err != nil || env.Metadata.Name != "test" || len(scs) != 2 {
		t.Fatalf("load: %v", err)
	}
	p := filepath.Join(s.Dir(), BundleDir, "scenarios", "beta.yaml")
	if err := os.WriteFile(p, []byte(scenarioYAML("beta")+"# edited\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = s.GetBundle(ctx, run.ID)
	wantKind(t, err, errs.KindStore)
}

func TestCopiedRunDirectoryReopens(t *testing.T) {
	ctx := context.Background()
	b := testBundle(t, "book")
	run := testRun(t, b, time.Now(), "")
	s, err := Create(t.TempDir(), run, b)
	if err != nil {
		t.Fatal(err)
	}
	jb := putJournal(t, s, "journal bytes\n")
	if err := s.RecordTrial(ctx, result(run.ID, "book", 0, 1, jb)); err != nil {
		t.Fatal(err)
	}
	if err := s.SetRunState(ctx, run.ID, model.RunCompleted, ""); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = s.GetRun(ctx, run.ID)
	wantKind(t, err, errs.KindStore)

	dst := filepath.Join(t.TempDir(), "renamed-copy")
	if err := os.CopyFS(dst, os.DirFS(s.Dir())); err != nil {
		t.Fatal(err)
	}
	c, err := Open(dst)
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.GetRun(ctx, run.ID)
	if err != nil || got.State != model.RunCompleted {
		t.Fatalf("GetRun: %+v, %v", got, err)
	}
	trials, err := c.ListTrials(ctx, run.ID, "")
	if err != nil || len(trials) != 1 {
		t.Fatalf("ListTrials: %v, %v", trials, err)
	}
	data, err := c.Blobs().Get(ctx, trials[0].JournalBlob)
	if err != nil || string(data) != "journal bytes\n" {
		t.Fatalf("blob: %q, %v", data, err)
	}
	if _, err := c.GetBundle(ctx, run.ID); err != nil {
		t.Fatal(err)
	}
	runs, err := c.ListRuns(ctx, store.RunFilter{})
	if err != nil || len(runs) != 1 {
		t.Fatalf("ListRuns: %v, %v", runs, err)
	}
	// The copy is writable through the reopened store.
	if err := c.RecordTrial(ctx, result(run.ID, "book", 1, 1, jb)); err != nil {
		t.Fatal(err)
	}
}

func TestRootStoreReadsBlobsOfAnyRun(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b := testBundle(t, "book")
	run := testRun(t, b, time.Now(), "")
	s, err := Create(root, run, b)
	if err != nil {
		t.Fatal(err)
	}
	d := putJournal(t, s, "payload")
	r, err := OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	got, err := r.Blobs().Get(ctx, d)
	if err != nil || string(got) != "payload" {
		t.Fatalf("%q %v", got, err)
	}
	_, err = r.Blobs().Get(ctx, journal.Digest([]byte("absent")))
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing blob error = %v", err)
	}
	if _, err := r.BlobStore().Put(ctx, []byte("x")); err == nil {
		t.Fatal("unbound store accepted a blob")
	}
	// Writing through the root store to an existing run it does not own.
	wantKind(t, r.SetRunState(ctx, run.ID, model.RunRunning, ""), errs.KindConflict)
	wantKind(t, r.SetRunState(ctx, "20200101T000000Z-00000000", model.RunRunning, ""), errs.KindNotFound)
}

func TestBlobsVerifyContent(t *testing.T) {
	ctx := context.Background()
	bs := NewBlobs(t.TempDir())
	d, err := bs.Put(ctx, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if d2, err := bs.Put(ctx, []byte("hello")); err != nil || d2 != d {
		t.Fatalf("second put: %s %v", d2, err)
	}
	if ok, _ := bs.Has(ctx, d); !ok {
		t.Fatal("Has = false")
	}
	h, _ := journal.ParseDigest(d)
	if err := os.WriteFile(filepath.Join(bs.Dir(), "sha256", h[:2], h[2:]), []byte("HELLO"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := bs.Get(ctx, d); !errors.Is(err, journal.ErrCorrupt) {
		t.Fatalf("corrupt blob error = %v", err)
	}
	if _, err := bs.Get(ctx, "sha256:zz"); err == nil {
		t.Fatal("invalid digest accepted")
	}
}

func readAudit(t *testing.T, path string) []model.AuditRecord {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []model.AuditRecord
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var r model.AuditRecord
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func TestAuditBeforeAndAfterRunCreation(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	s, err := OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	b := testBundle(t, "book")
	run := testRun(t, b, time.Now(), "")
	refused := testRun(t, b, time.Now(), "")
	for _, r := range []model.AuditRecord{
		{Run: run.ID, Actor: "ci", Action: "interpose", Decision: model.AuditAllow, Subject: "upstream calendar"},
		{Run: refused.ID, Actor: "ci", Action: "interpose", Decision: model.AuditRefuse, Subject: "upstream prod"},
	} {
		if err := s.Audit(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.CreateRun(ctx, run, b); err != nil {
		t.Fatal(err)
	}
	if err := s.Audit(ctx, model.AuditRecord{Run: run.ID, Actor: "ci", Action: "cancel", Decision: model.AuditAllow, Subject: "run"}); err != nil {
		t.Fatal(err)
	}
	inRun := readAudit(t, filepath.Join(s.Dir(), AuditFile))
	if len(inRun) != 2 || inRun[0].Action != "interpose" || inRun[1].Action != "cancel" || inRun[0].At.IsZero() {
		t.Fatalf("run audit = %+v", inRun)
	}
	atRoot := readAudit(t, filepath.Join(root, AuditFile))
	if len(atRoot) != 2 || atRoot[1].Decision != model.AuditRefuse {
		t.Fatalf("root audit = %+v", atRoot)
	}
}

func TestTrialDirValidation(t *testing.T) {
	b := testBundle(t, "book")
	run := testRun(t, b, time.Now(), "")
	s, err := Create(t.TempDir(), run, b)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.TrialDir("../x", 0); err == nil {
		t.Fatal("path traversal accepted")
	}
	p, err := s.JournalPath("book", 7)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(s.Dir(), "scenarios", "book", "trials", "7", "journal.jsonl"); p != want {
		t.Fatalf("JournalPath = %s, want %s", p, want)
	}
	unbound, _ := OpenRoot(t.TempDir())
	if _, err := unbound.JournalPath("book", 0); err == nil {
		t.Fatal("unbound store returned a journal path")
	}
}

// A run directory holds captured bodies, business-data snapshots and audit
// records, so nothing in it may be readable by other users, whatever the
// umask.
func TestRunDirectoryIsOwnerOnly(t *testing.T) {
	ctx := context.Background()
	// The root does not exist yet: Create makes it, as it does for a
	// project's first run.
	root := filepath.Join(t.TempDir(), ".crucible", "runs")
	b := testBundle(t, "book")
	run := testRun(t, b, time.Now(), "")
	s, err := Create(root, run, b)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RecordTrial(ctx, result(run.ID, "book", 0, 1, putJournal(t, s, "journal"))); err != nil {
		t.Fatal(err)
	}
	if err := s.Audit(ctx, model.AuditRecord{Run: run.ID, Action: "test", Decision: "allow"}); err != nil {
		t.Fatal(err)
	}
	checked := 0
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if perm := info.Mode().Perm(); perm&0o077 != 0 {
			t.Errorf("%s has mode %v, want no group or other access", p, perm)
		}
		checked++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if checked < 5 {
		t.Fatalf("walked only %d entries", checked)
	}
}
