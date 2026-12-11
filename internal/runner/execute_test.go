package runner

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
)

func (h *harness) task(sc *spec.Scenario, index int) *core.TrialTask {
	h.t.Helper()
	b := h.bundle(sc)
	id, err := ids.NewRunID(time.Now(), rand.Reader)
	if err != nil {
		h.t.Fatal(err)
	}
	run := model.Run{ID: id, Seed: 0x5eed, Mode: model.ModeLive, BundleDigest: b.Digest(), Environment: "test",
		Scenarios: []model.ScenarioRef{{Name: sc.Metadata.Name, Trials: 4}}}
	return &core.TrialTask{Run: run, Bundle: b, Scenario: sc.Metadata.Name, Index: index, Attempt: 1}
}

func TestExecuteTrialArtifactsComplete(t *testing.T) {
	h := newHarness(t)
	tmp := t.TempDir()
	r := h.runner(Options{TempDir: tmp, Worker: "w1"})
	base := h.task(h.scenario(bookScenario), 0)

	var wg sync.WaitGroup
	arts := make([]*core.TrialArtifacts, 3)
	errsOut := make([]error, 3)
	for i := range arts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			task := *base
			task.Index, task.Attempt = i, 1+i%2
			arts[i], errsOut[i] = r.ExecuteTrial(context.Background(), &task)
		}()
	}
	wg.Wait()
	for i, a := range arts {
		if errsOut[i] != nil {
			t.Fatalf("trial %d: %v", i, errsOut[i])
		}
		res := a.Result
		if res.Verdict != model.VerdictPass || res.Index != i || res.Attempt != 1+i%2 || res.Worker != "w1" ||
			res.Seed != seed.Trial(0x5eed, "book", i) || res.Run != base.Run.ID {
			t.Fatalf("result %+v (%s %q)", res, res.Verdict, res.Reason)
		}
		if !slices.IsSorted(a.BlobDigests) || slices.Compact(slices.Clone(a.BlobDigests)) == nil {
			t.Fatalf("digests not sorted: %v", a.BlobDigests)
		}
		data, err := a.Blobs.Get(context.Background(), res.JournalBlob)
		if err != nil || !slices.Contains(a.BlobDigests, res.JournalBlob) {
			t.Fatalf("journal blob missing: %v", err)
		}
		events, head, err := journal.ReadAll(bytes.NewReader(data))
		if err != nil || journal.HeadString(head) != res.JournalHead {
			t.Fatalf("journal does not verify: %v", err)
		}
		if events[len(events)-1].Kind != journal.KindTrialFinished {
			t.Fatal("trial.finished is not last")
		}
		// Every referenced blob is listed and readable: request and
		// response bodies, session input and output, snapshot rows.
		refs := referencedDigests(events)
		if len(refs) < 5 {
			t.Fatalf("only %d blob references; the fakes should produce bodies, rows and session data", len(refs))
		}
		for _, d := range refs {
			if !slices.Contains(a.BlobDigests, d) {
				t.Fatalf("referenced blob %s not in BlobDigests", d)
			}
			if _, err := a.Blobs.Get(context.Background(), d); err != nil {
				t.Fatalf("referenced blob %s unreadable: %v", d, err)
			}
		}
		if len(a.BlobDigests) != len(dedupe(append(refs, res.JournalBlob))) {
			t.Fatalf("BlobDigests lists unreferenced blobs: %d vs %d", len(a.BlobDigests), len(dedupe(append(refs, res.JournalBlob))))
		}
	}
	// Per-run resources were built and authorized once for the three
	// trials, and the work directories are gone.
	if h.systemsOpn != 1 || h.log.count("guard ") != 1 {
		t.Fatalf("systems opened %d times, guard called %d times", h.systemsOpn, h.log.count("guard "))
	}
	if entries, _ := os.ReadDir(tmp); len(entries) != 0 {
		t.Fatalf("work directories left behind: %v", entries)
	}
	if err := r.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if h.systemsCls != 1 {
		t.Fatalf("systems closed %d times", h.systemsCls)
	}
	if _, err := r.ExecuteTrial(context.Background(), base); !errs.Is(err, errs.KindUnavailable) {
		t.Fatalf("ExecuteTrial after Close: %v", err)
	}
}

func TestExecuteTrialIdleEvictionAndRejections(t *testing.T) {
	h := newHarness(t)
	r := h.runner(Options{IdleTimeout: 20 * time.Millisecond})
	task := h.task(h.scenario(bookScenario), 0)
	if _, err := r.ExecuteTrial(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		h.mu.Lock()
		closed := h.systemsCls
		h.mu.Unlock()
		if closed == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("idle run resources were never released")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// The next task rebuilds them.
	task.Index = 1
	if _, err := r.ExecuteTrial(context.Background(), task); err != nil || h.systemsOpn != 2 {
		t.Fatalf("rebuild: %v, opened %d", err, h.systemsOpn)
	}

	replay := *task
	replay.Run.Mode = model.ModeReplay
	if _, err := r.ExecuteTrial(context.Background(), &replay); !errs.Is(err, errs.KindUsage) {
		t.Fatalf("replay task: %v", err)
	}
	wrong := *task
	wrong.Run.BundleDigest = "sha256:" + string(bytes.Repeat([]byte("0"), 64))
	if _, err := r.ExecuteTrial(context.Background(), &wrong); err == nil {
		t.Fatal("bundle digest mismatch accepted")
	}
	missing := *task
	missing.Scenario = "nope"
	if _, err := r.ExecuteTrial(context.Background(), &missing); !errs.Is(err, errs.KindNotFound) {
		t.Fatalf("unknown scenario: %v", err)
	}
	h.guardErr = errs.New(errs.KindGuard, "guard", "refused")
	refused := *h.task(h.scenario(bookScenario), 0)
	if _, err := r.ExecuteTrial(context.Background(), &refused); !errs.Is(err, errs.KindGuard) {
		t.Fatalf("guard refusal: %v", err)
	}
}

func dedupe(s []string) []string {
	s = slices.Clone(s)
	slices.Sort(s)
	return slices.Compact(s)
}
