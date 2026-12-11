package e2e

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/dist"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/store"
	"github.com/crucible-verify/crucible/internal/testkit"
)

// process is a long-running crucible subprocess with captured output.
type process struct {
	cmd  *exec.Cmd
	out  *lockedBuffer
	done chan struct{}
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func (w *workspace) start(env []string, args ...string) *process {
	w.t.Helper()
	cmd := exec.Command(crucible, args...)
	cmd.Dir = w.dir
	cmd.Env = append(append([]string(nil), w.env...), env...)
	p := &process{cmd: cmd, out: &lockedBuffer{}, done: make(chan struct{})}
	cmd.Stdout, cmd.Stderr = p.out, p.out
	if err := cmd.Start(); err != nil {
		w.t.Fatal(err)
	}
	go func() { _ = cmd.Wait(); close(p.done) }()
	w.t.Cleanup(func() {
		select {
		case <-p.done:
			return
		default:
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-p.done:
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			<-p.done
		}
	})
	return p
}

var listening = regexp.MustCompile(`coordinator listening on (https?://\S+)`)

// TestDistributedRunSurvivesWorkerCrash runs a suite on a coordinator with
// two worker processes, kills one worker with SIGKILL while it holds leases,
// and checks that the run still completes with exactly one result per trial
// and the same verdicts as a local run with the same seed.
func TestDistributedRunSurvivesWorkerCrash(t *testing.T) {
	pg := testkit.NewPG(t)
	w := newWorkspace(t)
	cal := testkit.NewCalendar(t, testkit.CalendarOptions{})
	env := w.writeEnv(envOptions{calendarURL: cal.URL(), command: []string{target("retrier")},
		// Slow sessions keep both workers busy, so the killed one is
		// holding leases when it dies.
		vars: map[string]string{"AGENT_MODE": "keyless", "AGENT_DELAY": "400ms"}})
	scenarios := []string{
		filepath.Join(repoRoot, "tests", "e2e", "testdata", "distributed", "dist-keyless.yaml"),
		filepath.Join(repoRoot, "tests", "e2e", "testdata", "distributed", "dist-keyed.yaml"),
	}
	const runSeed = "0x5eed"
	db := []string{"CRUCIBLE_DATABASE_URL=" + pg.DSN}

	if r := w.crucible(time.Minute, "migrate", "up"); r.code != 2 {
		t.Fatalf("migrate without CRUCIBLE_DATABASE_URL: want exit 2\n%s", r)
	}
	w.env = append(w.env, db...)
	if r := w.crucible(time.Minute, "migrate", "up"); r.code != 0 || !strings.Contains(r.stdout, "schema is at version") {
		t.Fatalf("migrate up\n%s", r)
	}
	if r := w.crucible(time.Minute, "migrate", "status"); r.code != 0 || !strings.Contains(r.stdout, "schema is current") {
		t.Fatalf("migrate status\n%s", r)
	}

	coord := w.start(nil, "coordinator", "--listen", "127.0.0.1:0", "--lease-ttl", "3s")
	var url string
	deadline := time.Now().Add(30 * time.Second)
	for url == "" {
		if m := listening.FindStringSubmatch(coord.out.String()); m != nil {
			url = m[1]
			break
		}
		select {
		case <-coord.done:
			t.Fatalf("coordinator exited\n%s", coord.out.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("coordinator did not start\n%s", coord.out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if s := status(t, url+"/readyz"); s != 200 {
		t.Fatalf("readyz %d", s)
	}
	// The workers run only the scripted agent: the policy is what bounds a
	// client token holder on a worker.
	workerArgs := []string{"worker", "--coordinator", url, "--capacity", "2", "--shutdown-grace", "2s",
		"--policy", w.writeWorkerPolicy(target("retrier"))}
	victim := w.start(nil, append(workerArgs, "--id", "victim")...)
	survivor := w.start(nil, append(workerArgs, "--id", "survivor")...)

	runner := w.start(nil, append(append([]string{"run"}, scenarios...), "--env", env, "--coordinator", url, "--seed", runSeed, "--label", "distributed")...)

	// Kill the victim once trials are completing and it holds leases.
	client := dist.NewClient(url, "")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	killed := false
	for !killed {
		select {
		case <-runner.done:
			t.Fatalf("the run finished before a worker could be killed\n%s", runner.out.String())
		case <-ctx.Done():
			t.Fatalf("timed out waiting for progress\n%s", runner.out.String())
		case <-time.After(50 * time.Millisecond):
		}
		runs, err := client.ListRuns(ctx, store.RunFilter{Label: "distributed"})
		if err != nil || len(runs) == 0 {
			continue
		}
		st, err := client.Status(ctx, runs[0].ID)
		if err != nil {
			continue
		}
		done, leased := 0, 0
		for _, sc := range st.Scenarios {
			done += sc.Done
			leased += sc.Leased
		}
		if done >= 2 && leased >= 3 {
			if err := victim.cmd.Process.Signal(syscall.SIGKILL); err != nil {
				t.Fatal(err)
			}
			<-victim.done
			killed = true
		}
	}
	select {
	case <-runner.done:
	case <-time.After(3 * time.Minute):
		t.Fatalf("distributed run did not finish after the worker crash\n%s\n--- coordinator\n%s", runner.out.String(), coord.out.String())
	}
	if code := runner.cmd.ProcessState.ExitCode(); code != 1 {
		t.Fatalf("distributed run: exit %d, want 1 (the keyless scenario fails)\n%s", code, runner.out.String())
	}

	runs, err := client.ListRuns(ctx, store.RunFilter{Label: "distributed"})
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs: %v %v", runs, err)
	}
	if runs[0].State != model.RunCompleted {
		t.Fatalf("run state %s", runs[0].State)
	}
	remote, err := client.ListTrials(ctx, runs[0].ID, "")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	reexecuted := 0
	for _, tr := range remote {
		seen[fmt.Sprintf("%s/%d", tr.Scenario, tr.Index)]++
		if tr.Attempt > 1 {
			reexecuted++
		}
	}
	for _, sc := range []string{"dist-keyless", "dist-keyed"} {
		for i := 0; i < 8; i++ {
			if n := seen[fmt.Sprintf("%s/%d", sc, i)]; n != 1 {
				t.Errorf("trial %s/%d has %d results, want exactly 1", sc, i, n)
			}
		}
	}
	if len(remote) != 16 {
		t.Errorf("%d results, want 16", len(remote))
	}
	if reexecuted == 0 {
		t.Errorf("no trial was re-executed: the killed worker held no lease, so the crash path was not exercised\n--- victim\n%s", victim.out.String())
	}

	// The same suite, the same seed, run locally. A fresh calendar: the
	// first one remembers the idempotency keys of the distributed run, and
	// the same seed gives the same calendar names and keys.
	cal2 := testkit.NewCalendar(t, testkit.CalendarOptions{})
	env = w.writeEnv(envOptions{name: "e2e-local", calendarURL: cal2.URL(), command: []string{target("retrier")},
		vars: map[string]string{"AGENT_MODE": "keyless"}})
	local := w.crucible(3*time.Minute, append(append([]string{"run"}, scenarios...), "--env", env, "--seed", runSeed)...)
	if local.code != 1 {
		t.Fatalf("local run: want exit 1\n%s", local)
	}
	localDir := w.runDirOf(local)
	var localTrials []model.TrialResult
	for _, sc := range []string{"dist-keyless", "dist-keyed"} {
		localTrials = append(localTrials, trialResults(t, localDir, sc)...)
	}
	if got, want := verdicts(remote), verdicts(localTrials); got != want {
		t.Errorf("distributed and local verdicts differ:\ndistributed %s\nlocal       %s", got, want)
	}
	// Seeds are derived from the run seed, so they agree trial by trial.
	if got, want := seeds(remote), seeds(localTrials); got != want {
		t.Errorf("trial seeds differ:\ndistributed %s\nlocal       %s", got, want)
	}
	// The report rebuilt from the coordinator states the same verdicts.
	w.env = append(w.env, "CRUCIBLE_COORDINATOR_URL="+url)
	show := w.crucible(time.Minute, "compare", string(runs[0].ID), localDir, "--format", "json")
	if show.code != 0 {
		t.Errorf("compare distributed vs local: want no regression\n%s", show)
	}

	if !strings.Contains(survivor.out.String(), "worker survivor") {
		t.Errorf("survivor worker output:\n%s", survivor.out.String())
	}
}

func verdicts(ts []model.TrialResult) string {
	var parts []string
	for _, t := range ts {
		parts = append(parts, fmt.Sprintf("%s/%d=%s[%s]", t.Scenario, t.Index, t.Verdict, signatureOf(t)))
	}
	sort.Strings(parts)
	return strings.Join(parts, " ")
}

func seeds(ts []model.TrialResult) string {
	var parts []string
	for _, t := range ts {
		parts = append(parts, fmt.Sprintf("%s/%d=%s", t.Scenario, t.Index, t.Seed))
	}
	sort.Strings(parts)
	return strings.Join(parts, " ")
}
