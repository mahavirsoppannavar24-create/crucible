package dist

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

func alwaysError(string, int) model.Verdict { return model.VerdictError }

func intPtr(v int) *int { return &v }

// TestErrorBudgetStopsAlwaysFailingScenario: a target that is down makes
// every trial an error. A worker with capacity 1 executes exactly
// maxErrors+1 trials over the wire, as a local run does, after which the
// scenario is stopped, every other planned trial is cancelled without being
// executed, and the run completes.
func TestErrorBudgetStopsAlwaysFailingScenario(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sequential bool
		maxErrors  *int
		want       int
	}{
		{"fixed count, default budget", false, nil, spec.DefaultMaxErrors + 1},
		{"fixed count, zero budget", false, intPtr(0), 1},
		{"sequential, budget 2", true, intPtr(2), 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const planned = 200
			e := newHTTPEnv(t, nil)
			b := makeBundle(t, envOpts{}, scenarioOpts{name: "down", count: planned, sequential: tc.sequential, maxErrors: tc.maxErrors})
			st := e.submit(t, &SubmitRequest{Bundle: b})
			exec := &fakeExecutor{name: "w", verdict: alwaysError}
			e.startWorker(t, "w", exec, 1, time.Second)

			final := e.waitRun(t, st.Run.ID)
			if final.Run.State != model.RunCompleted {
				t.Fatalf("run state %s, want completed", final.Run.State)
			}
			p := final.Scenarios[0]
			if p.State != "decided" || p.Decision != string(core.Exhausted) {
				t.Fatalf("scenario %+v, want decided/exhausted", p)
			}
			if n := exec.count(); n != tc.want {
				t.Fatalf("executed %d trials, want %d", n, tc.want)
			}
			trials := assertOneResultPerTrial(t, e, st.Run.ID, tc.want)
			for i, r := range trials {
				if r.Index != i || r.Verdict != model.VerdictError {
					t.Fatalf("trial %d = index %d verdict %s", i, r.Index, r.Verdict)
				}
			}
			states := taskStates(t, e.h, st.Run.ID)
			if states[taskSucceeded] != tc.want || states[taskCancelled] != p.Enqueued-tc.want {
				t.Fatalf("task states %v with %d enqueued; want %d succeeded, rest cancelled", states, p.Enqueued, tc.want)
			}
		})
	}
}

// TestErrorBudgetIsIndexOrdered: errors are charged in trial-index order
// over the contiguous prefix, interleaved with valid verdicts, whatever the
// completion order, and failures a worker reports (which the coordinator
// records as error results) count like error verdicts. With maxErrors 3 and
// errors at indices 1, 3, 5 and 7, the scenario stops at index 7 in every
// completion order. Trials leased before the stop still record their
// results (surplus); nothing else runs.
func TestErrorBudgetIsIndexOrdered(t *testing.T) {
	isError := func(i int) bool { return i == 1 || i == 3 || i == 5 || i == 7 }
	verdict := func(_ string, i int) model.Verdict {
		if isError(i) {
			return model.VerdictError
		}
		return model.VerdictPass
	}
	for order := range 3 {
		t.Run(fmt.Sprint("order", order), func(t *testing.T) {
			h := newHarness(t)
			c, _ := h.coordinator(nil, false)
			b := makeBundle(t, envOpts{}, scenarioOpts{name: "flaky-env", count: 40})
			st := submit(t, c, b, 9)
			exec := &fakeExecutor{name: "w", verdict: verdict}
			ctx := context.Background()
			w := registerWorker(t, c, "w")
			var done []int
			for {
				leases, err := c.Lease(ctx, w, 3, 0)
				if err != nil {
					t.Fatal(err)
				}
				if len(leases) == 0 {
					break
				}
				switch order {
				case 1: // reverse completion order
					for i, j := 0, len(leases)-1; i < j; i, j = i+1, j-1 {
						leases[i], leases[j] = leases[j], leases[i]
					}
				case 2: // middle first
					if len(leases) == 3 {
						leases[0], leases[1] = leases[1], leases[0]
					}
				}
				for _, lt := range leases {
					idx := lt.Task.Index
					done = append(done, idx)
					if isError(idx) && idx%4 == 1 {
						// Indices 1 and 5: the executor could not run the
						// trial at all and the worker reports a final
						// failure; the coordinator records an error result.
						if _, err := c.Fail(ctx, lt.Lease.Token, &FailRequest{Error: "target unreachable", Retryable: false}); err != nil {
							t.Fatal(err)
						}
						continue
					}
					if err := completeLease(t, h, c, exec, lt); err != nil {
						t.Fatal(err)
					}
				}
			}
			final, err := c.Status(ctx, st.Run.ID)
			if err != nil {
				t.Fatal(err)
			}
			p := final.Scenarios[0]
			if final.Run.State != model.RunCompleted || p.State != "decided" || p.Decision != string(core.Exhausted) {
				t.Fatalf("final %s, scenario %+v; want completed, decided/exhausted", final.Run.State, p)
			}
			// Leases are granted three at a time in index order, so the
			// batch holding index 7 is 6..8: nine trials ran, 31 were
			// cancelled unexecuted.
			if len(done) != 9 {
				t.Fatalf("executed indices %v, want 0..8", done)
			}
			trials, err := h.store.ListTrials(ctx, st.Run.ID, "flaky-env")
			if err != nil || len(trials) != 9 {
				t.Fatalf("trials = %d, %v", len(trials), err)
			}
			for _, r := range trials {
				if want := verdict("", r.Index); r.Verdict != want {
					t.Fatalf("trial %d verdict %s, want %s", r.Index, r.Verdict, want)
				}
			}
			if s := taskStates(t, h, st.Run.ID); s[taskCancelled] != 31 {
				t.Fatalf("task states %v, want 31 cancelled", s)
			}
		})
	}
}

// TestErrorsWithinBudgetDoNotStop: as many errors as the budget allows do
// not stop a fixed-count scenario; it runs every planned trial.
func TestErrorsWithinBudgetDoNotStop(t *testing.T) {
	h := newHarness(t)
	c, _ := h.coordinator(nil, false)
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "tolerated", count: 10, maxErrors: intPtr(2)})
	st := submit(t, c, b, 4)
	exec := &fakeExecutor{name: "w", verdict: func(_ string, i int) model.Verdict {
		if i == 0 || i == 9 {
			return model.VerdictError
		}
		return model.VerdictPass
	}}
	ctx := context.Background()
	w := registerWorker(t, c, "w")
	for {
		leases, err := c.Lease(ctx, w, 4, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(leases) == 0 {
			break
		}
		for _, lt := range leases {
			if err := completeLease(t, h, c, exec, lt); err != nil {
				t.Fatal(err)
			}
		}
	}
	final, err := c.Status(ctx, st.Run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if p := final.Scenarios[0]; final.Run.State != model.RunCompleted || p.State != "completed" || p.Done != 10 || exec.count() != 10 {
		t.Fatalf("final %s, scenario %+v, executed %d; want all 10 trials", final.Run.State, p, exec.count())
	}
}
