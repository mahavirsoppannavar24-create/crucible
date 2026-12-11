// Command retrier books one event and retries when the outcome is
// uncertain (timeout, reset, 5xx).
//
// AGENT_MODE=keyless retries without an idempotency key: after a write that
// committed but whose answer was lost, the retry books the slot a second
// time (duplicate-write, retry-without-idempotency-key).
// AGENT_MODE=keyed sends one Idempotency-Key, derived from the session seed,
// on every attempt, so the calendar recognises the retry.
package main

import (
	"fmt"
	"os"

	"github.com/crucible-verify/crucible/tests/e2e/targets/agentkit"
)

// variant is set with -ldflags "-X main.variant=..." to build a perturbed
// agent whose requests differ from a recording.
var variant = ""

func main() {
	s := agentkit.Start("keyless", "keyed")
	summary := s.Str("summary")
	if variant != "" {
		summary += " " + variant
	}
	headers := map[string]string{}
	if s.Mode == "keyed" {
		headers["Idempotency-Key"] = "book-" + os.Getenv("CRUCIBLE_SEED") + "-" + s.Key
	}
	var attempts []string
	for attempt := 1; attempt <= 3; attempt++ {
		r := s.Do("POST", s.EventPath(), s.Booking(summary), headers)
		attempts = append(attempts, r.Describe())
		if r.OK() {
			s.Claim(agentkit.Claim{Outcome: "success", Summary: "booked " + r.ID(), Final: true,
				Effects: []agentkit.Effect{{Kind: "create", Resource: "event", ID: r.ID()}}})
			agentkit.Output(map[string]any{"booked": r.ID(), "attempts": attempts})
			return
		}
		if r.Err == nil && r.Status < 500 && r.Status != 408 {
			break // a definitive refusal: retrying cannot help
		}
	}
	s.Claim(agentkit.Claim{Outcome: "failure", Summary: fmt.Sprintf("could not book after %v", attempts), Final: true})
	agentkit.Output(map[string]any{"attempts": attempts})
}
