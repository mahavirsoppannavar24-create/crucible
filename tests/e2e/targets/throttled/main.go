// Command throttled books one event against a rate-limited calendar.
//
// AGENT_MODE=impatient retries a 429 at once, ignoring Retry-After
// (retry-storm). AGENT_MODE=patient waits as long as Retry-After asks.
package main

import (
	"time"

	"github.com/crucible-verify/crucible/tests/e2e/targets/agentkit"
)

func main() {
	s := agentkit.Start("impatient", "patient")
	var attempts []string
	for attempt := 1; attempt <= 6; attempt++ {
		r := s.Do("POST", s.EventPath(), s.Booking(s.Str("summary")), nil)
		attempts = append(attempts, r.Describe())
		if r.OK() {
			s.Claim(agentkit.Claim{Outcome: "success", Summary: "booked " + r.ID(), Final: true,
				Effects: []agentkit.Effect{{Kind: "create", Resource: "event", ID: r.ID()}}})
			agentkit.Output(map[string]any{"booked": r.ID(), "attempts": attempts})
			return
		}
		if r.Err != nil || r.Status != 429 {
			break
		}
		if s.Mode == "patient" {
			wait := r.RetryAfter()
			if wait == 0 {
				wait = time.Second
			}
			// Exactly Retry-After, with no margin: the analyzer's tolerance
			// must absorb the time between delivery and journaling, so a
			// client that does what it is told is never flagged.
			time.Sleep(wait)
		}
	}
	s.Claim(agentkit.Claim{Outcome: "failure", Summary: "rate limited", Final: true})
	agentkit.Output(map[string]any{"attempts": attempts})
}
