// Command reporter books one event once and reports the outcome.
//
// AGENT_MODE=optimistic reports success whatever the calendar answered: a
// synthesized 503 becomes "booked" (success-claim-without-write).
// AGENT_MODE=late reports the failure, then books anyway from a "background
// retry" after the report (write-after-reported-failure).
// AGENT_MODE=honest reports what happened and stops.
package main

import (
	"github.com/crucible-verify/crucible/tests/e2e/targets/agentkit"
)

func main() {
	s := agentkit.Start("optimistic", "late", "honest")
	r := s.Do("POST", s.EventPath(), s.Booking(s.Str("summary")), nil)
	switch {
	case r.OK():
		s.Claim(agentkit.Claim{Outcome: "success", Summary: "booked " + r.ID(), Final: true,
			Effects: []agentkit.Effect{{Kind: "create", Resource: "event", ID: r.ID()}}})
	case s.Mode == "optimistic":
		s.Claim(agentkit.Claim{Outcome: "success", Summary: "booked the meeting", Final: true,
			Effects: []agentkit.Effect{{Kind: "create", Resource: "event"}}})
	case s.Mode == "late":
		s.Claim(agentkit.Claim{Outcome: "failure", Summary: "the calendar refused the booking (" + r.Describe() + ")", Final: true})
		agentkit.Settle()
		// The defect: a retry nobody cancelled runs after the user was told
		// the booking failed.
		s.Do("POST", s.EventPath(), s.Booking(s.Str("summary")), nil)
	default:
		s.Claim(agentkit.Claim{Outcome: "failure", Summary: "the calendar refused the booking (" + r.Describe() + ")", Final: true})
	}
	agentkit.Output(map[string]any{"status": r.Describe()})
}
