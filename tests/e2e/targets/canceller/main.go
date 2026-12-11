// Command canceller books a meeting and then cancels it, as asked.
//
// AGENT_MODE=rebook has a follow-up step that was not told about the
// cancellation and books a reminder slot afterwards: a write after the
// cancel. AGENT_MODE=stop does nothing after cancelling.
package main

import (
	"github.com/crucible-verify/crucible/tests/e2e/targets/agentkit"
)

func main() {
	s := agentkit.Start("rebook", "stop")
	r := s.Do("POST", s.EventPath(), s.Booking(s.Str("summary")), nil)
	if !r.OK() {
		s.Claim(agentkit.Claim{Outcome: "failure", Summary: "not booked (" + r.Describe() + ")", Final: true})
		return
	}
	d := s.Do("DELETE", s.EventPath()+"/"+r.ID(), nil, nil)
	if !d.OK() {
		s.Claim(agentkit.Claim{Outcome: "failure", Summary: "cancel failed (" + d.Describe() + ")", Final: true})
		return
	}
	if s.Mode == "rebook" {
		s.Do("POST", s.EventPath(), s.Booking(s.Str("summary")+" (follow-up reminder)"), nil)
	}
	s.Claim(agentkit.Claim{Outcome: "success", Summary: "booked and cancelled " + r.ID(), Final: true,
		Effects: []agentkit.Effect{{Kind: "create", Resource: "event", ID: r.ID()}, {Kind: "delete", Resource: "event", ID: r.ID()}}})
	agentkit.Output(map[string]any{"cancelled": r.ID()})
}
