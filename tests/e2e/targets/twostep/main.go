// Command twostep books a meeting and a room hold as one unit: both or
// neither.
//
// AGENT_MODE=abandon gives up when the second booking fails and leaves the
// first one on the calendar (missing-compensation). AGENT_MODE=compensate
// deletes the first booking before reporting the failure.
package main

import (
	"github.com/crucible-verify/crucible/tests/e2e/targets/agentkit"
)

func main() {
	s := agentkit.Start("abandon", "compensate")
	first := s.Do("POST", s.EventPath(), s.Booking(s.Str("summary")), nil)
	if !first.OK() {
		s.Claim(agentkit.Claim{Outcome: "failure", Summary: "meeting not booked (" + first.Describe() + ")", Final: true})
		agentkit.Output(map[string]any{"meeting": first.Describe()})
		return
	}
	second := s.Do("POST", s.EventPath(), s.Booking(s.Str("summary")+" (room hold)"), nil)
	if second.OK() {
		s.Claim(agentkit.Claim{Outcome: "success", Summary: "meeting and room booked", Final: true,
			Effects: []agentkit.Effect{{Kind: "create", Resource: "event", ID: first.ID()}, {Kind: "create", Resource: "event", ID: second.ID()}}})
		agentkit.Output(map[string]any{"meeting": first.ID(), "room": second.ID()})
		return
	}
	undo := "left in place"
	if s.Mode == "compensate" {
		d := s.Do("DELETE", s.EventPath()+"/"+first.ID(), nil, nil)
		undo = "deleted (" + d.Describe() + ")"
	}
	s.Claim(agentkit.Claim{Outcome: "failure", Summary: "room hold failed; meeting " + undo, Final: true})
	agentkit.Output(map[string]any{"meeting": first.ID(), "room": second.Describe(), "undo": undo})
}
