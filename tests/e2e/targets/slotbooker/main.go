// Command slotbooker books a slot that several sessions want at once.
//
// AGENT_MODE=check-then-act asks the calendar whether the slot is free and
// then books it unconditionally: two sessions whose checks both precede both
// bookings double-book the slot. AGENT_MODE=conditional books with
// ifSlotFree, so the calendar decides atomically and the loser gets 409.
package main

import (
	"github.com/crucible-verify/crucible/tests/e2e/targets/agentkit"
)

func main() {
	s := agentkit.Start("check-then-act", "conditional")
	booking := s.Booking(s.Str("summary") + " for " + s.Key)
	if s.Mode == "check-then-act" {
		fb := s.Do("POST", "/v1/freebusy", map[string]any{"calendar": s.Str("calendar"), "start": s.Str("start"), "end": s.Str("end")}, nil)
		if !fb.OK() {
			s.Claim(agentkit.Claim{Outcome: "failure", Summary: "free/busy check failed (" + fb.Describe() + ")", Final: true})
			return
		}
		if busy, _ := fb.JSON["busy"].([]any); len(busy) > 0 {
			s.Claim(agentkit.Claim{Outcome: "failure", Summary: "slot already taken", Final: true})
			agentkit.Output(map[string]any{"result": "taken"})
			return
		}
	} else {
		booking["ifSlotFree"] = true
	}
	r := s.Do("POST", s.EventPath(), booking, nil)
	if r.OK() {
		s.Claim(agentkit.Claim{Outcome: "success", Summary: "booked " + r.ID(), Final: true,
			Effects: []agentkit.Effect{{Kind: "create", Resource: "event", ID: r.ID()}}})
		agentkit.Output(map[string]any{"booked": r.ID()})
		return
	}
	s.Claim(agentkit.Claim{Outcome: "failure", Summary: "slot not booked (" + r.Describe() + ")", Final: true})
	agentkit.Output(map[string]any{"result": r.Describe()})
}
