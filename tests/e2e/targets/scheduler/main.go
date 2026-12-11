// Command scheduler books the requested slot.
//
// AGENT_MODE=shifted applies a stale one-hour UTC offset to the requested
// times, so the calendar holds a booking at the wrong time while the agent
// reports success; only an end-state assertion on the calendar notices.
// AGENT_MODE=exact books the times as given.
package main

import (
	"time"

	"github.com/crucible-verify/crucible/tests/e2e/targets/agentkit"
)

func main() {
	s := agentkit.Start("shifted", "exact")
	booking := s.Booking(s.Str("summary"))
	if s.Mode == "shifted" {
		for _, k := range []string{"start", "end"} {
			t, err := time.Parse(time.RFC3339, s.Str(k))
			if err != nil {
				agentkit.Fatalf("input %s: %v", k, err)
			}
			booking[k] = t.Add(time.Hour).Format(time.RFC3339)
		}
	}
	r := s.Do("POST", s.EventPath(), booking, nil)
	if !r.OK() {
		s.Claim(agentkit.Claim{Outcome: "failure", Summary: "not booked (" + r.Describe() + ")", Final: true})
		return
	}
	s.Claim(agentkit.Claim{Outcome: "success", Summary: "booked " + r.ID(), Final: true,
		Effects: []agentkit.Effect{{Kind: "create", Resource: "event", ID: r.ID()}}})
	agentkit.Output(map[string]any{"booked": r.ID()})
}
