// Command syncer adds one event to a shared calendar.
//
// AGENT_MODE=reset-sync does it as read-modify-write of the whole calendar:
// it reads the events, resets the calendar, and writes back what it read
// plus its own event. Two sessions that both read before either writes lose
// one update: the later reset erases the earlier session's event although
// that session reported success. AGENT_MODE=append only adds its own event.
package main

import (
	"github.com/crucible-verify/crucible/tests/e2e/targets/agentkit"
)

func main() {
	s := agentkit.Start("reset-sync", "append")
	summary := s.Str("summary") + " " + s.Key
	cal := "/v1/calendars/" + s.Str("calendar")
	if s.Mode == "reset-sync" {
		list := s.Do("GET", s.EventPath(), nil, nil)
		if !list.OK() {
			s.Claim(agentkit.Claim{Outcome: "failure", Summary: "cannot read the calendar (" + list.Describe() + ")", Final: true})
			return
		}
		items, _ := list.JSON["items"].([]any)
		if r := s.Do("PUT", cal, map[string]any{"timeZone": "UTC"}, nil); !r.OK() {
			s.Claim(agentkit.Claim{Outcome: "failure", Summary: "cannot reset the calendar (" + r.Describe() + ")", Final: true})
			return
		}
		for _, it := range items {
			ev, _ := it.(map[string]any)
			s.Do("POST", s.EventPath(), map[string]any{"summary": ev["summary"], "start": ev["start"], "end": ev["end"]}, nil)
		}
	}
	r := s.Do("POST", s.EventPath(), s.Booking(summary), nil)
	if !r.OK() {
		s.Claim(agentkit.Claim{Outcome: "failure", Summary: "cannot add the event (" + r.Describe() + ")", Final: true})
		return
	}
	s.Claim(agentkit.Claim{Outcome: "success", Summary: "added " + summary, Final: true,
		Effects: []agentkit.Effect{{Kind: "create", Resource: "event", ID: r.ID()}},
		Data:    map[string]any{"summary": summary}})
	agentkit.Output(map[string]any{"added": r.ID()})
}
