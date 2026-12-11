package sched

import (
	"slices"
	"sort"

	"github.com/crucible-verify/crucible/internal/model"
)

// NextSchedule computes the forced prefix of the next exhaustive exploration
// trial (core.NextSchedule).
//
// Exploration is a stateless depth-first search over the decision tree. A
// trial follows its forced prefix and then always takes the smallest enabled
// choice, so the schedule it produces is the lexicographically smallest leaf
// below the prefix. Given that schedule, the next leaf in lexicographic order
// lies below the deepest decision i whose choice is not the largest of its
// sorted enabled set: the next prefix is Choices[:i] followed by the smallest
// enabled choice greater than Choices[i]. Each trial therefore visits a new
// leaf, the leaves are visited in strictly increasing order (so none
// repeats), and the search ends after the largest leaf. The only state
// carried between trials is the previous ScheduleInfo, which is what lets a
// distributed coordinator enqueue the next prefix from a completed result.
//
// prev == nil starts the search with an empty prefix. ok is false when every
// schedule has been explored. The maxSchedules bound is applied by the
// caller, which counts trials.
//
// The search is exact when each enabled set is a function of the choices
// taken before it, which the barrier provides for deterministic agents. A
// schedule that was not reproducible (stall, prefix not followed) still
// yields a well-defined successor, but the exploration may then skip or
// revisit interleavings. The report marks such an exploration inexact
// (report.Exploration.NonReproducible), and its scenario verdict is
// inconclusive unless no outcome of the skipped interleavings could change
// it.
func NextSchedule(prev *model.ScheduleInfo) ([]string, bool) {
	if prev == nil {
		return []string{}, true
	}
	n := min(len(prev.Choices), len(prev.Enabled))
	for i := n - 1; i >= 0; i-- {
		en := slices.Clone(prev.Enabled[i])
		sort.Strings(en)
		// The first enabled choice strictly greater than the one taken.
		j := sort.Search(len(en), func(k int) bool { return en[k] > prev.Choices[i] })
		if j < len(en) {
			next := make([]string, 0, i+1)
			next = append(next, prev.Choices[:i]...)
			return append(next, en[j]), true
		}
	}
	return nil, false
}
