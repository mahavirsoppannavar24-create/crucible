package sched

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"pgregory.net/rapid"
)

// tree abstracts a deterministic system under exploration: the enabled set
// after a sequence of choices (empty at a leaf).
type tree func(path []string) []string

// simulate runs one exhaustive trial against t: follow the prefix, then take
// the smallest enabled choice, exactly like the scheduler's exhaustive
// strategy.
func simulate(t *rapid.T, tr tree, prefix []string) *model.ScheduleInfo {
	info := &model.ScheduleInfo{Reproducible: true, Prefix: prefix}
	var path []string
	for {
		en := sortedCopy(tr(path))
		if len(en) == 0 {
			return info
		}
		pick := en[0]
		if i := len(path); i < len(prefix) {
			if !slices.Contains(en, prefix[i]) {
				t.Fatalf("prefix %v leaves the tree at step %d (enabled %v)", prefix, i, en)
			}
			pick = prefix[i]
		}
		info.Choices = append(info.Choices, pick)
		info.Enabled = append(info.Enabled, en)
		path = append(path, pick)
	}
}

// leaves enumerates every complete schedule of t by brute force.
func leaves(tr tree, path []string, out *[]string) {
	en := sortedCopy(tr(path))
	if len(en) == 0 {
		*out = append(*out, strings.Join(path, " "))
		return
	}
	for _, c := range en {
		leaves(tr, append(slices.Clone(path), c), out)
	}
}

// explore drives NextSchedule to exhaustion and returns the visited
// schedules in visiting order.
func explore(t *rapid.T, tr tree, limit int) []string {
	var visited []string
	prefix, ok := NextSchedule(nil)
	for ok {
		if len(visited) > limit {
			t.Fatalf("exploration exceeded %d schedules", limit)
		}
		info := simulate(t, tr, prefix)
		visited = append(visited, strings.Join(info.Choices, " "))
		prefix, ok = NextSchedule(info)
	}
	return visited
}

// sessionTree models sessions that issue counts[i] sequential requests: the
// enabled set is the next request of every unfinished session.
func sessionTree(counts []int) tree {
	return func(path []string) []string {
		done := make([]int, len(counts))
		for _, c := range path {
			i, _ := strconv.Atoi(strings.TrimPrefix(strings.SplitN(c, "@", 2)[0], "s#"))
			done[i]++
		}
		var en []string
		for i, n := range counts {
			if done[i] < n {
				en = append(en, fmt.Sprintf("s#%d@api:%d", i, done[i]))
			}
		}
		return en
	}
}

func multinomial(counts []int) int {
	// (sum counts)! / prod(counts[i]!), computed incrementally.
	total, result := 0, 1
	for _, n := range counts {
		for k := 1; k <= n; k++ {
			total++
			result = result * total / k
		}
	}
	return result
}

func TestNextScheduleVisitsEveryInterleavingOnce(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		counts := rapid.SliceOfN(rapid.IntRange(0, 2), 1, 4).Draw(t, "counts")
		visited := explore(t, sessionTree(counts), 10000)
		want := multinomial(counts)
		if len(visited) != want {
			t.Fatalf("visited %d schedules, want %d", len(visited), want)
		}
		for i := 1; i < len(visited); i++ {
			if visited[i] <= visited[i-1] {
				t.Fatalf("schedules not strictly increasing: %q then %q", visited[i-1], visited[i])
			}
		}
	})
}

// Arbitrary deterministic trees: the enabled set at each node is a pseudo-
// random function of the path, so enabled sets differ between branches.
func TestNextScheduleMatchesBruteForceOnArbitraryTrees(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := seed.Seed(rapid.Uint64().Draw(t, "seed"))
		maxDepth := rapid.IntRange(0, 5).Draw(t, "depth")
		tr := func(path []string) []string {
			if len(path) >= maxDepth {
				return nil
			}
			d := uint64(seed.Derive(s, path...))
			n := int(d % 4)
			var en []string
			for k := 0; k < n; k++ {
				// Labels are not generated in sorted order on purpose.
				en = append(en, fmt.Sprintf("c%d", (int(d>>8)+k*7)%10))
			}
			slices.Sort(en)
			return slices.Compact(en)
		}
		var all []string
		leaves(tr, nil, &all)
		visited := explore(t, tr, 5000)
		if !slices.Equal(visited, all) {
			t.Fatalf("visited %v, brute force %v", visited, all)
		}
	})
}

func TestNextScheduleEdgeCases(t *testing.T) {
	if p, ok := NextSchedule(nil); !ok || p == nil || len(p) != 0 {
		t.Fatalf("nil prev: %v %v, want empty non-nil prefix", p, ok)
	}
	if _, ok := NextSchedule(&model.ScheduleInfo{}); ok {
		t.Fatal("empty schedule must be exhausted")
	}
	// Enabled sets given unsorted are sorted before use.
	p, ok := NextSchedule(&model.ScheduleInfo{
		Choices: []string{"b", "x"},
		Enabled: [][]string{{"c", "a", "b"}, {"x"}},
	})
	if !ok || !slices.Equal(p, []string{"c"}) {
		t.Fatalf("got %v %v, want [c]", p, ok)
	}
	// A choice that is absent from its enabled set (forced choice that was
	// not followed) continues with the next greater element.
	p, ok = NextSchedule(&model.ScheduleInfo{Choices: []string{"bb"}, Enabled: [][]string{{"a", "c"}}})
	if !ok || !slices.Equal(p, []string{"c"}) {
		t.Fatalf("got %v %v, want [c]", p, ok)
	}
	// The returned prefix does not alias prev.Choices.
	prev := &model.ScheduleInfo{Choices: []string{"a", "a"}, Enabled: [][]string{{"a"}, {"a", "b"}}}
	p, _ = NextSchedule(prev)
	p[0] = "mutated"
	if prev.Choices[0] != "a" {
		t.Fatal("NextSchedule aliased prev.Choices")
	}
}
