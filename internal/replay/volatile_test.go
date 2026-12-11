package replay

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

func TestTokenizeClasses(t *testing.T) {
	s := `{"id":"` + uuidA + `","at":"2026-12-10T16:19:00.5+01:00","auth":"[REDACTED:authorization:0123abcd]","hex":"x` + uuidA + `"}`
	var classes []tokenClass
	for _, seg := range tokenize(volatileRE, s) {
		if seg.class != 0 {
			classes = append(classes, seg.class)
		}
	}
	// The UUID glued to "x" is not a token (no word boundary).
	if want := []tokenClass{classUUID, classTimestamp, classRedaction}; !slices.Equal(classes, want) {
		t.Fatalf("classes = %v, want %v", classes, want)
	}
}

func TestMatchStringStructure(t *testing.T) {
	a := newAliasTable()
	cases := []struct {
		rec, live string
		want      strResult
	}{
		{"/v1/events/" + uuidA, "/v1/events/" + uuidB, strEqual},
		{"/v1/events/" + uuidA, "/v1/event/" + uuidB, strMismatch},
		{"/v1/events/" + uuidA, "/v1/events/2026-12-10T16:19:00Z", strMismatch}, // class differs
		{"/v1/events/" + uuidA, "/v1/events/" + uuidC, strConflict},             // uuidA already bound to uuidB
		{"plain", "plain", strEqual},
		{"plain", "other", strMismatch},
	}
	for _, tc := range cases {
		if got := matchString(tc.rec, tc.live, a); got != tc.want {
			t.Errorf("matchString(%q, %q) = %v, want %v", tc.rec, tc.live, got, tc.want)
		}
	}
	if got := matchString(uuidA, uuidB, nil); got != strMismatch {
		t.Error("without aliasing different UUIDs must mismatch")
	}
}

// Under volatile off only redaction tags are volatile: UUIDs and timestamps
// must be byte-equal, while tags (per-run HMACs) still alias, rule by rule.
func TestRedactionOnlyTable(t *testing.T) {
	a := newAliasTableFor(redactionRE)
	cases := []struct {
		rec, live string
		want      strResult
	}{
		{"/v1/events/" + uuidA, "/v1/events/" + uuidB, strMismatch},
		{"/v1/events/" + uuidA, "/v1/events/" + uuidA, strEqual},
		{"2026-12-01T09:00:00Z", "2026-12-10T16:19:00Z", strMismatch},
		{"Bearer [REDACTED:authorization:aaaaaaaa]", "Bearer [REDACTED:authorization:0123abcd]", strEqual},
		// Same secret, same tag later on: consistent with the binding.
		{"[REDACTED:authorization:aaaaaaaa]", "[REDACTED:authorization:0123abcd]", strEqual},
		// A different recorded secret cannot reuse the live tag.
		{"[REDACTED:authorization:bbbbbbbb]", "[REDACTED:authorization:0123abcd]", strConflict},
		// The redaction rule is configuration shared with the recording.
		{"[REDACTED:api-key:cccccccc]", "[REDACTED:authorization:dddddddd]", strMismatch},
	}
	for _, tc := range cases {
		if got := matchString(tc.rec, tc.live, a); got != tc.want {
			t.Errorf("matchString(%q, %q) = %v, want %v", tc.rec, tc.live, got, tc.want)
		}
	}
	if got := a.substitute("id " + uuidA + " key [REDACTED:authorization:aaaaaaaa]"); got != "id "+uuidA+" key [REDACTED:authorization:0123abcd]" {
		t.Errorf("substitute = %q", got)
	}
}

func TestChildAliasesDiscardedUnlessCommitted(t *testing.T) {
	root := newAliasTable()
	c := root.child()
	if c.bind(uuidA, uuidB) {
		t.Fatal("unexpected conflict")
	}
	if _, ok := root.live(uuidA); ok {
		t.Fatal("child binding leaked before commit")
	}
	c2 := root.child()
	if c2.bind(uuidA, uuidC) {
		t.Fatal("sibling scopes must not see each other")
	}
	c.commit()
	if l, ok := root.live(uuidA); !ok || l != uuidB {
		t.Fatal("commit did not publish the binding")
	}
}

// Property: consistently renaming the volatile values of a string (any
// bijection) always matches, and the bindings recorded are exactly that
// renaming; breaking the bijection for a repeated value is a conflict.
func TestAliasingProperties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		pool := []string{uuidA, uuidB, uuidC, uuidD, "2026-12-01T09:00:00Z", "2026-12-02T10:30:00.25+02:00"}
		lits := []string{"", "/", ",", `"id":"`, "x ", "/v1/events/"}
		n := rapid.IntRange(1, 8).Draw(t, "n")
		var recParts, liveParts []string
		rename := map[string]string{}
		used := map[string]bool{}
		fresh := func(class string) string {
			for i := 0; ; i++ {
				var v string
				if strings.Contains(class, "T") {
					v = fmt.Sprintf("2030-01-%02dT00:00:00Z", i+1)
				} else {
					v = fmt.Sprintf("%08x-0000-4000-8000-%012x", i, i)
				}
				if !used[v] {
					used[v] = true
					return v
				}
			}
		}
		for i := 0; i < n; i++ {
			lit := rapid.SampledFrom(lits).Draw(t, "lit")
			tok := rapid.SampledFrom(pool).Draw(t, "tok")
			if _, ok := rename[tok]; !ok {
				rename[tok] = fresh(tok)
			}
			recParts = append(recParts, lit+tok)
			liveParts = append(liveParts, lit+rename[tok])
		}
		rec, live := strings.Join(recParts, " "), strings.Join(liveParts, " ")
		a := newAliasTable()
		if got := matchString(rec, live, a); got != strEqual {
			t.Fatalf("consistent renaming %q -> %q gave %v", rec, live, got)
		}
		for k, v := range rename {
			if l, ok := a.live(k); !ok || l != v {
				t.Fatalf("binding %s -> %s missing", k, v)
			}
		}
		if got := a.substitute(rec); got != live {
			t.Fatalf("substitute(%q) = %q, want %q", rec, got, live)
		}
		// Rebinding any recorded value to something else conflicts.
		k := rapid.SampledFrom(slices.Sorted(maps.Keys(rename))).Draw(t, "rebind")
		if !a.bind(k, fresh(k)) {
			t.Fatalf("rebinding %s did not conflict", k)
		}
	})
}

// Property: substituteBody rewrites the body like substitute and maps every
// chunk offset to the position of the same content in the rewritten body:
// the text of each chunk is the substituted text of the recorded chunk, up
// to tokens that straddled a boundary (which move entirely into the later
// chunk).
func TestSubstituteBodyOffsets(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := newAliasTable()
		a.bind(uuidA, "short")
		a.bind("2026-12-01T09:00:00Z", "2026-12-01T09:00:00.123456789+05:30")
		pieces := []string{"data: ", uuidA, "\n\n", "2026-12-01T09:00:00Z", uuidC, " ", "{}"}
		var b strings.Builder
		for _, p := range rapid.SliceOfN(rapid.SampledFrom(pieces), 0, 12).Draw(t, "pieces") {
			b.WriteString(p)
		}
		body := []byte(b.String())
		offs := rapid.SliceOfN(rapid.Int64Range(0, int64(len(body))), 0, 6).Draw(t, "offsets")
		slices.Sort(offs)
		out, mapped := a.substituteBody(body, offs)
		if string(out) != a.substitute(string(body)) {
			t.Fatalf("body %q, want %q", out, a.substitute(string(body)))
		}
		if !slices.IsSorted(mapped) {
			t.Fatalf("mapped offsets not sorted: %v", mapped)
		}
		for i, o := range mapped {
			if o < 0 || o > int64(len(out)) {
				t.Fatalf("offset %d out of range: %d", i, o)
			}
			// No mapped offset falls inside a substituted value.
			for _, loc := range indexAll(string(out), []string{"short", "2026-12-01T09:00:00.123456789+05:30"}) {
				if o > int64(loc[0]) && o < int64(loc[1]) {
					t.Fatalf("offset %d splits a substituted value at %v in %q", o, loc, out)
				}
			}
		}
	})
}

func indexAll(s string, subs []string) [][2]int {
	var out [][2]int
	for _, sub := range subs {
		for i := 0; ; {
			j := strings.Index(s[i:], sub)
			if j < 0 {
				break
			}
			out = append(out, [2]int{i + j, i + j + len(sub)})
			i += j + len(sub)
		}
	}
	return out
}
