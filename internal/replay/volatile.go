package replay

import (
	"regexp"
	"strings"
)

// redactionPattern matches the redactor's tags, [REDACTED:<rule>:<8 hex>].
// The hex part is an HMAC of the secret under a per-run key, and every run
// (a replay included) draws a fresh key, so the tag of one secret is never
// byte-equal between a recording and its replay. Tags are therefore always
// aliased, whatever spec.replay.volatile says: comparing them byte for byte
// would make every request that carries a credential diverge.
const redactionPattern = `\[REDACTED:[^:\]\s]+:[0-9a-f]{8}\]`

// volatileRE finds values that legitimately differ between a recording and
// its replay under spec.replay.volatile auto: UUIDs (agent- or
// server-generated identifiers), RFC 3339 timestamps (the agent's "now"), and
// redaction tags. Word boundaries keep a UUID-shaped run inside a longer
// hexadecimal string from matching.
var volatileRE = regexp.MustCompile(
	`\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b` +
		`|\b\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:\d{2})` +
		`|` + redactionPattern)

// redactionRE is the volatile set under spec.replay.volatile off: redaction
// tags only. UUIDs and timestamps must then be byte-equal.
var redactionRE = regexp.MustCompile(redactionPattern)

type tokenClass uint8

const (
	classUUID tokenClass = iota + 1
	classTimestamp
	classRedaction
)

func classify(tok string) tokenClass {
	switch {
	case strings.HasPrefix(tok, "[REDACTED:"):
		return classRedaction
	case len(tok) >= 19 && (tok[10] == 'T' || tok[10] == 't') && tok[4] == '-':
		return classTimestamp
	default:
		return classUUID
	}
}

// redactionRule returns the rule name of a redaction tag. The rule is part of
// the redactor's configuration, which a replay shares with its recording, so
// it must agree; only the per-run HMAC suffix is aliased.
func redactionRule(tag string) string {
	return tag[len("[REDACTED:"):strings.LastIndexByte(tag, ':')]
}

// segment is a literal run of text or one volatile token.
type segment struct {
	text  string
	class tokenClass // 0 for literal text
}

func tokenize(re *regexp.Regexp, s string) []segment {
	locs := re.FindAllStringIndex(s, -1)
	if len(locs) == 0 {
		return []segment{{text: s}}
	}
	out := make([]segment, 0, 2*len(locs)+1)
	prev := 0
	for _, l := range locs {
		if l[0] > prev {
			out = append(out, segment{text: s[prev:l[0]]})
		}
		out = append(out, segment{text: s[l[0]:l[1]], class: classify(s[l[0]:l[1]])})
		prev = l[1]
	}
	if prev < len(s) {
		out = append(out, segment{text: s[prev:]})
	}
	return out
}

// aliasTable is the alpha-renaming of volatile values between the recording
// and the live run. It is a bijection: a recorded value maps to exactly one
// live value and vice versa. The first occurrence binds; any later use that
// disagrees with an existing binding, in either direction, is a conflict.
//
// Comparison of one request binds into a child table; the child is merged
// into its parent only when the whole request matched, so a mismatching
// request (or a candidate examined while searching for the closest recorded
// exchange) never leaves bindings behind.
//
// re selects the volatile tokens: volatileRE under volatile auto,
// redactionRE under volatile off.
type aliasTable struct {
	parent *aliasTable
	re     *regexp.Regexp
	fwd    map[string]string // recorded -> live
	rev    map[string]string // live -> recorded
}

// newAliasTable returns an empty table over the volatile auto token set.
func newAliasTable() *aliasTable { return newAliasTableFor(volatileRE) }

func newAliasTableFor(re *regexp.Regexp) *aliasTable {
	return &aliasTable{re: re, fwd: map[string]string{}, rev: map[string]string{}}
}

func (a *aliasTable) child() *aliasTable {
	c := newAliasTableFor(a.re)
	c.parent = a
	return c
}

func (a *aliasTable) live(recorded string) (string, bool) {
	for t := a; t != nil; t = t.parent {
		if v, ok := t.fwd[recorded]; ok {
			return v, true
		}
	}
	return "", false
}

func (a *aliasTable) recorded(live string) (string, bool) {
	for t := a; t != nil; t = t.parent {
		if v, ok := t.rev[live]; ok {
			return v, true
		}
	}
	return "", false
}

// bind records recorded -> live and reports a conflict with an earlier
// binding. On conflict nothing is bound.
func (a *aliasTable) bind(recorded, live string) (conflict bool) {
	if l, ok := a.live(recorded); ok {
		return l != live
	}
	if r, ok := a.recorded(live); ok {
		return r != recorded
	}
	a.fwd[recorded] = live
	a.rev[live] = recorded
	return false
}

// commit merges a child's bindings into its parent.
func (a *aliasTable) commit() {
	if a.parent == nil {
		return
	}
	for k, v := range a.fwd {
		a.parent.fwd[k] = v
	}
	for k, v := range a.rev {
		a.parent.rev[k] = v
	}
}

// strResult is the outcome of comparing one recorded string with its live
// counterpart.
type strResult uint8

const (
	strEqual strResult = iota
	// strMismatch: the strings differ in literal text, token structure or
	// token class.
	strMismatch
	// strConflict: the strings have the same structure, but a volatile token
	// contradicts an earlier binding.
	strConflict
)

// matchString compares rec and live. With a nil table it is byte equality.
// Otherwise the literal text between the table's volatile tokens must be
// identical, tokens must pair up by class (redaction tags also by rule), and
// every pair must be consistent with the alias table (new pairs are bound
// into a).
func matchString(rec, live string, a *aliasTable) strResult {
	if rec == live && (a == nil || !a.re.MatchString(rec)) {
		return strEqual
	}
	if a == nil {
		return strMismatch
	}
	rs, ls := tokenize(a.re, rec), tokenize(a.re, live)
	if len(rs) != len(ls) {
		return strMismatch
	}
	for i := range rs {
		if rs[i].class != ls[i].class || (rs[i].class == 0 && rs[i].text != ls[i].text) {
			return strMismatch
		}
		if rs[i].class == classRedaction && redactionRule(rs[i].text) != redactionRule(ls[i].text) {
			return strMismatch
		}
	}
	res := strEqual
	for i := range rs {
		if rs[i].class != 0 && a.bind(rs[i].text, ls[i].text) {
			res = strConflict
		}
	}
	return res
}

// substitute replaces every bound recorded volatile value in s with its live
// alias.
func (a *aliasTable) substitute(s string) string {
	return a.re.ReplaceAllStringFunc(s, func(tok string) string {
		if l, ok := a.live(tok); ok {
			return l
		}
		return tok
	})
}

// substituteBody replaces bound volatile values in a response body and maps
// streaming chunk offsets into the rewritten body. A chunk boundary that
// falls inside a replaced token moves to the start of the replacement, so a
// token is never split across chunks.
func (a *aliasTable) substituteBody(b []byte, offsets []int64) ([]byte, []int64) {
	locs := a.re.FindAllIndex(b, -1)
	newOff := make([]int64, len(offsets))
	out := make([]byte, 0, len(b))
	var delta int64
	prev, j := 0, 0
	for _, l := range locs {
		s, e := l[0], l[1]
		live, ok := a.live(string(b[s:e]))
		if !ok {
			continue
		}
		for ; j < len(offsets) && offsets[j] <= int64(s); j++ {
			newOff[j] = offsets[j] + delta
		}
		for ; j < len(offsets) && offsets[j] < int64(e); j++ {
			newOff[j] = int64(s) + delta
		}
		out = append(out, b[prev:s]...)
		out = append(out, live...)
		delta += int64(len(live) - (e - s))
		prev = e
	}
	out = append(out, b[prev:]...)
	for ; j < len(offsets); j++ {
		newOff[j] = offsets[j] + delta
	}
	return out, newOff
}
