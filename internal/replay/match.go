package replay

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/state"
)

// builtinVolatileHeaders never take part in request matching: they vary
// between runs without changing what the request asks for.
var builtinVolatileHeaders = []string{"Date", "User-Agent", "Traceparent", "Tracestate", "Content-Length", "X-Request-Id"}

// hopByHopHeaders (RFC 9110 section 7.6.1, plus the legacy Keep-Alive and
// Proxy-Connection) describe one transport connection, not the request.
var hopByHopHeaders = []string{"Connection", "Keep-Alive", "Proxy-Connection", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"}

const (
	absent      = "(absent)"
	maxDiffs    = 64
	maxRendered = 256
)

// matchConfig is the request-matching configuration of one replay.
type matchConfig struct {
	ignoreHeaders map[string]bool // canonical names
	ignoreJSON    []string
	volatile      bool
}

// view is the comparable form of a request: recorded (as journaled, i.e.
// redacted) or live (redacted with this run's redactor before comparison).
type view struct {
	session    string
	upstream   string
	sessionSeq int
	method     string
	path       string
	rawQuery   string
	header     http.Header
	body       []byte
	// truncated: body is a captured prefix (recorded side only).
	truncated bool
}

// diff is a journal.FieldDiff plus whether it is an alias conflict rather
// than a structural mismatch.
type diff struct {
	journal.FieldDiff
	conflict bool
}

type comparison struct {
	diffs []diff
}

func (c *comparison) add(field, rec, live string, conflict bool) {
	c.diffs = append(c.diffs, diff{FieldDiff: journal.FieldDiff{Field: field, Recorded: render(rec), Live: render(live)}, conflict: conflict})
}

func (c *comparison) str(field, rec, live string, a *aliasTable) {
	switch matchString(rec, live, a) {
	case strMismatch:
		c.add(field, rec, live, false)
	case strConflict:
		c.add(field, rec, live, true)
	}
}

// conflictOnly reports a structural match that failed only on aliasing.
func (c *comparison) conflictOnly() bool {
	if len(c.diffs) == 0 {
		return false
	}
	for _, d := range c.diffs {
		if !d.conflict {
			return false
		}
	}
	return true
}

func (c *comparison) fieldDiffs() []journal.FieldDiff {
	out := make([]journal.FieldDiff, 0, min(len(c.diffs), maxDiffs))
	for i, d := range c.diffs {
		if i == maxDiffs {
			out = append(out, journal.FieldDiff{Field: "...", Recorded: fmt.Sprintf("%d more differences", len(c.diffs)-maxDiffs)})
			break
		}
		out = append(out, d.FieldDiff)
	}
	return out
}

// compare matches a live request against a recorded one in a fixed order
// (method, path, query, headers, body) so that alias bindings are made in
// the same order on every replay. a is nil when volatile aliasing is off.
func compare(cfg *matchConfig, rec, live *view, a *aliasTable) *comparison {
	c := &comparison{}
	if rec.method != live.method {
		c.add("method", rec.method, live.method, false)
	}
	c.str("path", unescapePath(rec.path), unescapePath(live.path), a)
	compareQuery(c, rec.rawQuery, live.rawQuery, a)
	compareHeaders(c, cfg, rec.header, live.header, a)
	compareBody(c, cfg, rec, live, a)
	return c
}

func unescapePath(p string) string {
	if u, err := url.PathUnescape(p); err == nil {
		return u
	}
	return p
}

func compareQuery(c *comparison, rec, live string, a *aliasTable) {
	if rec == live && a == nil {
		return
	}
	rq, err1 := url.ParseQuery(rec)
	lq, err2 := url.ParseQuery(live)
	if err1 != nil || err2 != nil {
		c.str("query", rec, live, a)
		return
	}
	for _, k := range unionKeys(rq, lq) {
		rv, lv := rq[k], lq[k]
		field := "query." + k
		switch {
		case rv == nil:
			c.add(field, absent, strings.Join(lv, ", "), false)
		case lv == nil:
			c.add(field, strings.Join(rv, ", "), absent, false)
		case len(rv) != len(lv):
			c.add(field, strings.Join(rv, ", "), strings.Join(lv, ", "), false)
		default:
			for i := range rv {
				c.str(field, rv[i], lv[i], a)
			}
		}
	}
}

func compareHeaders(c *comparison, cfg *matchConfig, rec, live http.Header, a *aliasTable) {
	skip := map[string]bool{}
	for k := range cfg.ignoreHeaders {
		skip[k] = true
	}
	for _, h := range [][]string{builtinVolatileHeaders, hopByHopHeaders} {
		for _, k := range h {
			skip[http.CanonicalHeaderKey(k)] = true
		}
	}
	// Headers named in Connection are hop-by-hop for that message.
	for _, h := range []http.Header{rec, live} {
		for _, v := range h.Values("Connection") {
			for _, name := range strings.Split(v, ",") {
				if name = strings.TrimSpace(name); name != "" {
					skip[http.CanonicalHeaderKey(name)] = true
				}
			}
		}
	}
	rc, lc := canonicalHeader(rec), canonicalHeader(live)
	for _, k := range unionKeys(rc, lc) {
		if skip[k] {
			continue
		}
		rv, lv := rc[k], lc[k]
		field := "header." + k
		switch {
		case rv == nil:
			c.add(field, absent, strings.Join(lv, ", "), false)
		case lv == nil:
			c.add(field, strings.Join(rv, ", "), absent, false)
		case len(rv) != len(lv):
			c.add(field, strings.Join(rv, ", "), strings.Join(lv, ", "), false)
		default:
			for i := range rv {
				c.str(field, rv[i], lv[i], a)
			}
		}
	}
}

func canonicalHeader(h http.Header) map[string][]string {
	out := make(map[string][]string, len(h))
	for k, v := range h {
		ck := http.CanonicalHeaderKey(k)
		out[ck] = append(out[ck], v...)
	}
	return out
}

func compareBody(c *comparison, cfg *matchConfig, rec, live *view, a *aliasTable) {
	rb, lb := rec.body, live.body
	if rec.truncated && len(lb) > len(rb) {
		// The recording captured only a prefix (capture limit): compare the
		// same prefix of the live body. Structural comparison is impossible.
		c.str("body", string(rb), string(lb[:len(rb)]), a)
		return
	}
	if len(bytes.TrimSpace(rb)) == 0 && len(bytes.TrimSpace(lb)) == 0 {
		if !bytes.Equal(rb, lb) {
			c.add("body", string(rb), string(lb), false)
		}
		return
	}
	rj, rok := parseJSON(rb)
	lj, lok := parseJSON(lb)
	if rok && lok {
		for _, p := range cfg.ignoreJSON {
			rj = removePointer(rj, p)
			lj = removePointer(lj, p)
		}
		compareJSON(c, "", rj, lj, a)
		return
	}
	c.str("body", string(rb), string(lb), a)
}

func parseJSON(b []byte) (any, bool) {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || !json.Valid(b) {
		return nil, false
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, false
	}
	return state.Normalize(v), true
}

// ignored replaces array elements named by ignoreJSON pointers, so removing
// them does not shift the indexes of their siblings.
type ignored struct{}

// removePointer removes the value at an RFC 6901 pointer (object members are
// deleted, array elements replaced by a placeholder). Missing paths are left
// alone.
func removePointer(doc any, ptr string) any {
	if ptr == "" {
		return ignored{}
	}
	if !strings.HasPrefix(ptr, "/") {
		return doc
	}
	toks := strings.Split(ptr[1:], "/")
	for i := range toks {
		toks[i] = strings.ReplaceAll(strings.ReplaceAll(toks[i], "~1", "/"), "~0", "~")
	}
	var walk func(cur any, toks []string) any
	walk = func(cur any, toks []string) any {
		switch v := cur.(type) {
		case map[string]any:
			child, ok := v[toks[0]]
			if !ok {
				return cur
			}
			if len(toks) == 1 {
				delete(v, toks[0])
			} else {
				v[toks[0]] = walk(child, toks[1:])
			}
		case []any:
			var i int
			if _, err := fmt.Sscanf(toks[0], "%d", &i); err != nil || i < 0 || i >= len(v) || fmt.Sprint(i) != toks[0] {
				return cur
			}
			if len(toks) == 1 {
				v[i] = ignored{}
			} else {
				v[i] = walk(v[i], toks[1:])
			}
		}
		return cur
	}
	return walk(doc, toks)
}

func escapeToken(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "~", "~0"), "/", "~1")
}

func jsonField(ptr string) string {
	if ptr == "" {
		return "body"
	}
	return "json:" + ptr
}

// compareJSON walks two normalized JSON documents in a deterministic order
// (sorted object keys, array index order).
func compareJSON(c *comparison, ptr string, r, l any, a *aliasTable) {
	switch rv := r.(type) {
	case map[string]any:
		lv, ok := l.(map[string]any)
		if !ok {
			c.add(jsonField(ptr), renderJSON(r), renderJSON(l), false)
			return
		}
		for _, k := range unionKeys(rv, lv) {
			p := ptr + "/" + escapeToken(k)
			rc, rok := rv[k]
			lc, lok := lv[k]
			switch {
			case !rok:
				c.add(jsonField(p), absent, renderJSON(lc), false)
			case !lok:
				c.add(jsonField(p), renderJSON(rc), absent, false)
			default:
				compareJSON(c, p, rc, lc, a)
			}
		}
	case []any:
		lv, ok := l.([]any)
		if !ok {
			c.add(jsonField(ptr), renderJSON(r), renderJSON(l), false)
			return
		}
		for i := 0; i < max(len(rv), len(lv)); i++ {
			p := fmt.Sprintf("%s/%d", ptr, i)
			switch {
			case i >= len(rv):
				c.add(jsonField(p), absent, renderJSON(lv[i]), false)
			case i >= len(lv):
				c.add(jsonField(p), renderJSON(rv[i]), absent, false)
			default:
				compareJSON(c, p, rv[i], lv[i], a)
			}
		}
	case string:
		ls, ok := l.(string)
		if !ok {
			c.add(jsonField(ptr), renderJSON(r), renderJSON(l), false)
			return
		}
		switch matchString(rv, ls, a) {
		case strMismatch:
			c.add(jsonField(ptr), renderJSON(rv), renderJSON(ls), false)
		case strConflict:
			c.add(jsonField(ptr), renderJSON(rv), renderJSON(ls), true)
		}
	default:
		if state.Canonical(r) != state.Canonical(l) {
			c.add(jsonField(ptr), renderJSON(r), renderJSON(l), false)
		}
	}
}

func renderJSON(v any) string {
	if _, ok := v.(ignored); ok {
		return "(ignored)"
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

// render bounds a value shown in a diff; binary content is summarized.
func render(s string) string {
	if !utf8.ValidString(s) {
		return fmt.Sprintf("(%d bytes, %s)", len(s), journal.Digest([]byte(s)))
	}
	if len(s) > maxRendered {
		cut := maxRendered
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		return s[:cut] + fmt.Sprintf("... (%d bytes)", len(s))
	}
	return s
}

func unionKeys[V any](a, b map[string]V) []string {
	keys := make([]string, 0, len(a)+len(b))
	for k := range a {
		keys = append(keys, k)
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}
