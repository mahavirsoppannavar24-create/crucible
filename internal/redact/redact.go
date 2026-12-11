// Package redact implements journal.Redactor: the component that removes
// credentials and configured sensitive values from everything Crucible
// journals, stores or reports.
//
// Rules come from three places and are merged: the built-in defaults (which
// cannot be disabled), the project file and the environment file. On top of
// the configured rules, the literal value of every secret reference in the
// environment (${env:NAME}, ${file:PATH}) is resolved once and redacted
// wherever it appears, so a secret that the proxy injects into upstream
// requests cannot come back through an upstream that echoes it.
//
// Every redacted value is replaced by a tag
//
//	[REDACTED:<rule>:<8 hex digits>]
//
// where the hex digits are the first four bytes of HMAC-SHA256(runKey,
// value). Equal values produce equal tags within a run, so correlation
// ("the same token was sent twice") survives redaction, while tags from
// different runs cannot be compared and cannot be brute-forced without the
// run key. Rule names match [A-Za-z0-9_.-]+, so the tag grammar is
//
//	\[REDACTED:[A-Za-z0-9_.-]+:[0-9a-f]{8}\]
//
// Matching is performed on the original input in a single pass: all rule
// matches are collected first and the non-overlapping set (earliest start,
// then longest) is replaced, so the output never depends on rule order and a
// tag is never itself re-redacted by a later rule.
package redact

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/textproto"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
)

var _ core.RedactorFactory = New

// DefaultHeaders are always redacted (values replaced whole).
var DefaultHeaders = []string{"Authorization", "Proxy-Authorization", "Cookie", "Set-Cookie", "X-Api-Key"}

// DefaultJSONKeys are always redacted in JSON documents, form bodies and
// snapshot rows (keys compared case-insensitively).
var DefaultJSONKeys = []string{
	"password", "secret", "token", "api_key", "apiKey", "access_token",
	"refresh_token", "client_secret", "authorization",
}

// DefaultPatterns are always applied to textual content. A pattern with a
// named group "secret" redacts only that group; otherwise the whole match.
var DefaultPatterns = []spec.RedactPattern{
	{Name: "bearer", Regex: `(?i)\bbearer\s+(?P<secret>[A-Za-z0-9\-._~+/]+=*)`},
	{Name: "aws-access-key-id", Regex: `\b(?:AKIA|ASIA|ABIA|ACCA)[0-9A-Z]{16}\b`},
	{Name: "pem-private-key", Regex: `-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----`},
}

// secretRef matches secret references; it mirrors the syntax accepted by
// internal/secret so that every reference that can be expanded is also
// known to the redactor.
var secretRef = regexp.MustCompile(`\$\{(env|file):([^}]+)\}`)

var ruleNameUnsafe = regexp.MustCompile(`[^A-Za-z0-9_.-]+`)

type pattern struct {
	rule  string
	re    *regexp.Regexp
	group int // index of the "secret" group, or 0 for the whole match
}

type literal struct {
	rule  string
	value string
}

// Redactor is the production journal.Redactor. It is immutable after New
// and safe for concurrent use.
type Redactor struct {
	key      []byte
	headers  map[string]bool // canonical header names
	jsonKeys map[string]bool // lower-cased keys
	patterns []pattern
	literals []literal // longest first
	// keyedValue finds "key": value pairs lexically, for JSON that does not
	// parse (captured prefixes, logs, error messages).
	keyedValue *regexp.Regexp
}

var _ journal.Redactor = (*Redactor)(nil)

// New builds the redactor for a run. project may be nil. Every secret
// reference in env is resolved through secrets; an unresolvable reference is
// a configuration error, because redacting a secret requires knowing it.
func New(ctx context.Context, env *spec.Environment, project *spec.Project, secrets secret.Provider, runKey []byte) (journal.Redactor, error) {
	if len(runKey) == 0 {
		return nil, errs.New(errs.KindInternal, "redact.new", "run key is empty")
	}
	r := &Redactor{
		key:      append([]byte(nil), runKey...),
		headers:  map[string]bool{},
		jsonKeys: map[string]bool{},
	}
	var cfgs []spec.Redaction
	if project != nil {
		cfgs = append(cfgs, project.Spec.Redaction)
	}
	if env != nil {
		cfgs = append(cfgs, env.Spec.Redaction)
	}
	for _, h := range DefaultHeaders {
		r.headers[textproto.CanonicalMIMEHeaderKey(h)] = true
	}
	for _, k := range DefaultJSONKeys {
		r.jsonKeys[strings.ToLower(k)] = true
	}
	pats := append([]spec.RedactPattern(nil), DefaultPatterns...)
	for _, c := range cfgs {
		for _, h := range c.Headers {
			if h = strings.TrimSpace(h); h != "" {
				r.headers[textproto.CanonicalMIMEHeaderKey(h)] = true
			}
		}
		for _, k := range c.JSONKeys {
			if k = strings.TrimSpace(k); k != "" {
				r.jsonKeys[strings.ToLower(k)] = true
			}
		}
		pats = append(pats, c.Patterns...)
	}
	for _, p := range pats {
		re, err := regexp.Compile(p.Regex)
		if err != nil {
			return nil, errs.Newf(errs.KindInvalidSpec, "redact.new", "redaction pattern %q: %v", p.Name, err)
		}
		pt := pattern{rule: ruleName(p.Name, "pattern"), re: re}
		if i := re.SubexpIndex("secret"); i > 0 {
			pt.group = i
		}
		r.patterns = append(r.patterns, pt)
	}
	keys := make([]string, 0, len(r.jsonKeys))
	for k := range r.jsonKeys {
		keys = append(keys, regexp.QuoteMeta(k))
	}
	sort.Strings(keys)
	// A quoted key, a colon, then a string value (possibly unterminated
	// because the capture was cut) or a bare scalar. Group 1 is the key,
	// group 2 the value.
	r.keyedValue = regexp.MustCompile(`(?i)"(` + strings.Join(keys, "|") + `)"\s*:\s*("(?:[^"\\]|\\.)*(?:"|$)|[^,}\]\s]+)`)

	if env != nil {
		lits, err := resolveLiterals(ctx, env, secrets)
		if err != nil {
			return nil, err
		}
		r.literals = lits
	}
	return r, nil
}

// resolveLiterals resolves every secret reference that may appear in the
// environment and returns the distinct non-empty values, longest first (so
// a secret that contains another is replaced as a whole).
func resolveLiterals(ctx context.Context, env *spec.Environment, secrets secret.Provider) ([]literal, error) {
	var fields []string
	sp := &env.Spec
	for _, u := range sp.Upstreams {
		fields = append(fields, mapValues(u.Headers)...)
	}
	for _, d := range sp.Databases {
		fields = append(fields, d.DSN)
	}
	if t := sp.Target.HTTP; t != nil {
		// The URL is secret-expanded too (a token in the path or query).
		fields = append(fields, t.URL)
		fields = append(fields, mapValues(t.Headers)...)
	}
	if t := sp.Target.Subprocess; t != nil {
		fields = append(fields, mapValues(t.Env)...)
	}
	for _, p := range sp.Plugins {
		fields = append(fields, mapValues(p.Env)...)
	}
	seen := map[string]bool{}
	var out []literal
	add := func(rule, v string) {
		if v == "" || seen[v] {
			return
		}
		seen[v] = true
		out = append(out, literal{rule: rule, value: v})
	}
	for _, f := range fields {
		if !secretRef.MatchString(f) {
			continue
		}
		if secrets == nil {
			return nil, errs.New(errs.KindConfig, "redact.new", "the environment references secrets but no secret provider is configured")
		}
		for _, m := range secretRef.FindAllStringSubmatch(f, -1) {
			v, err := secrets.Resolve(ctx, m[1], m[2])
			if err != nil {
				return nil, errs.Wrap(errs.KindConfig, "redact.new", err, "resolve secret reference for redaction")
			}
			rule := "secret." + m[1]
			if m[1] == "env" {
				rule = "secret." + m[2]
			}
			rule = ruleName(rule, "secret")
			add(rule, v)
			// A resolved DSN carries a password that may surface on its own
			// (driver errors, echoed connection strings).
			for _, pw := range embeddedPasswords(v) {
				add(rule, pw)
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return len(out[i].value) > len(out[j].value) })
	return out, nil
}

// embeddedPasswords extracts passwords from URL-form and key=value DSNs.
func embeddedPasswords(v string) []string {
	var out []string
	if u, err := url.Parse(v); err == nil && u.User != nil {
		if pw, ok := u.User.Password(); ok && pw != "" {
			out = append(out, pw)
		}
	}
	for _, f := range strings.Fields(v) {
		if k, val, ok := strings.Cut(f, "="); ok && strings.EqualFold(k, "password") {
			val = strings.Trim(val, `'"`)
			if val != "" {
				out = append(out, val)
			}
		}
	}
	return out
}

func mapValues(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

func ruleName(name, def string) string {
	n := ruleNameUnsafe.ReplaceAllString(name, "_")
	if n == "" {
		return def
	}
	return n
}

// Tag returns the redaction tag for value under rule.
func (r *Redactor) Tag(rule, value string) string {
	m := hmac.New(sha256.New, r.key)
	m.Write([]byte(value))
	sum := m.Sum(nil)
	return "[REDACTED:" + rule + ":" + hex.EncodeToString(sum[:4]) + "]"
}

// Header implements journal.Redactor. Configured headers are replaced
// whole; every other value is redacted as text.
func (r *Redactor) Header(h http.Header) http.Header {
	if h == nil {
		return nil
	}
	out := make(http.Header, len(h))
	for k, vs := range h {
		ck := textproto.CanonicalMIMEHeaderKey(k)
		nv := make([]string, len(vs))
		for i, v := range vs {
			if r.headers[ck] {
				nv[i] = r.Tag(ruleName(strings.ToLower(ck), "header"), v)
			} else {
				nv[i] = r.Text(v)
			}
		}
		out[k] = nv
	}
	return out
}

// Text implements journal.Redactor: literal secrets, patterns, and quoted
// "key": value pairs for configured keys.
func (r *Redactor) Text(s string) string {
	out, _ := r.text(s, true)
	return out
}

type span struct {
	start, end int
	repl       string
}

// text applies literal, pattern and (optionally) keyed-value rules in one
// pass over s.
func (r *Redactor) text(s string, keyed bool) (string, bool) {
	if s == "" {
		return s, false
	}
	spans := r.literalSpans(s, nil)
	for _, p := range r.patterns {
		for _, m := range p.re.FindAllStringSubmatchIndex(s, -1) {
			st, en := m[0], m[1]
			if p.group > 0 {
				if m[2*p.group] < 0 {
					continue
				}
				st, en = m[2*p.group], m[2*p.group+1]
			}
			if en > st {
				spans = append(spans, span{st, en, r.Tag(p.rule, s[st:en])})
			}
		}
	}
	if keyed && len(r.jsonKeys) > 0 {
		for _, m := range r.keyedValue.FindAllStringSubmatchIndex(s, -1) {
			key := strings.ToLower(s[m[2]:m[3]])
			st, en := m[4], m[5]
			val := s[st:en]
			if strings.HasPrefix(val, `"`) {
				// Keep the quotes so the surrounding document keeps its shape.
				inner := strings.TrimPrefix(val, `"`)
				closed := strings.HasSuffix(inner, `"`) && len(inner) > 0
				inner = strings.TrimSuffix(inner, `"`)
				if strings.HasPrefix(inner, "[REDACTED:") {
					continue
				}
				repl := `"` + r.Tag(ruleName(key, "key"), inner)
				if closed {
					repl += `"`
				}
				spans = append(spans, span{st, en, repl})
				continue
			}
			spans = append(spans, span{st, en, `"` + r.Tag(ruleName(key, "key"), val) + `"`})
		}
	}
	if len(spans) == 0 {
		return s, false
	}
	return applySpans(s, spans), true
}

// applySpans replaces the non-overlapping subset of spans chosen by earliest
// start, then longest extent.
func applySpans(s string, spans []span) string {
	sort.SliceStable(spans, func(i, j int) bool {
		if spans[i].start != spans[j].start {
			return spans[i].start < spans[j].start
		}
		return spans[i].end > spans[j].end
	})
	var b strings.Builder
	b.Grow(len(s))
	pos := 0
	for _, sp := range spans {
		if sp.start < pos {
			continue
		}
		b.WriteString(s[pos:sp.start])
		b.WriteString(sp.repl)
		pos = sp.end
	}
	b.WriteString(s[pos:])
	return b.String()
}

// Body implements journal.Redactor. JSON is redacted structurally (keys,
// then patterns and literals in string values); JSON that does not parse
// (a truncated capture, say) falls back to lexical redaction; form bodies
// are redacted per field; other textual bodies get patterns and literals;
// binary bodies get literals only. The input is never returned or modified.
func (r *Redactor) Body(contentType string, b []byte) ([]byte, bool) {
	if len(b) == 0 {
		return []byte{}, false
	}
	switch classify(contentType, b) {
	case kindJSON:
		if out, changed, ok := r.jsonDoc(b); ok {
			return out, changed
		}
		return r.textBytes(b)
	case kindForm:
		out, changed := r.form(string(b))
		return []byte(out), changed
	case kindSSE:
		return r.sse(b)
	case kindText:
		return r.textBytes(b)
	default:
		return r.binary(b)
	}
}

func (r *Redactor) textBytes(b []byte) ([]byte, bool) {
	out, changed := r.text(string(b), true)
	return []byte(out), changed
}

// binary applies literal secrets only: patterns over arbitrary bytes would
// corrupt content without a meaningful notion of a match.
func (r *Redactor) binary(b []byte) ([]byte, bool) {
	s := string(b)
	spans := r.literalSpans(s, nil)
	if len(spans) == 0 {
		return append([]byte(nil), b...), false
	}
	return []byte(applySpans(s, spans)), true
}

func (r *Redactor) literalSpans(s string, spans []span) []span {
	for _, l := range r.literals {
		for off := 0; off < len(s); {
			i := strings.Index(s[off:], l.value)
			if i < 0 {
				break
			}
			st := off + i
			spans = append(spans, span{st, st + len(l.value), r.Tag(l.rule, l.value)})
			off = st + len(l.value)
		}
	}
	return spans
}

// form redacts an application/x-www-form-urlencoded document (also used for
// query strings): values of configured keys are replaced, other values are
// redacted as text after decoding (so percent-encoded secrets are found).
// Unchanged pairs keep their original encoding.
func (r *Redactor) form(s string) (string, bool) {
	if s == "" {
		return s, false
	}
	pairs := strings.Split(s, "&")
	changed := false
	for i, p := range pairs {
		k, v, hasEq := strings.Cut(p, "=")
		dk, err1 := url.QueryUnescape(k)
		dv, err2 := url.QueryUnescape(v)
		if err1 != nil || err2 != nil {
			if nv, ch := r.text(p, false); ch {
				pairs[i], changed = nv, true
			}
			continue
		}
		if hasEq && r.jsonKeys[strings.ToLower(dk)] && dv != "" {
			pairs[i] = k + "=" + url.QueryEscape(r.Tag(ruleName(strings.ToLower(dk), "key"), dv))
			changed = true
			continue
		}
		if nv, ch := r.text(dv, false); ch && hasEq {
			pairs[i] = k + "=" + url.QueryEscape(nv)
			changed = true
			continue
		}
		if nv, ch := r.text(p, false); ch {
			pairs[i], changed = nv, true
		}
	}
	if !changed {
		return s, false
	}
	return strings.Join(pairs, "&"), true
}

// sse redacts a text/event-stream body line by line; data lines holding a
// JSON document are redacted structurally (model provider streams).
func (r *Redactor) sse(b []byte) ([]byte, bool) {
	lines := bytes.SplitAfter(b, []byte("\n"))
	var out bytes.Buffer
	out.Grow(len(b))
	changed := false
	for _, ln := range lines {
		body := bytes.TrimRight(ln, "\r\n")
		eol := ln[len(body):]
		if rest, ok := bytes.CutPrefix(body, []byte("data:")); ok {
			lead := []byte("data:")
			if bytes.HasPrefix(rest, []byte(" ")) {
				lead, rest = []byte("data: "), rest[1:]
			}
			if doc, ch, ok := r.jsonDoc(rest); ok {
				out.Write(lead)
				out.Write(doc)
				out.Write(eol)
				changed = changed || ch
				continue
			}
		}
		t, ch := r.text(string(body), true)
		out.WriteString(t)
		out.Write(eol)
		changed = changed || ch
	}
	if !changed {
		return append([]byte(nil), b...), false
	}
	return out.Bytes(), true
}

// Rows implements journal.Redactor.
func (r *Redactor) Rows(rows []state.Row) []state.Row {
	if rows == nil {
		return nil
	}
	out := make([]state.Row, len(rows))
	for i, row := range rows {
		if row == nil {
			continue
		}
		out[i] = state.Row(r.value(map[string]any(row)).(map[string]any))
	}
	return out
}

// value redacts a decoded value (rows, JSON trees) returning a copy.
func (r *Redactor) value(v any) any {
	switch x := v.(type) {
	case map[string]any:
		m := make(map[string]any, len(x))
		for k, val := range x {
			if r.jsonKeys[strings.ToLower(k)] && val != nil {
				m[k] = r.Tag(ruleName(strings.ToLower(k), "key"), scalarString(val))
				continue
			}
			m[k] = r.value(val)
		}
		return m
	case state.Row:
		return r.value(map[string]any(x))
	case []any:
		l := make([]any, len(x))
		for i, e := range x {
			l[i] = r.value(e)
		}
		return l
	case string:
		out, _ := r.text(x, true)
		return out
	default:
		return v
	}
}

func scalarString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

type contentKind int

const (
	kindBinary contentKind = iota
	kindText
	kindJSON
	kindForm
	kindSSE
)

func classify(contentType string, b []byte) contentKind {
	ct := strings.ToLower(strings.TrimSpace(contentType))
	if i := strings.IndexByte(ct, ';'); i >= 0 {
		ct = strings.TrimSpace(ct[:i])
	}
	switch {
	case ct == "application/json" || strings.HasSuffix(ct, "+json") || ct == "application/x-ndjson":
		return kindJSON
	case ct == "application/x-www-form-urlencoded":
		return kindForm
	case ct == "text/event-stream":
		return kindSSE
	case strings.HasPrefix(ct, "text/") || strings.HasSuffix(ct, "+xml") || ct == "application/xml" ||
		ct == "application/javascript" || ct == "application/graphql" || ct == "application/yaml":
		return kindText
	}
	// Unknown or missing content type: sniff, erring towards textual
	// treatment because it applies strictly more rules.
	t := bytes.TrimSpace(b)
	if len(t) > 0 && (t[0] == '{' || t[0] == '[') && utf8.Valid(b) {
		return kindJSON
	}
	if utf8.Valid(b) {
		return kindText
	}
	return kindBinary
}
