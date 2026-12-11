package redact

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
)

var tagRE = regexp.MustCompile(`\[REDACTED:[A-Za-z0-9_.-]+:[0-9a-f]{8}\]`)

const (
	apiToken = "tok_live_9f8e7d6c5b4a3210"
	dbPass   = "s3cr3t-pg-pass"
)

func lookup(m map[string]string) secret.Env {
	return secret.Env{Lookup: func(k string) (string, bool) { v, ok := m[k]; return v, ok }}
}

func testEnv() *spec.Environment {
	return &spec.Environment{
		Metadata: spec.Metadata{Name: "ci"},
		Spec: spec.EnvironmentSpec{
			Designation: spec.DesignationTest,
			Upstreams: []spec.Upstream{{
				Name: "calendar", URL: "http://127.0.0.1:1",
				Headers: map[string]string{"X-Calendar-Token": "${env:CAL_TOKEN}"},
			}},
			Databases: []spec.Database{{Name: "cal", DSN: "${env:CAL_DSN}"}},
			Redaction: spec.Redaction{
				Headers:  []string{"x-calendar-token"},
				JSONKeys: []string{"ssn"},
				Patterns: []spec.RedactPattern{{Name: "card", Regex: `\b4[0-9]{15}\b`}},
			},
		},
	}
}

func newTestRedactor(t *testing.T, key string) *Redactor {
	t.Helper()
	r, err := New(context.Background(), testEnv(), nil, lookup(map[string]string{
		"CAL_TOKEN": apiToken,
		"CAL_DSN":   "postgres://cal:" + dbPass + "@db.internal.test:5432/cal?sslmode=disable",
	}), []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	return r.(*Redactor)
}

func TestJSONNestedKeysCaseInsensitive(t *testing.T) {
	r := newTestRedactor(t, "k1")
	in := []byte(`{"user":{"name":"ann","Password":"hunter2","profile":{"SSN":"123-45-6789","tags":[{"API_KEY":42},{"ok":true}]}},"note":"call with Bearer abc.def.ghi","n":1.50}`)
	orig := append([]byte(nil), in...)
	out, changed := r.Body("application/json", in)
	if !changed {
		t.Fatal("expected change")
	}
	if !bytes.Equal(in, orig) {
		t.Fatal("input mutated")
	}
	s := string(out)
	for _, leak := range []string{"hunter2", "123-45-6789", "abc.def.ghi"} {
		if strings.Contains(s, leak) {
			t.Fatalf("leaked %q in %s", leak, s)
		}
	}
	var doc map[string]any
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("output is not JSON: %v\n%s", err, s)
	}
	user := doc["user"].(map[string]any)
	if !strings.HasPrefix(user["Password"].(string), "[REDACTED:password:") {
		t.Fatalf("password tag: %v", user["Password"])
	}
	prof := user["profile"].(map[string]any)
	if !strings.HasPrefix(prof["SSN"].(string), "[REDACTED:ssn:") {
		t.Fatalf("ssn tag: %v", prof["SSN"])
	}
	if !strings.HasPrefix(prof["tags"].([]any)[0].(map[string]any)["API_KEY"].(string), "[REDACTED:api_key:") {
		t.Fatal("non-string value under a redacted key must be redacted")
	}
	if !strings.Contains(doc["note"].(string), "Bearer [REDACTED:bearer:") {
		t.Fatalf("bearer pattern: %v", doc["note"])
	}
	// Key order and number spelling are preserved.
	if !strings.HasPrefix(s, `{"user":{"name":"ann","Password":`) || !strings.HasSuffix(s, `"n":1.50}`) {
		t.Fatalf("layout not preserved: %s", s)
	}
}

func TestUnchangedJSONIsByteIdentical(t *testing.T) {
	r := newTestRedactor(t, "k1")
	in := []byte("{ \"a\" : [1, 2,\n 3], \"b\": \"<html>\" }")
	out, changed := r.Body("application/json", in)
	if changed || !bytes.Equal(out, in) {
		t.Fatalf("changed=%v out=%q", changed, out)
	}
	if &out[0] == &in[0] {
		t.Fatal("input slice returned")
	}
}

func TestTruncatedJSONFallsBackToLexicalKeys(t *testing.T) {
	r := newTestRedactor(t, "k1")
	in := []byte(`{"items":[{"id":1,"token":"abcdef123456","password": "half-captured-pa`)
	out, changed := r.Body("application/json", in)
	if !changed {
		t.Fatal("expected change")
	}
	s := string(out)
	if strings.Contains(s, "abcdef123456") || strings.Contains(s, "half-captured") {
		t.Fatalf("leak in truncated JSON: %s", s)
	}
}

func TestLiteralSecretsEverywhere(t *testing.T) {
	r := newTestRedactor(t, "k1")
	cases := map[string][]byte{
		"application/json":         []byte(`{"echo":"` + apiToken + `","nested":{"x":"pre-` + dbPass + `-post"}}`),
		"text/plain":               []byte("token=" + apiToken + " pw=" + dbPass),
		"application/octet-stream": append([]byte{0xff, 0x00, 0xfe}, []byte(apiToken)...),
		"text/event-stream":        []byte("event: delta\ndata: {\"t\":\"" + apiToken + "\"}\n\ndata: plain " + dbPass + "\n\n"),
	}
	for ct, in := range cases {
		out, changed := r.Body(ct, in)
		if !changed {
			t.Fatalf("%s: no change", ct)
		}
		if bytes.Contains(out, []byte(apiToken)) || bytes.Contains(out, []byte(dbPass)) {
			t.Fatalf("%s: leak: %q", ct, out)
		}
		if !tagRE.Match(out) {
			t.Fatalf("%s: no tag in %q", ct, out)
		}
	}
	if got := r.Text("connect failed for postgres://cal:" + dbPass + "@db"); strings.Contains(got, dbPass) {
		t.Fatalf("DSN password leaked in text: %s", got)
	}
}

// The HTTP target URL is secret-expanded, so a token it carries (here in
// the path, where no key rule would see it) must be a redaction literal.
func TestTargetURLSecretIsRedacted(t *testing.T) {
	const pathToken = "q8Zr2KfP0wLx7Tn4"
	e := testEnv()
	e.Spec.Target = spec.Target{HTTP: &spec.HTTPTarget{URL: "https://agent.test/hooks/${env:HOOK_TOKEN}/run"}}
	r, err := New(context.Background(), e, nil, lookup(map[string]string{"HOOK_TOKEN": pathToken, "CAL_TOKEN": apiToken, "CAL_DSN": "postgres://cal:" + dbPass + "@db.internal.test/cal"}), []byte("k1"))
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Text("POST https://agent.test/hooks/" + pathToken + "/run failed"); strings.Contains(got, pathToken) {
		t.Fatalf("target URL secret leaked: %s", got)
	}
}

func TestBinaryGetsLiteralsOnly(t *testing.T) {
	r := newTestRedactor(t, "k1")
	in := []byte{0xff, 0xfe, 'B', 'e', 'a', 'r', 'e', 'r', ' ', 'x', 'y', 'z', 0x00}
	out, changed := r.Body("application/octet-stream", in)
	if changed || !bytes.Equal(out, in) {
		t.Fatalf("patterns must not apply to binary content: %q", out)
	}
}

func TestFormAndQuery(t *testing.T) {
	r := newTestRedactor(t, "k1")
	enc := strings.ReplaceAll(apiToken, "_", "%5F")
	q := "grant_type=client_credentials&client_secret=abc%20def&x=" + enc + "&keep=1"
	out, changed := r.Body("application/x-www-form-urlencoded", []byte(q))
	if !changed {
		t.Fatal("expected change")
	}
	s := string(out)
	if strings.Contains(s, "abc%20def") || strings.Contains(s, enc) || strings.Contains(s, apiToken) {
		t.Fatalf("leak: %s", s)
	}
	if !strings.HasPrefix(s, "grant_type=client_credentials&client_secret=%5BREDACTED%3Aclient_secret%3A") || !strings.HasSuffix(s, "&keep=1") {
		t.Fatalf("unexpected form output: %s", s)
	}
}

func TestHeaders(t *testing.T) {
	r := newTestRedactor(t, "k1")
	h := http.Header{
		"Authorization":    {"Bearer abc"},
		"X-Calendar-Token": {apiToken},
		"Cookie":           {"a=1", "b=2"},
		"X-Trace":          {"carry " + apiToken},
		"Accept":           {"application/json"},
	}
	orig := h.Clone()
	out := r.Header(h)
	if !equalHeader(h, orig) {
		t.Fatal("input header mutated")
	}
	if !strings.HasPrefix(out.Get("Authorization"), "[REDACTED:authorization:") ||
		!strings.HasPrefix(out.Get("X-Calendar-Token"), "[REDACTED:x-calendar-token:") ||
		len(out["Cookie"]) != 2 || out.Get("Accept") != "application/json" ||
		strings.Contains(out.Get("X-Trace"), apiToken) {
		t.Fatalf("unexpected: %v", out)
	}
}

func equalHeader(a, b http.Header) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if strings.Join(v, "\x00") != strings.Join(b[k], "\x00") {
			return false
		}
	}
	return true
}

func TestTagsStableWithinRunAndDifferAcrossRuns(t *testing.T) {
	a1 := newTestRedactor(t, "run-key-a")
	a2 := newTestRedactor(t, "run-key-a")
	b := newTestRedactor(t, "run-key-b")
	in := []byte(`{"password":"same","other":{"password":"same"}}`)
	o1, _ := a1.Body("application/json", in)
	o2, _ := a2.Body("application/json", in)
	o3, _ := b.Body("application/json", in)
	if !bytes.Equal(o1, o2) {
		t.Fatalf("not deterministic within a run key:\n%s\n%s", o1, o2)
	}
	tags := tagRE.FindAll(o1, -1)
	if len(tags) != 2 || !bytes.Equal(tags[0], tags[1]) {
		t.Fatalf("equal values must correlate: %q", tags)
	}
	if bytes.Equal(o1, o3) {
		t.Fatal("tags must differ across run keys")
	}
	if a1.Tag("r", "x") == a1.Tag("r", "y") {
		t.Fatal("different values must differ")
	}
}

func TestRowsRedactedAndCopied(t *testing.T) {
	r := newTestRedactor(t, "k1")
	rows := []state.Row{{"id": int64(1), "api_key": "zzz", "meta": map[string]any{"note": apiToken, "list": []any{"Bearer qq"}}}}
	out := r.Rows(rows)
	if rows[0]["api_key"] != "zzz" || rows[0]["meta"].(map[string]any)["note"] != apiToken {
		t.Fatal("input rows mutated")
	}
	if !strings.HasPrefix(out[0]["api_key"].(string), "[REDACTED:api_key:") || out[0]["id"] != int64(1) {
		t.Fatalf("rows: %v", out)
	}
	meta := out[0]["meta"].(map[string]any)
	if strings.Contains(meta["note"].(string), apiToken) || strings.Contains(meta["list"].([]any)[0].(string), "qq") {
		t.Fatalf("nested row values: %v", meta)
	}
}

func TestOverlappingRulesSinglePass(t *testing.T) {
	r := newTestRedactor(t, "k1")
	// The literal contains text a pattern would also match; one tag, no
	// re-redaction of the tag.
	s := r.Text("auth Bearer " + apiToken + " end")
	if n := len(tagRE.FindAllString(s, -1)); n != 1 {
		t.Fatalf("want exactly one tag, got %d: %s", n, s)
	}
	if !strings.HasSuffix(s, " end") {
		t.Fatalf("surrounding text lost: %s", s)
	}
}

func TestPEMKey(t *testing.T) {
	r := newTestRedactor(t, "k1")
	pem := "-----BEGIN RSA PRIVATE KEY-----\nMIIBOgIBAAJBAK\n-----END RSA PRIVATE KEY-----"
	out := r.Text("key:\n" + pem + "\ntrailer")
	if strings.Contains(out, "MIIBOgIBAAJBAK") || !strings.Contains(out, "[REDACTED:pem-private-key:") {
		t.Fatalf("pem: %s", out)
	}
	if got := r.Text("id AKIAABCDEFGHIJKLMNOP x"); !strings.Contains(got, "[REDACTED:aws-access-key-id:") {
		t.Fatalf("aws: %s", got)
	}
}

func TestNewErrors(t *testing.T) {
	_, err := New(context.Background(), testEnv(), nil, lookup(map[string]string{"CAL_TOKEN": "x"}), []byte("k"))
	if !errs.Is(err, errs.KindConfig) || !strings.Contains(err.Error(), "CAL_DSN") {
		t.Fatalf("missing secret: %v", err)
	}
	env := testEnv()
	env.Spec.Redaction.Patterns = append(env.Spec.Redaction.Patterns, spec.RedactPattern{Name: "bad", Regex: "("})
	_, err = New(context.Background(), env, nil, lookup(map[string]string{"CAL_TOKEN": "x", "CAL_DSN": "y"}), []byte("k"))
	if !errs.Is(err, errs.KindInvalidSpec) {
		t.Fatalf("bad pattern: %v", err)
	}
	if _, err := New(context.Background(), nil, nil, nil, nil); err == nil {
		t.Fatal("empty run key accepted")
	}
}

func TestProjectRulesMerged(t *testing.T) {
	p := &spec.Project{Spec: spec.ProjectSpec{Redaction: spec.Redaction{JSONKeys: []string{"pin"}, Headers: []string{"X-Pin"}}}}
	r, err := New(context.Background(), nil, p, nil, []byte("k"))
	if err != nil {
		t.Fatal(err)
	}
	out, _ := r.Body("", []byte(`{"PIN":"1234"}`))
	if strings.Contains(string(out), "1234") {
		t.Fatalf("project json key: %s", out)
	}
	if strings.Contains(r.Header(http.Header{"X-Pin": {"1234"}}).Get("X-Pin"), "1234") {
		t.Fatal("project header not redacted")
	}
}

// Property: no literal secret survives any body, whatever surrounds it and
// whatever content type is claimed, and the input is never mutated.
func TestPropertyLiteralNeverSurvives(t *testing.T) {
	r := newTestRedactor(t, "prop")
	cts := []string{"application/json", "text/plain", "application/octet-stream", "", "text/event-stream", "application/x-www-form-urlencoded"}
	rapid.Check(t, func(t *rapid.T) {
		prefix := rapid.String().Draw(t, "prefix")
		suffix := rapid.String().Draw(t, "suffix")
		sec := rapid.SampledFrom([]string{apiToken, dbPass}).Draw(t, "secret")
		ct := rapid.SampledFrom(cts).Draw(t, "ct")
		in := []byte(prefix + sec + suffix)
		orig := append([]byte(nil), in...)
		out, _ := r.Body(ct, in)
		if !bytes.Equal(in, orig) {
			t.Fatal("input mutated")
		}
		if bytes.Contains(out, []byte(sec)) {
			t.Fatalf("secret survived (%s): %q", ct, out)
		}
	})
}

var _ journal.Redactor = (*Redactor)(nil)
