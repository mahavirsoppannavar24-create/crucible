package expand

import (
	"context"
	"strings"
	"testing"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/tmpl"
)

var provider = secret.Env{Lookup: func(n string) (string, bool) {
	switch n {
	case "TOKEN":
		return "tok-s3cret", true
	case "TRICKY":
		// A secret whose value looks like a template must stay literal.
		return "p${vars.x}w", true
	}
	return "", false
}}

var vars = tmpl.Vars{
	"vars":        {"x": "plain", "smuggled": "${env:TOKEN}", "file": "a ${file:/etc/hostname} b"},
	"environment": {"region": "eu", "token": "${env:TOKEN}"},
}

func TestCredential(t *testing.T) {
	ctx := context.Background()
	for in, want := range map[string]string{
		"":                                   "",
		"no references":                      "no references",
		"Bearer ${env:TOKEN}":                "Bearer tok-s3cret",
		"${env:TOKEN}/${environment.region}": "tok-s3cret/eu",
		"${env:TRICKY}":                      "p${vars.x}w",
		"$${env:TOKEN} ${vars.x}":            "${env:TOKEN} plain",
		"$${vars.x}":                         "${vars.x}",
		"$$$${env:TOKEN}":                    "$$${env:TOKEN}", // only the last "$${" escapes; nothing is resolved
	} {
		got, err := Credential(ctx, provider, in, vars)
		if err != nil || got != want {
			t.Errorf("Credential(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
}

func TestTemplateValuesAreNeverResolvedAsSecrets(t *testing.T) {
	ctx := context.Background()
	for _, in := range []string{"${vars.smuggled}", "Bearer ${environment.token}", "${vars.file}"} {
		got, err := Credential(ctx, provider, in, vars)
		if errs.KindOf(err) != errs.KindInvalidSpec || got != "" {
			t.Fatalf("Credential(%q) = %q, %v; want an invalid-spec error", in, got, err)
		}
		if strings.Contains(err.Error(), "tok-s3cret") || !strings.Contains(err.Error(), "secret reference") {
			t.Fatalf("error = %v", err)
		}
	}
}

func TestCredentialErrors(t *testing.T) {
	ctx := context.Background()
	_, err := CredentialMap(ctx, provider, map[string]string{"X-Key": "${env:MISSING}"}, vars)
	if errs.KindOf(err) != errs.KindConfig || !strings.Contains(err.Error(), "X-Key") || !strings.Contains(err.Error(), "MISSING") {
		t.Fatalf("missing secret: %v", err)
	}
	_, err = CredentialMap(ctx, provider, map[string]string{"A": "${nope.x}"}, vars)
	if errs.KindOf(err) != errs.KindInvalidSpec || !strings.Contains(err.Error(), "A: ") {
		t.Fatalf("unknown namespace: %v", err)
	}
	if m, err := CredentialMap(ctx, provider, nil, vars); m != nil || err != nil {
		t.Fatalf("empty map = %v, %v", m, err)
	}
}

func TestPortable(t *testing.T) {
	got, err := PortableAny(map[string]any{"a": []any{"${vars.x}", 3, "$${env:TOKEN}"}}, vars)
	if err != nil {
		t.Fatal(err)
	}
	if l := got.(map[string]any)["a"].([]any); l[0] != "plain" || l[1] != 3 || l[2] != "${env:TOKEN}" {
		t.Fatalf("PortableAny = %v", got)
	}
	for _, in := range []any{
		"/reset/${env:TOKEN}",
		"${file:/etc/passwd}",
		"${vars.smuggled}",
		map[string]any{"k": []any{"x", "${env:TOKEN}"}},
	} {
		_, err := PortableAny(in, vars)
		if errs.KindOf(err) != errs.KindInvalidSpec || !strings.Contains(err.Error(), "secret reference") {
			t.Fatalf("PortableAny(%v) = %v", in, err)
		}
		var e *errs.Error
		if !asErr(err, &e) || e.Hint == "" {
			t.Fatalf("no hint: %#v", err)
		}
	}
	_, err = PortableMap(map[string]string{"q": "${env:TOKEN}"}, vars)
	if err == nil || !strings.HasPrefix(err.(*errs.Error).Msg, "q: ") {
		t.Fatalf("PortableMap error does not name the key: %v", err)
	}
}

func asErr(err error, target **errs.Error) bool {
	e, ok := err.(*errs.Error)
	if ok {
		*target = e
	}
	return ok
}
