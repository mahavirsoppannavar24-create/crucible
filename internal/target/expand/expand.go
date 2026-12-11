// Package expand resolves the two kinds of ${...} reference that
// specification strings may contain, templates (${namespace.name}, see
// internal/tmpl) and secret references (${env:NAME}, ${file:PATH}, see
// internal/secret), in a single pass over the text as written.
//
// The rule it enforces is the one redaction depends on: a secret is resolved
// only where an environment author wrote the reference, in a field the
// redactor scans for references (upstream headers, database DSNs, the http
// target's url and headers, subprocess target environment, plugin
// environment). The redactor learns the
// resolved values from exactly those fields, so a value resolved anywhere
// else would be sent, captured and journaled in clear.
//
// Two consequences follow, and both are errors rather than silent
// pass-through:
//
//   - Portable fields (everything a scenario document carries: probe and step
//     paths, queries, headers, bodies, SQL arguments, plugin configuration)
//     never resolve secrets. Scenarios are shared between teams and machines;
//     resolving ${file:...} in one would let a scenario read any file on the
//     executing machine.
//   - A template is substituted as data: its value is never scanned for
//     secret references. Expanding templates first and secrets second, as a
//     two-step pipeline would, lets a scenario variable such as
//     `token: ${env:DEPLOY_KEY}` reach a secret through a target header that
//     says `${vars.token}`, and the redactor would never see it. A template
//     value that carries a secret reference is reported instead.
package expand

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/tmpl"
)

// token matches the escape "$${" and every ${...} reference. The escape is
// matched first at its position, so "$${env:X}" is a literal, not a secret.
var token = regexp.MustCompile(`\$\$\{|\$\{[^}]*\}`)

// secretRef matches a whole token that is a secret reference, with the same
// syntax internal/secret accepts.
var secretRef = regexp.MustCompile(`^\$\{(env|file):([^}]+)\}$`)

const portableHint = "scenario documents are portable and cannot read secrets; put the credential in the environment file " +
	"(upstream headers are sent with every probe and step request to that upstream), where it is resolved on the executing machine and redacted"

// Credential expands a field that may carry secrets: secret references
// written in s are resolved with p, templates are substituted with vars, and
// substituted values are not rescanned. A template whose value carries a
// secret reference is an errs.KindInvalidSpec error, as is an invalid
// template; resolution errors are returned as p reports them (a missing
// variable is errs.KindConfig and names it).
func Credential(ctx context.Context, p secret.Provider, s string, vars tmpl.Vars) (string, error) {
	return scan(s, vars, func(scheme, name string) (string, error) {
		return p.Resolve(ctx, scheme, name)
	})
}

// CredentialMap applies Credential to every value of m. The error names the
// key, never a resolved value.
func CredentialMap(ctx context.Context, p secret.Provider, m map[string]string, vars tmpl.Vars) (map[string]string, error) {
	if len(m) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		e, err := Credential(ctx, p, v, vars)
		if err != nil {
			return nil, prefix(k, err)
		}
		out[k] = e
	}
	return out, nil
}

// Portable expands a field of a scenario document: templates only. A secret
// reference, written in s or carried by a template value, is an
// errs.KindInvalidSpec error.
func Portable(s string, vars tmpl.Vars) (string, error) {
	return scan(s, vars, func(scheme, name string) (string, error) {
		return "", errs.Newf(errs.KindInvalidSpec, "expand", "secret reference ${%s:%s} in a scenario value", scheme, name).WithHint(portableHint)
	})
}

// PortableMap applies Portable to every value of m.
func PortableMap(m map[string]string, vars tmpl.Vars) (map[string]string, error) {
	if len(m) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		e, err := Portable(v, vars)
		if err != nil {
			return nil, prefix(k, err)
		}
		out[k] = e
	}
	return out, nil
}

// PortableAny applies Portable to the string leaves of decoded YAML/JSON.
// Map keys are not expanded.
func PortableAny(v any, vars tmpl.Vars) (any, error) {
	switch x := v.(type) {
	case string:
		return Portable(x, vars)
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			ev, err := PortableAny(e, vars)
			if err != nil {
				return nil, prefix(k, err)
			}
			out[k] = ev
		}
		return out, nil
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			ev, err := PortableAny(e, vars)
			if err != nil {
				return nil, prefix(fmt.Sprintf("[%d]", i), err)
			}
			out[i] = ev
		}
		return out, nil
	default:
		return v, nil
	}
}

func scan(s string, vars tmpl.Vars, resolve func(scheme, name string) (string, error)) (string, error) {
	if !strings.Contains(s, "${") {
		return s, nil
	}
	var b strings.Builder
	last := 0
	for _, loc := range token.FindAllStringIndex(s, -1) {
		b.WriteString(s[last:loc[0]])
		last = loc[1]
		tok := s[loc[0]:loc[1]]
		switch {
		case tok == "$${":
			b.WriteString("${")
		case secretRef.MatchString(tok):
			m := secretRef.FindStringSubmatch(tok)
			v, err := resolve(m[1], m[2])
			if err != nil {
				return "", err
			}
			b.WriteString(v)
		default:
			v, err := tmpl.Expand(tok, vars)
			if err != nil {
				return "", &errs.Error{Kind: errs.KindInvalidSpec, Op: "expand", Msg: "invalid template", Err: err}
			}
			if secret.HasRef(v) {
				return "", errs.Newf(errs.KindInvalidSpec, "expand", "template %s expands to a value that contains a secret reference", tok).
					WithHint("secret references are resolved only where they are written in the environment file's credential fields " +
						"(upstream headers, database dsn, target url, headers and env, plugin env); write the ${env:NAME} reference there instead of in a variable")
			}
			b.WriteString(v)
		}
	}
	b.WriteString(s[last:])
	return b.String(), nil
}

// prefix names the map key or list index of a failing value while keeping
// the error's kind and hint.
func prefix(where string, err error) error {
	if e, ok := err.(*errs.Error); ok {
		c := *e
		if c.Msg == "" {
			c.Msg = where
		} else {
			c.Msg = where + ": " + c.Msg
		}
		return &c
	}
	return fmt.Errorf("%s: %w", where, err)
}
