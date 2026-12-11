// Package secret resolves secret references in specification fields that
// are allowed to carry credentials: upstream headers, database DSNs, target
// and plugin environment values, and target headers.
//
// Reference syntax: ${env:NAME} reads an environment variable; ${file:PATH}
// reads a file (trailing newline trimmed), for mounted secrets. Resolved
// values are never journaled, logged, or written to run bundles; bundles
// keep the unresolved references and each process resolves them locally.
package secret

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"strings"

	"github.com/crucible-verify/crucible/internal/errs"
)

// Provider resolves one reference.
type Provider interface {
	Resolve(ctx context.Context, scheme, name string) (string, error)
}

// refPattern matches ${env:NAME} and ${file:/path}.
var refPattern = regexp.MustCompile(`\$\{(env|file):([^}]+)\}`)

// HasRef reports whether s contains a secret reference.
func HasRef(s string) bool { return refPattern.MatchString(s) }

// Expand replaces every reference in s using p. A missing value is a
// KindConfig error naming the reference, never an empty substitution.
func Expand(ctx context.Context, p Provider, s string) (string, error) {
	var firstErr error
	out := refPattern.ReplaceAllStringFunc(s, func(m string) string {
		if firstErr != nil {
			return ""
		}
		sub := refPattern.FindStringSubmatch(m)
		v, err := p.Resolve(ctx, sub[1], sub[2])
		if err != nil {
			firstErr = err
			return ""
		}
		return v
	})
	if firstErr != nil {
		return "", firstErr
	}
	return out, nil
}

// ExpandMap expands every value of m into a new map.
func ExpandMap(ctx context.Context, p Provider, m map[string]string) (map[string]string, error) {
	out := make(map[string]string, len(m))
	for k, v := range m {
		ev, err := Expand(ctx, p, v)
		if err != nil {
			return nil, err
		}
		out[k] = ev
	}
	return out, nil
}

// Env resolves ${env:NAME} from a lookup function and ${file:PATH} from the
// filesystem.
type Env struct {
	// Lookup defaults to os.LookupEnv.
	Lookup func(string) (string, bool)
}

// Resolve implements Provider.
func (e Env) Resolve(_ context.Context, scheme, name string) (string, error) {
	switch scheme {
	case "env":
		lookup := e.Lookup
		if lookup == nil {
			lookup = os.LookupEnv
		}
		v, ok := lookup(name)
		if !ok || v == "" {
			return "", errs.Newf(errs.KindConfig, "secret.resolve", "environment variable %s is not set", name).
				WithHint("export " + name + " before running, or change the reference in the environment file")
		}
		return v, nil
	case "file":
		b, err := os.ReadFile(name)
		if err != nil {
			return "", (&errs.Error{Kind: errs.KindConfig, Op: "secret.resolve", Msg: fmt.Sprintf("cannot read secret file %s", name), Err: err})
		}
		return strings.TrimRight(string(b), "\r\n"), nil
	}
	return "", errs.Newf(errs.KindConfig, "secret.resolve", "unknown secret scheme %q", scheme)
}
