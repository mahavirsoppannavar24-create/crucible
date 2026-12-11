// Package tmpl expands ${namespace.name} templates in scenario strings.
//
// Namespaces available to scenario templates:
//
//	run.id run.seed run.label
//	scenario.name
//	trial.index trial.key trial.seed trial.uid
//	session.key session.name session.replica   (session inputs only)
//	vars.NAME          scenario vars
//	environment.NAME   environment vars
//
// trial.uid is a 12-hex-digit identifier derived from the trial seed: it is
// unique per trial, stable across attempts of the same trial, and identical
// when a run is replayed with the same seed, which makes it the right value
// for namespacing test data in systems of record.
//
// Secret references (${env:NAME}, ${file:PATH}) are not templates; they are
// left untouched here and resolved by internal/secret only in fields that
// accept secrets. "$${" produces a literal "${".
package tmpl

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Vars is a two-level namespace: Vars["trial"]["index"].
type Vars map[string]map[string]string

// Clone returns a deep copy.
func (v Vars) Clone() Vars {
	out := make(Vars, len(v))
	for ns, m := range v {
		c := make(map[string]string, len(m))
		for k, x := range m {
			c[k] = x
		}
		out[ns] = c
	}
	return out
}

// Set assigns ns.name.
func (v Vars) Set(ns, name, value string) {
	if v[ns] == nil {
		v[ns] = map[string]string{}
	}
	v[ns][name] = value
}

var ref = regexp.MustCompile(`\$\$\{|\$\{([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\}|\$\{[^}]*\}`)

// Expand replaces templates in s. Unknown namespaces or names are errors
// listing what is available; secret references pass through unchanged.
func Expand(s string, vars Vars) (string, error) {
	if !strings.Contains(s, "${") {
		return s, nil
	}
	var firstErr error
	out := ref.ReplaceAllStringFunc(s, func(m string) string {
		if m == "$${" {
			return "${"
		}
		sub := ref.FindStringSubmatch(m)
		if sub[1] == "" {
			inner := m[2 : len(m)-1]
			if strings.HasPrefix(inner, "env:") || strings.HasPrefix(inner, "file:") {
				return m
			}
			if firstErr == nil {
				firstErr = fmt.Errorf("invalid template %s: use ${namespace.name}", m)
			}
			return m
		}
		ns, name := sub[1], sub[2]
		m2, ok := vars[ns]
		if !ok {
			if firstErr == nil {
				firstErr = fmt.Errorf("unknown template namespace %q in %s (available: %s)", ns, m, strings.Join(keys(vars), ", "))
			}
			return m
		}
		val, ok := m2[name]
		if !ok {
			if firstErr == nil {
				firstErr = fmt.Errorf("unknown template variable %s.%s (available: %s)", ns, name, strings.Join(keys(m2), ", "))
			}
			return m
		}
		return val
	})
	if firstErr != nil {
		return "", firstErr
	}
	return out, nil
}

// ExpandAny walks maps and slices produced by YAML/JSON decoding and expands
// every string leaf. Map keys are not expanded.
func ExpandAny(v any, vars Vars) (any, error) {
	switch x := v.(type) {
	case string:
		return Expand(x, vars)
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			ev, err := ExpandAny(e, vars)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", k, err)
			}
			out[k] = ev
		}
		return out, nil
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			ev, err := ExpandAny(e, vars)
			if err != nil {
				return nil, fmt.Errorf("[%d]: %w", i, err)
			}
			out[i] = ev
		}
		return out, nil
	default:
		return v, nil
	}
}

// ExpandMap expands every value of m.
func ExpandMap(m map[string]string, vars Vars) (map[string]string, error) {
	out := make(map[string]string, len(m))
	for k, v := range m {
		ev, err := Expand(v, vars)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", k, err)
		}
		out[k] = ev
	}
	return out, nil
}

// ResolveScenarioVars expands scenario vars against the other namespaces
// (vars may not reference other vars, which keeps resolution order-free)
// and stores them under "vars".
func ResolveScenarioVars(base Vars, scenarioVars map[string]string) (Vars, error) {
	out := base.Clone()
	delete(out, "vars")
	resolved := map[string]string{}
	names := make([]string, 0, len(scenarioVars))
	for k := range scenarioVars {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		v, err := Expand(scenarioVars[k], out)
		if err != nil {
			return nil, fmt.Errorf("vars.%s: %w", k, err)
		}
		resolved[k] = v
	}
	out["vars"] = resolved
	return out, nil
}

// Itoa is a convenience for building Vars.
func Itoa(i int) string { return strconv.Itoa(i) }

func keys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}
