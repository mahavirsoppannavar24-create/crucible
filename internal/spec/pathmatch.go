package spec

import (
	"fmt"
	"regexp"
	"strings"
)

// PathMatcher matches request paths against an operation or fault pattern.
type PathMatcher func(path string) bool

// CompilePathPattern compiles a path pattern:
//
//   - "" matches every path;
//   - "~<re>" is a regular expression matched against the whole path
//     (implicitly anchored);
//   - a pattern containing '*' is a glob where '*' matches within one
//     segment and '**' matches any number of segments (including none);
//   - anything else must equal the path exactly.
//
// Paths are compared without the query string and without the upstream's
// base path.
func CompilePathPattern(p string) (PathMatcher, error) {
	switch {
	case p == "":
		return func(string) bool { return true }, nil
	case strings.HasPrefix(p, "~"):
		re, err := regexp.Compile(`^(?:` + p[1:] + `)$`)
		if err != nil {
			return nil, fmt.Errorf("invalid path regular expression %q: %w", p[1:], err)
		}
		return re.MatchString, nil
	case strings.Contains(p, "*"):
		re, err := regexp.Compile(globToRegexp(p))
		if err != nil {
			return nil, fmt.Errorf("invalid path glob %q: %w", p, err)
		}
		return re.MatchString, nil
	default:
		return func(s string) bool { return s == p }, nil
	}
}

func globToRegexp(glob string) string {
	var b strings.Builder
	b.WriteString("^")
	for i := 0; i < len(glob); i++ {
		c := glob[i]
		switch {
		case c == '*' && i+1 < len(glob) && glob[i+1] == '*':
			i++
			// "/**/" also matches a single "/" so that /a/**/b matches /a/b.
			if i+1 < len(glob) && glob[i+1] == '/' && b.Len() > 1 && strings.HasSuffix(b.String(), "/") {
				i++
				b.WriteString("(?:.*/)?")
			} else {
				b.WriteString(".*")
			}
		case c == '*':
			b.WriteString("[^/]*")
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString("$")
	return b.String()
}

// OperationMatcher classifies requests by the scenario's operations. The
// first operation in declaration order whose upstream, method and path
// pattern match wins. The proxy (for fault matching) and the trace (for
// evaluation) both classify through it, so they always agree.
type OperationMatcher struct {
	ops   []*Operation
	paths []PathMatcher
}

// NewOperationMatcher compiles the operations' path patterns.
func NewOperationMatcher(ops []Operation) (*OperationMatcher, error) {
	m := &OperationMatcher{}
	for i := range ops {
		pm, err := CompilePathPattern(ops[i].Path)
		if err != nil {
			return nil, fmt.Errorf("operation %s: %w", ops[i].Name, err)
		}
		m.ops = append(m.ops, &ops[i])
		m.paths = append(m.paths, pm)
	}
	return m, nil
}

// Match returns the operation for a request, or nil. path excludes the
// query string and the upstream's base path.
func (m *OperationMatcher) Match(upstream, method, path string) *Operation {
	for i, op := range m.ops {
		if op.Upstream == upstream && strings.EqualFold(op.Method, method) && m.paths[i](path) {
			return op
		}
	}
	return nil
}

// DefaultIdempotent reports whether an HTTP method is idempotent by
// RFC 9110 semantics.
func DefaultIdempotent(method string) bool {
	switch strings.ToUpper(method) {
	case "GET", "HEAD", "OPTIONS", "PUT", "DELETE", "TRACE":
		return true
	}
	return false
}

// DefaultEffect classifies a method when no operation matches.
func DefaultEffect(method string) Effect {
	switch strings.ToUpper(method) {
	case "GET", "HEAD", "OPTIONS", "TRACE":
		return EffectRead
	case "POST":
		return EffectCreate
	case "PUT", "PATCH":
		return EffectUpdate
	case "DELETE":
		return EffectDelete
	}
	return EffectAction
}
