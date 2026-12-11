package spec

import (
	"fmt"
	"sort"
	"strings"

	"github.com/crucible-verify/crucible/internal/errs"
)

// Diagnostic levels.
const (
	LevelError   = "error"
	LevelWarning = "warning"
)

// Diagnostic is one positioned validation message.
type Diagnostic struct {
	File  string `json:"file"`
	Line  int    `json:"line,omitempty"`
	Col   int    `json:"col,omitempty"`
	Path  string `json:"path,omitempty"` // YAML path, e.g. $.spec.faults[0].action.type
	Level string `json:"level"`
	Msg   string `json:"message"`
	Hint  string `json:"hint,omitempty"`
}

func (d Diagnostic) String() string {
	var b strings.Builder
	b.WriteString(d.File)
	if d.Line > 0 {
		fmt.Fprintf(&b, ":%d:%d", d.Line, d.Col)
	}
	fmt.Fprintf(&b, ": %s: ", d.Level)
	if d.Path != "" && !strings.Contains(d.Msg, "\n") {
		fmt.Fprintf(&b, "%s: ", d.Path)
	}
	b.WriteString(d.Msg)
	if d.Hint != "" {
		b.WriteString(" (hint: ")
		b.WriteString(d.Hint)
		b.WriteString(")")
	}
	return b.String()
}

// Diagnostics is an ordered list of diagnostics that implements error.
type Diagnostics []Diagnostic

func (ds Diagnostics) Error() string {
	lines := make([]string, len(ds))
	for i, d := range ds {
		lines[i] = d.String()
	}
	return strings.Join(lines, "\n")
}

// HasErrors reports whether any diagnostic is an error.
func (ds Diagnostics) HasErrors() bool {
	for _, d := range ds {
		if d.Level == LevelError {
			return true
		}
	}
	return false
}

// Sort orders diagnostics by file, line, column.
func (ds Diagnostics) Sort() {
	sort.SliceStable(ds, func(i, j int) bool {
		a, b := ds[i], ds[j]
		if a.File != b.File {
			return a.File < b.File
		}
		if a.Line != b.Line {
			return a.Line < b.Line
		}
		return a.Col < b.Col
	})
}

// Err returns nil when there are no errors, otherwise an *errs.Error of kind
// KindInvalidSpec wrapping the diagnostics (retrievable with errors.As).
func (ds Diagnostics) Err() error {
	if !ds.HasErrors() {
		return nil
	}
	return &errs.Error{Kind: errs.KindInvalidSpec, Op: "spec", Msg: "invalid specification", Err: ds}
}

// collector accumulates diagnostics for one source.
type collector struct {
	src *Source
	ds  Diagnostics
}

func (c *collector) errorf(path, hint, format string, args ...any) {
	c.add(LevelError, path, hint, fmt.Sprintf(format, args...))
}

func (c *collector) warnf(path, hint, format string, args ...any) {
	c.add(LevelWarning, path, hint, fmt.Sprintf(format, args...))
}

func (c *collector) add(level, path, hint, msg string) {
	d := Diagnostic{Level: level, Path: path, Msg: msg, Hint: hint}
	if c.src != nil {
		d.File = c.src.Path
		d.Line, d.Col = c.src.Locate(path)
	}
	c.ds = append(c.ds, d)
}
