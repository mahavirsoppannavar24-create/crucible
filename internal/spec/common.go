// Package spec defines the declarative specification documents (Scenario,
// Environment, Project), loads them strictly from YAML with positioned
// diagnostics, applies defaults, performs structural validation, and
// generates the published JSON Schema.
//
// Structural validation here guarantees the invariants every other package
// relies on (exactly one variant of each one-of block is set, enums are
// valid, durations parse, names are well formed). Cross-document semantic
// validation (references between scenario and environment, CEL compilation,
// guard checks) lives in internal/validate.
package spec

import (
	"fmt"
	"time"

	"github.com/invopop/jsonschema"
)

// APIVersion is the only accepted document version.
const APIVersion = "crucible/v1alpha1"

// Document kinds.
const (
	KindScenario    = "Scenario"
	KindEnvironment = "Environment"
	KindProject     = "Project"
)

// Metadata is common to all documents.
type Metadata struct {
	// Name identifies the document. Scenario names are part of trial keys
	// and journal paths.
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
}

// Duration is a Go duration string such as "250ms", "30s" or "2m".
//
// It is kept as a string through decoding so that a malformed value is
// reported by structural validation with its YAML position rather than as an
// unpositioned decode error. Validation guarantees that every Duration in a
// loaded document parses.
type Duration string

// Std returns the parsed duration, or 0 when empty or invalid (validation
// rejects invalid values before any consumer sees them).
func (d Duration) Std() time.Duration {
	if d == "" {
		return 0
	}
	v, err := time.ParseDuration(string(d))
	if err != nil {
		return 0
	}
	return v
}

// Or returns the parsed duration, or def when the field is empty.
func (d Duration) Or(def time.Duration) time.Duration {
	if d == "" {
		return def
	}
	return d.Std()
}

func (d Duration) check() error {
	if d == "" {
		return nil
	}
	v, err := time.ParseDuration(string(d))
	if err != nil {
		return fmt.Errorf("%q is not a duration (examples: 250ms, 30s, 2m)", string(d))
	}
	if v < 0 {
		return fmt.Errorf("duration %q must not be negative", string(d))
	}
	return nil
}

// JSONSchema implements jsonschema.Schema customisation.
func (Duration) JSONSchema() *jsonschema.Schema {
	return &jsonschema.Schema{
		Type:        "string",
		Pattern:     `^([0-9]+(\.[0-9]+)?(ns|us|µs|ms|s|m|h))+$`,
		Description: "Go duration string, e.g. 250ms, 30s, 2m",
	}
}

func enumSchema(desc string, values ...string) *jsonschema.Schema {
	s := &jsonschema.Schema{Type: "string", Description: desc}
	for _, v := range values {
		s.Enum = append(s.Enum, v)
	}
	return s
}

// Designation classifies the environment a system of record belongs to.
// Interposition and fault injection are permitted only for non-production
// designations; see internal/guard.
type Designation string

const (
	DesignationDevelopment   Designation = "development"
	DesignationTest          Designation = "test"
	DesignationStaging       Designation = "staging"
	DesignationSandbox       Designation = "sandbox"
	DesignationModelProvider Designation = "model-provider"
	// DesignationProduction is accepted by the parser only so that the guard
	// can refuse it with a precise message.
	DesignationProduction Designation = "production"
)

var designations = []string{"development", "test", "staging", "sandbox", "model-provider", "production"}

func (d Designation) valid() bool { return contains(designations, string(d)) }

// JSONSchema implements jsonschema customisation.
func (Designation) JSONSchema() *jsonschema.Schema {
	return enumSchema("Environment designation. Only non-production designations permit interposition; model-provider is valid only for kind=llm upstreams.", designations...)
}

// Phase names when a probe snapshot is taken.
type Phase string

const (
	PhaseBefore Phase = "before"
	PhaseAfter  Phase = "after"
)

func (p Phase) valid() bool { return p == PhaseBefore || p == PhaseAfter }

// JSONSchema implements jsonschema customisation.
func (Phase) JSONSchema() *jsonschema.Schema {
	return enumSchema("Probe phase", "before", "after")
}

// Severity of an assertion or analyzer finding.
type Severity string

const (
	SeverityError   Severity = "error"
	SeverityWarning Severity = "warning"
	SeverityOff     Severity = "off"
)

func (s Severity) valid() bool { return s == SeverityError || s == SeverityWarning || s == SeverityOff }

// JSONSchema implements jsonschema customisation.
func (Severity) JSONSchema() *jsonschema.Schema {
	return enumSchema("error fails the trial, warning is reported only, off disables", "error", "warning", "off")
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
