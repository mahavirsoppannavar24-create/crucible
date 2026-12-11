package spec

// Project is the optional crucible.yaml at the root of a repository. It sets
// defaults; command-line flags and CRUCIBLE_* environment variables override
// it.
type Project struct {
	APIVersion string      `json:"apiVersion"`
	Kind       string      `json:"kind"`
	Metadata   Metadata    `json:"metadata"`
	Spec       ProjectSpec `json:"spec"`

	Source *Source `json:"-"`
}

// ProjectSpec is the body of a Project.
type ProjectSpec struct {
	// Scenarios lists scenario files, directories or globs relative to the
	// project file.
	Scenarios []string `json:"scenarios,omitempty"`
	// Environments is the directory holding environment files; an
	// environment named N is read from <dir>/N.yaml.
	Environments       string `json:"environments,omitempty"`
	DefaultEnvironment string `json:"defaultEnvironment,omitempty"`
	// RunDir is where local runs are written (default .crucible/runs).
	RunDir     string     `json:"runDir,omitempty"`
	Defaults   Defaults   `json:"defaults,omitempty"`
	Statistics Statistics `json:"statistics,omitempty"`
	Guard      GuardSpec  `json:"guard,omitempty"`
	Redaction  Redaction  `json:"redaction,omitempty"`
	Reports    Reports    `json:"reports,omitempty"`
	// Coordinator configures distributed mode clients. The token is read
	// from CRUCIBLE_COORDINATOR_TOKEN, never from this file.
	Coordinator *CoordinatorRef `json:"coordinator,omitempty"`
}

// Defaults apply to every scenario that does not set the field.
type Defaults struct {
	Trials Trials `json:"trials,omitempty"`
}

// Statistics configures intervals and regression testing.
type Statistics struct {
	// Confidence for reported intervals (default 0.95).
	Confidence float64 `json:"confidence,omitempty"`
	// Interval: wilson (default) or clopper-pearson.
	Interval string        `json:"interval,omitempty"`
	Compare  CompareConfig `json:"compare,omitempty"`
	// PassK lists k values for which pass^k (probability that k independent
	// trials all pass) is estimated (default [1]).
	PassK []int `json:"passK,omitempty"`
}

// CompareConfig configures baseline/candidate regression detection.
type CompareConfig struct {
	// Test: barnard (default) or fisher; both one-sided exact tests.
	Test string `json:"test,omitempty"`
	// Alpha is the per-scenario significance level used when FDR is 0.
	Alpha float64 `json:"alpha,omitempty"`
	// FDR is the Benjamini-Hochberg false discovery rate across scenarios
	// (default 0.05).
	FDR float64 `json:"fdr,omitempty"`
}

// Reports configures report outputs.
type Reports struct {
	// Formats: json, junit, markdown (default all three).
	Formats []string `json:"formats,omitempty"`
}

// CoordinatorRef locates a coordinator for `crucible run --distributed`.
type CoordinatorRef struct {
	URL string `json:"url"`
}
