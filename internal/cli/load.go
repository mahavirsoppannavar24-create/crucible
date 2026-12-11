package cli

import (
	"errors"
	"fmt"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/validate"
)

// loaded is a fully validated set of documents ready to run.
type loaded struct {
	env       *spec.Environment
	scenarios []*spec.Scenario
	// project is the project file, nil when none was found. The defaulted
	// project in settings applies either way.
	project  *spec.Project
	bundle   *spec.Bundle
	warnings spec.Diagnostics
}

// collectDiagnostics appends the diagnostics carried by err and reports
// whether err was a specification error. Other errors are returned as is.
func collectDiagnostics(err error, into *spec.Diagnostics) error {
	var ds spec.Diagnostics
	if errors.As(err, &ds) {
		*into = append(*into, ds...)
		return nil
	}
	return err
}

// loadSpecs loads the environment and scenarios for a run, applies
// structural and semantic validation, and builds the bundle. Every file is
// loaded before reporting, so one invocation shows every problem.
func (a *app) loadSpecs(envArg string, args []string) (*loaded, error) {
	s := a.settings
	envPath, err := s.EnvironmentPath(envArg)
	if err != nil {
		return nil, err
	}
	paths, err := s.ScenarioPaths(args)
	if err != nil {
		return nil, err
	}
	var diags spec.Diagnostics
	env, err := spec.LoadEnvironmentFile(envPath)
	if err != nil {
		if err := collectDiagnostics(err, &diags); err != nil {
			return nil, err
		}
	}
	var scenarios []*spec.Scenario
	for _, p := range paths {
		sc, err := spec.LoadScenarioFile(p, s.Project)
		if err != nil {
			if err := collectDiagnostics(err, &diags); err != nil {
				return nil, err
			}
			continue
		}
		scenarios = append(scenarios, sc)
	}
	if diags.HasErrors() {
		diags.Sort()
		return nil, diags.Err()
	}
	semantic := validate.Check(env, scenarios, s.Project)
	if semantic.HasErrors() {
		return nil, semantic.Err()
	}
	l := &loaded{env: env, scenarios: scenarios, warnings: semantic}
	if s.ProjectFile != "" {
		l.project = s.Project
	}
	l.bundle, err = spec.NewBundle(env, scenarios, l.project)
	if err != nil {
		return nil, err
	}
	return l, nil
}

// printWarnings prints non-error diagnostics to stderr.
func (a *app) printWarnings(ds spec.Diagnostics) {
	for _, d := range ds {
		if d.Level != spec.LevelError {
			fmt.Fprintln(a.io.Stderr, a.relDiag(d).String())
		}
	}
}

func usageErr(format string, args ...any) error {
	return errs.Newf(errs.KindUsage, "cli", format, args...)
}
