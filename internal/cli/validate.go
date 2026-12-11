package cli

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/validate"
)

type validateFlags struct {
	env    string
	format string
}

func (a *app) validateCommand() *cobra.Command {
	var f validateFlags
	cmd := &cobra.Command{
		Use:   "validate [paths...]",
		Short: "Validate scenario, environment and project files",
		Long: `Validate checks documents structurally (unknown fields, types, enums,
durations, one-of blocks) and semantically: CEL expressions compile in their
context, scenario references resolve against the environment (upstreams,
databases, plugins), operations referenced by faults and compensatedBy exist,
and applicability warnings. Diagnostics are printed as file:line:col.

Paths may be scenario, environment or project files, directories or globs
(default: the project's scenarios). The environment is --env, an environment
file among the paths, or the project's default environment; without one,
checks that need it are skipped. Exit 2 when any error is found.`,
		RunE: func(cmd *cobra.Command, args []string) error { return a.validate(f, args) },
	}
	cmd.Flags().StringVarP(&f.env, "env", "e", "", "environment name or file to validate the scenarios against")
	cmd.Flags().StringVar(&f.format, "format", "text", "output format: text or json")
	return cmd
}

type validateOutput struct {
	Valid       bool             `json:"valid"`
	Errors      int              `json:"errors"`
	Warnings    int              `json:"warnings"`
	Environment string           `json:"environment,omitempty"`
	Files       []string         `json:"files"`
	Diagnostics spec.Diagnostics `json:"diagnostics"`
}

func (a *app) validate(f validateFlags, args []string) error {
	if f.format != "text" && f.format != "json" {
		return usageErr("--format %q is not one of text, json", f.format)
	}
	s := a.settings
	var diags spec.Diagnostics
	var scenarioPaths, envPaths, files []string
	if s.ProjectFile != "" {
		files = append(files, s.ProjectFile)
	}

	classify := func(p string) error {
		data, err := os.ReadFile(p)
		if err != nil {
			return errs.Wrap(errs.KindUsage, "cli", err, "cannot read "+p)
		}
		kind, err := spec.DetectKind(p, data)
		if err != nil {
			return collectDiagnostics(err, &diags)
		}
		switch kind {
		case spec.KindScenario:
			scenarioPaths = append(scenarioPaths, p)
		case spec.KindEnvironment:
			envPaths = append(envPaths, p)
		case spec.KindProject:
			files = append(files, p)
			if _, err := spec.LoadProjectFile(p); err != nil {
				return collectDiagnostics(err, &diags)
			}
		}
		return nil
	}
	if len(args) == 0 {
		paths, err := s.ScenarioPaths(nil)
		if err != nil {
			return err
		}
		scenarioPaths = paths
	}
	for _, arg := range args {
		if st, err := os.Stat(arg); err == nil && !st.IsDir() {
			if err := classify(arg); err != nil {
				return err
			}
			continue
		}
		paths, err := s.ScenarioPaths([]string{arg})
		if err != nil {
			return err
		}
		scenarioPaths = append(scenarioPaths, paths...)
	}

	envPath := ""
	switch {
	case f.env != "":
		p, err := s.EnvironmentPath(f.env)
		if err != nil {
			return err
		}
		envPath = p
	case len(envPaths) > 0:
		envPath = envPaths[0]
	case s.Project.Spec.DefaultEnvironment != "":
		if p, err := s.EnvironmentPath(""); err == nil {
			envPath = p
		}
	}
	var env *spec.Environment
	for _, p := range envPaths {
		files = append(files, p)
		e, err := spec.LoadEnvironmentFile(p)
		if err != nil {
			if err := collectDiagnostics(err, &diags); err != nil {
				return err
			}
			continue
		}
		if p == envPath {
			env = e
		}
	}
	if envPath != "" && env == nil && !contains(envPaths, envPath) {
		files = append(files, envPath)
		e, err := spec.LoadEnvironmentFile(envPath)
		if err != nil {
			if err := collectDiagnostics(err, &diags); err != nil {
				return err
			}
		} else {
			env = e
		}
	}
	var scenarios []*spec.Scenario
	for _, p := range dedupe(scenarioPaths) {
		files = append(files, p)
		sc, err := spec.LoadScenarioFile(p, s.Project)
		if err != nil {
			if err := collectDiagnostics(err, &diags); err != nil {
				return err
			}
			continue
		}
		scenarios = append(scenarios, sc)
	}
	diags = append(diags, validate.Check(env, scenarios, s.Project)...)
	diags = dedupeDiags(diags)
	diags.Sort()
	for i := range diags {
		diags[i] = a.relDiag(diags[i])
	}

	out := validateOutput{Valid: !diags.HasErrors(), Diagnostics: diags}
	if out.Diagnostics == nil {
		out.Diagnostics = spec.Diagnostics{}
	}
	for _, p := range files {
		out.Files = append(out.Files, a.relPath(p))
	}
	if env != nil {
		out.Environment = env.Metadata.Name
	}
	for _, d := range diags {
		if d.Level == spec.LevelError {
			out.Errors++
		} else {
			out.Warnings++
		}
	}
	if f.format == "json" {
		enc := json.NewEncoder(a.io.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(out); err != nil {
			return err
		}
	} else {
		for _, d := range diags {
			fmt.Fprintln(a.io.Stdout, d.String())
		}
		envNote := "no environment: environment-dependent checks skipped"
		if env != nil {
			envNote = "environment " + env.Metadata.Name
		}
		fmt.Fprintf(a.io.Stdout, "%d %s checked (%s): %d %s, %d %s\n", len(out.Files), plural(len(out.Files), "file", "files"),
			envNote, out.Errors, plural(out.Errors, "error", "errors"), out.Warnings, plural(out.Warnings, "warning", "warnings"))
	}
	if !out.Valid {
		return exitWith(errs.ExitUsage, nil)
	}
	return nil
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func dedupe(paths []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, p := range paths {
		abs, err := filepath.Abs(p)
		if err != nil {
			abs = p
		}
		if !seen[abs] {
			seen[abs] = true
			out = append(out, p)
		}
	}
	return out
}

func dedupeDiags(ds spec.Diagnostics) spec.Diagnostics {
	seen := map[spec.Diagnostic]bool{}
	var out spec.Diagnostics
	for _, d := range ds {
		if !seen[d] {
			seen[d] = true
			out = append(out, d)
		}
	}
	return out
}
