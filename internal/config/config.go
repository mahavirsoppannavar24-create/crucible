// Package config resolves Crucible's effective settings from (highest
// precedence first) command-line flags, CRUCIBLE_* environment variables,
// the project file (crucible.yaml, discovered upward from the working
// directory), and built-in defaults.
//
// Credentials (coordinator tokens, database URLs) are accepted only from the
// environment or from secret files, never from project files or flags, so
// they do not end up in shell history or version control.
package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/spec"
)

// Environment variables read by Crucible.
const (
	EnvProject          = "CRUCIBLE_PROJECT"           // path to crucible.yaml
	EnvRunDir           = "CRUCIBLE_RUN_DIR"           // local run directory
	EnvCoordinatorURL   = "CRUCIBLE_COORDINATOR_URL"   // client and worker
	EnvCoordinatorToken = "CRUCIBLE_COORDINATOR_TOKEN" // client bearer token
	EnvWorkerToken      = "CRUCIBLE_WORKER_TOKEN"      // worker bearer token
	EnvDatabaseURL      = "CRUCIBLE_DATABASE_URL"      // coordinator PostgreSQL DSN
	EnvListenAddr       = "CRUCIBLE_LISTEN_ADDR"       // coordinator listen address
	EnvLogLevel         = "CRUCIBLE_LOG_LEVEL"         // debug|info|warn|error
	EnvLogFormat        = "CRUCIBLE_LOG_FORMAT"        // text|json
	// EnvTokenFileSuffix: any token variable may instead be supplied as
	// <NAME>_FILE pointing to a file containing the value.
	EnvTokenFileSuffix = "_FILE"
)

// Default network settings. Crucible's development port range is
// 18200-18299; the coordinator binds loopback unless told otherwise.
const (
	DefaultListenAddr = "127.0.0.1:18200"
	DefaultLogLevel   = "info"
	DefaultLogFormat  = "text"
)

// ProjectFileNames are searched in each directory, in order.
var ProjectFileNames = []string{"crucible.yaml", "crucible.yml"}

// Settings are the resolved settings.
type Settings struct {
	Project *spec.Project
	// ProjectFile is empty when no project file was found.
	ProjectFile string
	// BaseDir is the directory project-relative paths resolve against.
	BaseDir          string
	RunDir           string
	CoordinatorURL   string
	CoordinatorToken string
	WorkerToken      string
	DatabaseURL      string
	ListenAddr       string
	LogLevel         string
	LogFormat        string
}

// Options control loading.
type Options struct {
	// Dir is the working directory (default: os.Getwd).
	Dir string
	// ProjectFile overrides discovery (flag --project).
	ProjectFile string
	// Getenv defaults to os.Getenv.
	Getenv func(string) string
}

// Load resolves settings. Flags are applied by the caller afterwards.
func Load(opts Options) (*Settings, error) {
	getenv := opts.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	dir := opts.Dir
	if dir == "" {
		wd, err := os.Getwd()
		if err != nil {
			return nil, errs.Wrap(errs.KindInternal, "config", err, "cannot determine working directory")
		}
		dir = wd
	}
	s := &Settings{BaseDir: dir}
	pf := opts.ProjectFile
	if pf == "" {
		pf = getenv(EnvProject)
	}
	if pf == "" {
		if found, ok := FindProject(dir); ok {
			pf = found
		}
	}
	if pf != "" {
		p, err := spec.LoadProjectFile(pf)
		if err != nil {
			return nil, err
		}
		s.Project, s.ProjectFile = p, pf
		s.BaseDir = filepath.Dir(pf)
	} else {
		s.Project = spec.DefaultProject()
	}
	s.RunDir = s.Resolve(s.Project.Spec.RunDir)
	if v := getenv(EnvRunDir); v != "" {
		s.RunDir = absFrom(dir, v)
	}
	if s.Project.Spec.Coordinator != nil {
		s.CoordinatorURL = s.Project.Spec.Coordinator.URL
	}
	if v := getenv(EnvCoordinatorURL); v != "" {
		s.CoordinatorURL = v
	}
	var err error
	if s.CoordinatorToken, err = secretFromEnv(getenv, EnvCoordinatorToken); err != nil {
		return nil, err
	}
	if s.WorkerToken, err = secretFromEnv(getenv, EnvWorkerToken); err != nil {
		return nil, err
	}
	if s.DatabaseURL, err = secretFromEnv(getenv, EnvDatabaseURL); err != nil {
		return nil, err
	}
	s.ListenAddr = orDefault(getenv(EnvListenAddr), DefaultListenAddr)
	s.LogLevel = orDefault(getenv(EnvLogLevel), DefaultLogLevel)
	s.LogFormat = orDefault(getenv(EnvLogFormat), DefaultLogFormat)
	switch s.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return nil, errs.Newf(errs.KindConfig, "config", "%s=%q is not one of debug, info, warn, error", EnvLogLevel, s.LogLevel)
	}
	if s.LogFormat != "text" && s.LogFormat != "json" {
		return nil, errs.Newf(errs.KindConfig, "config", "%s=%q is not one of text, json", EnvLogFormat, s.LogFormat)
	}
	return s, nil
}

// secretFromEnv reads NAME, or the file named by NAME_FILE. Setting both is
// an error because it is ambiguous which one is intended.
func secretFromEnv(getenv func(string) string, name string) (string, error) {
	v, f := getenv(name), getenv(name+EnvTokenFileSuffix)
	if v != "" && f != "" {
		return "", errs.Newf(errs.KindConfig, "config", "both %s and %s%s are set", name, name, EnvTokenFileSuffix)
	}
	if f == "" {
		return v, nil
	}
	b, err := os.ReadFile(f)
	if err != nil {
		return "", &errs.Error{Kind: errs.KindConfig, Op: "config", Msg: fmt.Sprintf("cannot read %s%s=%s", name, EnvTokenFileSuffix, f), Err: err}
	}
	return strings.TrimRight(string(b), "\r\n"), nil
}

// FindProject walks from dir towards the filesystem root and returns the
// first project file found. The walk stops at a directory containing .git so
// that a project file in an enclosing repository is not picked up.
func FindProject(dir string) (string, bool) {
	d, err := filepath.Abs(dir)
	if err != nil {
		return "", false
	}
	for {
		for _, n := range ProjectFileNames {
			p := filepath.Join(d, n)
			if st, err := os.Stat(p); err == nil && !st.IsDir() {
				return p, true
			}
		}
		if _, err := os.Stat(filepath.Join(d, ".git")); err == nil {
			return "", false
		}
		parent := filepath.Dir(d)
		if parent == d {
			return "", false
		}
		d = parent
	}
}

// Resolve makes a project-relative path absolute.
func (s *Settings) Resolve(p string) string { return absFrom(s.BaseDir, p) }

// EnvironmentPath maps an environment argument to a file. An argument that
// looks like a path (contains a separator or ends in .yaml/.yml) is used as
// is; otherwise it names <environments dir>/<name>.yaml.
func (s *Settings) EnvironmentPath(arg string) (string, error) {
	if arg == "" {
		arg = s.Project.Spec.DefaultEnvironment
	}
	if arg == "" {
		return "", errs.New(errs.KindUsage, "config", "no environment given").
			WithHint("pass --env <name|file> or set spec.defaultEnvironment in crucible.yaml")
	}
	if strings.ContainsRune(arg, filepath.Separator) || strings.HasSuffix(arg, ".yaml") || strings.HasSuffix(arg, ".yml") {
		return absFrom(".", arg), nil
	}
	envDir := s.Project.Spec.Environments
	if envDir == "" {
		envDir = "environments"
	}
	for _, ext := range []string{".yaml", ".yml"} {
		p := filepath.Join(s.Resolve(envDir), arg+ext)
		if _, err := os.Stat(p); err == nil {
			return p, nil
		}
	}
	return "", errs.Newf(errs.KindUsage, "config", "environment %q not found in %s", arg, s.Resolve(envDir))
}

// ScenarioPaths expands arguments (files, directories, globs) into scenario
// files. With no arguments the project's spec.scenarios are used.
// Directories are searched recursively for *.yaml/*.yml files whose kind is
// Scenario; other documents are skipped. The result is sorted and unique.
func (s *Settings) ScenarioPaths(args []string) ([]string, error) {
	base := "."
	if len(args) == 0 {
		args = s.Project.Spec.Scenarios
		base = s.BaseDir
	}
	if len(args) == 0 {
		return nil, errs.New(errs.KindUsage, "config", "no scenarios given").
			WithHint("pass scenario files or directories, or set spec.scenarios in crucible.yaml")
	}
	seen := map[string]bool{}
	var out []string
	add := func(p string, explicit bool) error {
		if seen[p] {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return errs.Wrap(errs.KindUsage, "config", err, "cannot read "+p)
		}
		kind, err := spec.DetectKind(p, data)
		if err != nil {
			if explicit {
				return err
			}
			return nil
		}
		if kind != spec.KindScenario {
			if explicit {
				return errs.Newf(errs.KindUsage, "config", "%s is a %s, not a Scenario", p, kind)
			}
			return nil
		}
		seen[p] = true
		out = append(out, p)
		return nil
	}
	for _, a := range args {
		p := absFrom(base, a)
		matches, err := filepath.Glob(p)
		if err != nil {
			return nil, errs.Newf(errs.KindUsage, "config", "invalid pattern %q", a)
		}
		if len(matches) == 0 {
			return nil, errs.Newf(errs.KindUsage, "config", "%s: no such file or directory", a)
		}
		for _, m := range matches {
			st, err := os.Stat(m)
			if err != nil {
				return nil, errs.Wrap(errs.KindUsage, "config", err, "cannot stat "+m)
			}
			if !st.IsDir() {
				if err := add(m, true); err != nil {
					return nil, err
				}
				continue
			}
			err = filepath.WalkDir(m, func(path string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if d.IsDir() {
					if path != m && strings.HasPrefix(d.Name(), ".") {
						return filepath.SkipDir
					}
					return nil
				}
				if strings.HasSuffix(path, ".yaml") || strings.HasSuffix(path, ".yml") {
					return add(path, false)
				}
				return nil
			})
			if err != nil {
				var e *errs.Error
				if errors.As(err, &e) {
					return nil, err
				}
				return nil, errs.Wrap(errs.KindUsage, "config", err, "cannot walk "+m)
			}
		}
	}
	if len(out) == 0 {
		return nil, errs.New(errs.KindUsage, "config", "no Scenario documents found")
	}
	sort.Strings(out)
	return out, nil
}

func absFrom(base, p string) string {
	if p == "" || filepath.IsAbs(p) {
		return p
	}
	if abs, err := filepath.Abs(filepath.Join(base, p)); err == nil {
		return abs
	}
	return filepath.Join(base, p)
}

func orDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}
