// Package cli implements the crucible command line: argument parsing,
// settings resolution, wiring of the production components, console output
// and the mapping of outcomes to process exit codes.
//
// The package is the composition root. Every behaviour lives in the
// component packages; the commands here load specifications, choose a store,
// call the runner, the coordinator or the worker, and render what they
// return. Nothing here decides a verdict.
package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/config"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/spec"
)

// IO carries the process streams and environment so that commands are
// testable in-process.
type IO struct {
	Stdout io.Writer
	Stderr io.Writer
	// Getenv defaults to os.Getenv.
	Getenv func(string) string
	// Dir is the directory the project file is discovered from and that
	// printed paths are made relative to (default os.Getwd). Relative path
	// arguments are resolved against the process working directory.
	Dir string
}

// app is the state shared by the commands of one invocation.
type app struct {
	io IO

	projectFlag string
	logLevel    string
	logFormat   string
	noColor     bool

	settings *config.Settings
	log      *slog.Logger
	color    bool
	// secrets are the credential values known to this process; they are
	// scrubbed from every error message before it is printed.
	secrets []string
}

// Main runs the command line and returns the process exit code. ctx is
// cancelled by the caller on SIGINT or SIGTERM; commands clean up and
// return, and Main maps the cancellation to errs.ExitInterrupted.
func Main(ctx context.Context, args []string, streams IO) int {
	if streams.Getenv == nil {
		streams.Getenv = os.Getenv
	}
	if streams.Stdout == nil {
		streams.Stdout = os.Stdout
	}
	if streams.Stderr == nil {
		streams.Stderr = os.Stderr
	}
	a := &app{io: streams}
	root := a.rootCommand()
	root.SetArgs(args)
	root.SetOut(streams.Stdout)
	root.SetErr(streams.Stderr)

	err := root.ExecuteContext(ctx)
	code := exitCodeOf(err)
	if err != nil && !errors.Is(err, errSilent) {
		var ce *codeError
		if !errors.As(err, &ce) || ce.err != nil {
			a.printError(err)
		}
	}
	if ctx.Err() != nil {
		return errs.ExitInterrupted
	}
	return code
}

// codeError carries an exit code decided by a command (a failed
// verification is not an error to print; the report already said it).
type codeError struct {
	code int
	err  error
}

func (e *codeError) Error() string {
	if e.err != nil {
		return e.err.Error()
	}
	return fmt.Sprintf("exit status %d", e.code)
}

func (e *codeError) Unwrap() error { return e.err }

// exitWith returns an error that makes Main exit with code without printing
// anything (when err is nil) or after printing err.
func exitWith(code int, err error) error {
	if code == errs.ExitOK && err == nil {
		return nil
	}
	return &codeError{code: code, err: err}
}

// errSilent marks an error whose message was already printed.
var errSilent = errors.New("already reported")

func exitCodeOf(err error) int {
	if err == nil {
		return errs.ExitOK
	}
	var ce *codeError
	if errors.As(err, &ce) {
		return ce.code
	}
	if isCobraUsage(err) {
		return errs.ExitUsage
	}
	return errs.ExitCodeFor(err)
}

// isCobraUsage recognises argument and flag errors produced by cobra itself,
// which are plain errors without a kind.
func isCobraUsage(err error) bool {
	var e *errs.Error
	if errors.As(err, &e) {
		return false
	}
	msg := err.Error()
	for _, p := range []string{"unknown command", "unknown flag", "unknown shorthand flag", "flag needs an argument",
		"invalid argument", "accepts ", "requires at least", "requires at most", "requires exactly", "required flag"} {
		if strings.Contains(msg, p) {
			return true
		}
	}
	return false
}

// worstExit combines exit codes by the documented precedence
// 3 > 2 > 4 > 6 > 1 > 5 > 0; an interruption (130) dominates all of them.
func worstExit(codes ...int) int {
	rank := map[int]int{
		errs.ExitInterrupted:        8,
		errs.ExitGuardRefused:       7,
		errs.ExitUsage:              6,
		errs.ExitInfrastructure:     5,
		errs.ExitDiverged:           4,
		errs.ExitVerificationFailed: 3,
		errs.ExitInconclusive:       2,
		errs.ExitOK:                 1,
	}
	best := errs.ExitOK
	for _, c := range codes {
		if rank[c] > rank[best] {
			best = c
		}
	}
	return best
}

// printError prints "error: <message>" and, when the error carries one,
// "hint: <hint>". Specification diagnostics are printed one per line in
// file:line:col form. Known credential values are scrubbed.
func (a *app) printError(err error) {
	w := a.io.Stderr
	var ds spec.Diagnostics
	if errors.As(err, &ds) {
		ds = append(spec.Diagnostics(nil), ds...)
		ds.Sort()
		n := 0
		for _, d := range ds {
			fmt.Fprintln(w, a.scrub(a.relDiag(d).String()))
			if d.Level == spec.LevelError {
				n++
			}
		}
		fmt.Fprintf(w, "error: invalid specification (%d %s)\n", n, plural(n, "error", "errors"))
		return
	}
	fmt.Fprintf(w, "error: %s\n", a.scrub(err.Error()))
	if h := errs.HintOf(err); h != "" {
		fmt.Fprintf(w, "hint: %s\n", a.scrub(h))
	}
}

// scrub replaces every known credential value in s.
func (a *app) scrub(s string) string {
	for _, v := range a.secrets {
		if len(v) >= 4 {
			s = strings.ReplaceAll(s, v, "[REDACTED]")
		}
	}
	return s
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

func (a *app) rootCommand() *cobra.Command {
	root := &cobra.Command{
		Use:   "crucible",
		Short: "Verify what AI agents actually do to systems of record",
		Long: `Crucible drives an agent under test through declared scenarios, interposes on
its HTTP dependencies to capture traffic and inject faults, reads business
state from the systems of record, and checks assertions, trace analyzers and
the agent's own claims against what actually happened.

Exit codes: 0 ok, 1 verification failed or regression, 2 usage or invalid
specification, 3 guard refused, 4 infrastructure, 5 inconclusive,
6 replay diverged, 130 interrupted.`,
		SilenceUsage:      true,
		SilenceErrors:     true,
		Version:           buildinfo.Get().Version,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error { return a.setup(cmd) },
	}
	root.SetVersionTemplate("{{.Version}}\n")
	pf := root.PersistentFlags()
	pf.StringVar(&a.projectFlag, "project", "", "project file (default: crucible.yaml found upward from the working directory; env CRUCIBLE_PROJECT)")
	pf.StringVar(&a.logLevel, "log-level", "", "log level: debug, info, warn, error (env CRUCIBLE_LOG_LEVEL, default info)")
	pf.StringVar(&a.logFormat, "log-format", "", "log format: text or json (env CRUCIBLE_LOG_FORMAT, default text)")
	pf.BoolVar(&a.noColor, "no-color", false, "disable colored console output (also NO_COLOR)")

	root.AddCommand(
		a.runCommand(),
		a.replayCommand(),
		a.compareCommand(),
		a.validateCommand(),
		a.explainCommand(),
		a.schemaCommand(),
		a.coordinatorCommand(),
		a.workerCommand(),
		a.migrateCommand(),
		a.journalCommand(),
		a.runsCommand(),
		a.versionCommand(),
	)
	return root
}

// setup resolves settings and the logger. Flags take precedence over
// CRUCIBLE_* variables, which take precedence over the project file.
func (a *app) setup(cmd *cobra.Command) error {
	s, err := config.Load(config.Options{Dir: a.io.Dir, ProjectFile: a.projectFlag, Getenv: a.io.Getenv})
	if err != nil {
		return err
	}
	if a.logLevel != "" {
		s.LogLevel = a.logLevel
	}
	if a.logFormat != "" {
		s.LogFormat = a.logFormat
	}
	var level slog.Level
	switch s.LogLevel {
	case "debug":
		level = slog.LevelDebug
	case "info":
		level = slog.LevelInfo
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		return errs.Newf(errs.KindUsage, "cli", "--log-level %q is not one of debug, info, warn, error", s.LogLevel)
	}
	opts := &slog.HandlerOptions{Level: level}
	switch s.LogFormat {
	case "text":
		a.log = slog.New(slog.NewTextHandler(a.io.Stderr, opts))
	case "json":
		a.log = slog.New(slog.NewJSONHandler(a.io.Stderr, opts))
	default:
		return errs.Newf(errs.KindUsage, "cli", "--log-format %q is not one of text, json", s.LogFormat)
	}
	a.settings = s
	for _, v := range []string{s.CoordinatorToken, s.WorkerToken, s.DatabaseURL} {
		if v != "" {
			a.secrets = append(a.secrets, v)
		}
	}
	if pw := dsnPassword(s.DatabaseURL); pw != "" {
		a.secrets = append(a.secrets, pw)
	}
	a.color = !a.noColor && a.io.Getenv("NO_COLOR") == "" && isTerminal(a.io.Stdout)
	_ = cmd
	return nil
}

func isTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	st, err := f.Stat()
	return err == nil && st.Mode()&os.ModeCharDevice != 0
}
