package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
	"github.com/crucible-verify/crucible/internal/store/rundir"
)

// schemaKinds are the document kinds with a published schema, in output
// order.
var schemaKinds = []string{spec.KindScenario, spec.KindEnvironment, spec.KindProject}

func (a *app) schemaCommand() *cobra.Command {
	var kind, out string
	cmd := &cobra.Command{
		Use:   "schema",
		Short: "Print or write the JSON Schemas of the specification documents",
		Long: `Schema generates the JSON Schema (draft 2020-12) of each document kind from
the same types the loader decodes into. With --out it writes <out>/<kind>.json
(scenario.json, environment.json, project.json); otherwise it prints the
selected kind, or every kind as a stream of JSON documents.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error { return a.schema(kind, out) },
	}
	cmd.Flags().StringVar(&kind, "kind", "", "Scenario, Environment or Project (default: all)")
	cmd.Flags().StringVar(&out, "out", "", "directory to write <kind>.json files into")
	return cmd
}

func (a *app) schema(kind, out string) error {
	kinds := schemaKinds
	if kind != "" {
		k := canonicalKind(kind)
		if k == "" {
			return usageErr("--kind %q is not one of Scenario, Environment, Project", kind)
		}
		kinds = []string{k}
	}
	for _, k := range kinds {
		b, err := spec.JSONSchema(k)
		if err != nil {
			return errs.Wrap(errs.KindInternal, "cli.schema", err, "generate "+k+" schema")
		}
		b = append(b, '\n')
		if out == "" {
			if _, err := a.io.Stdout.Write(b); err != nil {
				return err
			}
			continue
		}
		if err := os.MkdirAll(out, 0o755); err != nil {
			return errs.Wrap(errs.KindUsage, "cli.schema", err, "cannot create "+out)
		}
		p := filepath.Join(out, schemaFile(k))
		if err := writeFileAtomic(p, b); err != nil {
			return err
		}
		fmt.Fprintf(a.io.Stderr, "wrote %s\n", p)
	}
	return nil
}

func canonicalKind(s string) string {
	for _, k := range schemaKinds {
		if strings.EqualFold(s, k) {
			return k
		}
	}
	return ""
}

// schemaFile is the published file name of a kind's schema.
func schemaFile(kind string) string { return strings.ToLower(kind) + ".json" }

func (a *app) versionCommand() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "version",
		Short: "Print the version of this binary",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			info := buildinfo.Get()
			if asJSON {
				enc := json.NewEncoder(a.io.Stdout)
				return enc.Encode(info)
			}
			_, err := fmt.Fprintln(a.io.Stdout, info.String())
			return err
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "print as JSON")
	return cmd
}

func (a *app) journalCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "journal", Short: "Inspect trial journals"}
	cmd.AddCommand(&cobra.Command{
		Use:   "verify <file>",
		Short: "Verify a journal's hash chain and sequence",
		Long: `Verify checks every line of a journal.jsonl: the SHA-256 hash chain, gap-free
sequence numbers and that each payload matches its kind. It prints the
event count and the head hash, which equals the journalHead of the trial
result. Exit 0 when valid, 1 when corrupt (with the first bad line).`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error { return a.journalVerify(args[0]) },
	})
	return cmd
}

var corruptLine = regexp.MustCompile(`line (\d+)`)

func (a *app) journalVerify(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return errs.Wrap(errs.KindUsage, "cli.journal", err, "cannot open "+path)
	}
	defer f.Close()
	events, head, err := journal.ReadAll(bufio.NewReader(f))
	if err != nil {
		if errors.Is(err, journal.ErrCorrupt) {
			line := 0
			if m := corruptLine.FindStringSubmatch(err.Error()); m != nil {
				line, _ = strconv.Atoi(m[1])
			}
			fmt.Fprintf(a.io.Stdout, "%s: corrupt at line %d: %v\n", path, line, err)
			return exitWith(errs.ExitVerificationFailed, nil)
		}
		return errs.Wrap(errs.KindUsage, "cli.journal", err, "cannot read "+path)
	}
	complete := "incomplete (no trial.finished: the trial was interrupted; the prefix is intact)"
	if n := len(events); n > 0 && events[n-1].Kind == journal.KindTrialFinished {
		complete = "complete"
	}
	fmt.Fprintf(a.io.Stdout, "%s: valid, %d events, head %s, %s\n", path, len(events), journal.HeadString(head), complete)
	return nil
}

func (a *app) runsCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "runs", Short: "List and show runs (local or on the coordinator)"}
	var coordinator, label, state, format string
	var limit int
	list := &cobra.Command{
		Use:   "list",
		Short: "List runs, most recent first",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return a.runsList(cmd.Context(), a.coordinatorURL(coordinator), store.RunFilter{Label: label, State: model.RunState(state), Limit: limit}, format)
		},
	}
	list.Flags().StringVar(&coordinator, "coordinator", "", "list runs on this coordinator (env CRUCIBLE_COORDINATOR_URL)")
	list.Flags().StringVar(&label, "label", "", "only runs with this label")
	list.Flags().StringVar(&state, "state", "", "only runs in this state")
	list.Flags().IntVar(&limit, "limit", 50, "maximum number of runs")
	list.Flags().StringVar(&format, "format", "text", "output format: text or json")
	var showFormat string
	show := &cobra.Command{
		Use:   "show <run>",
		Short: "Show a run and its trials",
		Args:  cobra.ExactArgs(1),
		RunE:  func(cmd *cobra.Command, args []string) error { return a.runsShow(cmd.Context(), args[0], showFormat) },
	}
	show.Flags().StringVar(&showFormat, "format", "text", "output format: text or json")
	cmd.AddCommand(list, show)
	return cmd
}

func (a *app) runsList(ctx context.Context, url string, f store.RunFilter, format string) error {
	if format != "text" && format != "json" {
		return usageErr("--format %q is not one of text, json", format)
	}
	var r store.Reader
	if url != "" {
		c, err := a.client(url)
		if err != nil {
			return err
		}
		defer c.CloseIdleConnections()
		r = c
	} else {
		st, err := rundir.OpenRoot(a.settings.RunDir)
		if err != nil {
			return err
		}
		defer st.Close()
		r = st
	}
	runs, err := r.ListRuns(ctx, f)
	if err != nil {
		return err
	}
	if format == "json" {
		enc := json.NewEncoder(a.io.Stdout)
		enc.SetIndent("", "  ")
		if runs == nil {
			runs = []model.Run{}
		}
		return enc.Encode(runs)
	}
	t := newTable(a.io.Stdout, "RUN", "STATE", "MODE", "ENVIRONMENT", "LABEL", "SCENARIOS", "CREATED")
	for _, run := range runs {
		t.row(string(run.ID), string(run.State), string(run.Mode), run.Environment, dash(run.Label),
			strconv.Itoa(len(run.Scenarios)), run.Created.Local().Format(time.DateTime))
	}
	t.flush()
	return nil
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func (a *app) runsShow(ctx context.Context, ref, format string) error {
	if format != "text" && format != "json" {
		return usageErr("--format %q is not one of text, json", format)
	}
	src, err := a.resolveRun(ctx, ref, a.settings.CoordinatorURL)
	if err != nil {
		return err
	}
	defer src.Close()
	run, err := src.reader.GetRun(ctx, src.id)
	if err != nil {
		return err
	}
	trials, err := src.reader.ListTrials(ctx, src.id, "")
	if err != nil {
		return err
	}
	if format == "json" {
		enc := json.NewEncoder(a.io.Stdout)
		enc.SetIndent("", "  ")
		if trials == nil {
			trials = []model.TrialResult{}
		}
		return enc.Encode(struct {
			Run    *model.Run          `json:"run"`
			Trials []model.TrialResult `json:"trials"`
		}{run, trials})
	}
	w := a.io.Stdout
	fmt.Fprintf(w, "run %s  state %s  mode %s  seed %s  environment %s\n", run.ID, run.State, run.Mode, run.Seed, run.Environment)
	if run.Label != "" {
		fmt.Fprintf(w, "label %s\n", run.Label)
	}
	if run.Error != "" {
		fmt.Fprintf(w, "error %s\n", a.scrub(run.Error))
	}
	if src.dir != "" {
		fmt.Fprintf(w, "directory %s\n", a.relPath(src.dir))
	}
	t := newTable(w, "TRIAL", "VERDICT", "SEED", "DURATION", "SIGNATURE / REASON")
	for _, tr := range trials {
		detail := ""
		if sig := tr.FailureSignature(); len(sig) > 0 {
			detail = fmt.Sprint(sig)
		} else if tr.Reason != "" {
			detail = tr.Reason
		}
		t.row(fmt.Sprintf("%s/%d", tr.Scenario, tr.Index), a.paint(string(tr.Verdict)), tr.Seed.String(),
			tr.Finished.Sub(tr.Started).Round(time.Millisecond).String(), dash(a.scrub(detail)))
	}
	t.flush()
	return nil
}
