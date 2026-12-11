package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/goccy/go-yaml"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/crucible-verify/crucible/internal/errs"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

// invoke runs Main in-process with an empty environment.
func invoke(t *testing.T, dir string, env map[string]string, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Main(context.Background(), args, IO{
		Stdout: &stdout, Stderr: &stderr, Dir: dir,
		Getenv: func(k string) string { return env[k] },
	})
	return code, stdout.String(), stderr.String()
}

// TestCommittedSchemasAreCurrent fails when schema/*.json differ from what
// `crucible schema --out schema` generates; run `make schema` to update them.
func TestCommittedSchemasAreCurrent(t *testing.T) {
	root := repoRoot(t)
	out := t.TempDir()
	if code, _, stderr := invoke(t, out, nil, "schema", "--out", out); code != 0 {
		t.Fatalf("schema --out: exit %d: %s", code, stderr)
	}
	for _, k := range schemaKinds {
		name := schemaFile(k)
		want, err := os.ReadFile(filepath.Join(out, name))
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(root, "schema", name))
		if err != nil {
			t.Fatalf("committed schema: %v (run `make schema`)", err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("schema/%s is stale; run `make schema`", name)
		}
	}
	// Printing a single kind gives the same document.
	code, stdout, _ := invoke(t, out, nil, "schema", "--kind", "scenario")
	if code != 0 {
		t.Fatalf("schema --kind scenario: exit %d", code)
	}
	committed, _ := os.ReadFile(filepath.Join(root, "schema", "scenario.json"))
	if stdout != string(committed) {
		t.Error("schema --kind scenario differs from schema/scenario.json")
	}
	if code, _, stderr := invoke(t, out, nil, "schema", "--kind", "nope"); code != errs.ExitUsage || !strings.Contains(stderr, "error: ") {
		t.Errorf("schema --kind nope: exit %d, %s", code, stderr)
	}
}

// TestSchemasValidateExamples validates every example and fixture document
// against the published schema of its kind, so editor validation agrees
// with the loader.
func TestSchemasValidateExamples(t *testing.T) {
	root := repoRoot(t)
	schemas := map[string]*jsonschema.Schema{}
	for _, k := range schemaKinds {
		raw, err := os.ReadFile(filepath.Join(root, "schema", schemaFile(k)))
		if err != nil {
			t.Fatal(err)
		}
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		c := jsonschema.NewCompiler()
		if err := c.AddResource(schemaFile(k), doc); err != nil {
			t.Fatal(err)
		}
		s, err := c.Compile(schemaFile(k))
		if err != nil {
			t.Fatalf("compile %s: %v", k, err)
		}
		schemas[k] = s
	}
	var files []string
	for _, pattern := range []string{
		"examples/booking/crucible.yaml",
		"examples/booking/environments/*.yaml",
		"examples/booking/scenarios/*.yaml",
		"tests/e2e/testdata/scenarios/*.yaml",
		"tests/e2e/testdata/distributed/*.yaml",
	} {
		m, err := filepath.Glob(filepath.Join(root, pattern))
		if err != nil {
			t.Fatal(err)
		}
		if len(m) == 0 {
			t.Fatalf("no files match %s", pattern)
		}
		files = append(files, m...)
	}
	for _, f := range files {
		rel, _ := filepath.Rel(root, f)
		t.Run(filepath.ToSlash(rel), func(t *testing.T) {
			data, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			var v map[string]any
			if err := yaml.Unmarshal(data, &v); err != nil {
				t.Fatal(err)
			}
			kind, _ := v["kind"].(string)
			s := schemas[kind]
			if s == nil {
				t.Fatalf("unknown kind %q", kind)
			}
			j, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(j))
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Validate(inst); err != nil {
				t.Errorf("schema rejects %s: %v", rel, err)
			}
		})
	}
}

func TestWorstExitPrecedence(t *testing.T) {
	cases := []struct {
		in   []int
		want int
	}{
		{nil, 0},
		{[]int{0, 5}, 5},
		{[]int{5, 1}, 1},
		{[]int{1, 6}, 6},
		{[]int{6, 4}, 4},
		{[]int{4, 2}, 2},
		{[]int{2, 3}, 3},
		{[]int{3, 130}, 130},
		{[]int{1, 0, 5, 6}, 6},
	}
	for _, c := range cases {
		if got := worstExit(c.in...); got != c.want {
			t.Errorf("worstExit(%v) = %d, want %d", c.in, got, c.want)
		}
	}
}

func TestExitCodeOf(t *testing.T) {
	cases := []struct {
		err  error
		want int
	}{
		{nil, 0},
		{errs.New(errs.KindGuard, "guard", "refused"), errs.ExitGuardRefused},
		{errs.New(errs.KindInvalidSpec, "spec", "bad"), errs.ExitUsage},
		{errs.New(errs.KindUnavailable, "pg", "down"), errs.ExitInfrastructure},
		{exitWith(errs.ExitDiverged, nil), errs.ExitDiverged},
		{errors.New(`unknown flag: --nope`), errs.ExitUsage},
		{errors.New(`accepts 1 arg(s), received 2`), errs.ExitUsage},
	}
	for _, c := range cases {
		if got := exitCodeOf(c.err); got != c.want {
			t.Errorf("exitCodeOf(%v) = %d, want %d", c.err, got, c.want)
		}
	}
}

func TestParseTrialRef(t *testing.T) {
	dir := t.TempDir()
	run := filepath.Join(dir, "20260101T000000Z-0123abcd")
	if err := os.MkdirAll(run, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(run, "run.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	a := &app{}
	cases := []struct {
		arg      string
		tail     int
		run      string
		scenario string
		index    int
		code     int
	}{
		{arg: run + "/booking/3", tail: 2, run: run, scenario: "booking", index: 3},
		{arg: run + "/booking/", tail: 2, run: run, scenario: "booking", index: -1},
		{arg: run, tail: 2, run: run, index: -1},
		{arg: "20260101T000000Z-0123abcd/booking/0", tail: 2, run: "20260101T000000Z-0123abcd", scenario: "booking", index: 0},
		{arg: run + "/booking/x", tail: 2, code: errs.ExitUsage},
		{arg: run + "/booking/-1", tail: 2, code: errs.ExitUsage},
		{arg: "not-a-run/booking/0", tail: 2, code: errs.ExitUsage},
		{arg: run + "/a/b/c", tail: 2, code: errs.ExitUsage},
	}
	for _, c := range cases {
		ref, err := a.parseTrialRef(c.arg, c.tail)
		if c.code != 0 {
			if got := exitCodeOf(err); got != c.code {
				t.Errorf("%s: exit %d (%v), want %d", c.arg, got, err, c.code)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.arg, err)
			continue
		}
		if filepath.FromSlash(ref.run) != c.run || ref.scenario != c.scenario || ref.index != c.index {
			t.Errorf("%s: got %+v", c.arg, ref)
		}
	}
}

func TestErrorsAreScrubbed(t *testing.T) {
	a := &app{io: IO{Stderr: &bytes.Buffer{}}, secrets: []string{"s3cr3t-token"}}
	a.printError(errs.New(errs.KindUnavailable, "dist", "dial with s3cr3t-token failed").WithHint("check s3cr3t-token"))
	out := a.io.Stderr.(*bytes.Buffer).String()
	if strings.Contains(out, "s3cr3t-token") {
		t.Fatalf("secret leaked: %s", out)
	}
	if !strings.HasPrefix(out, "error: ") || !strings.Contains(out, "\nhint: ") {
		t.Fatalf("format: %q", out)
	}
}

func TestJournalVerifyMissingFile(t *testing.T) {
	code, _, stderr := invoke(t, t.TempDir(), nil, "journal", "verify", filepath.Join(t.TempDir(), "absent.jsonl"))
	if code != errs.ExitUsage || !strings.HasPrefix(stderr, "error: ") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
}

func TestUnknownCommandIsUsageError(t *testing.T) {
	code, _, stderr := invoke(t, t.TempDir(), nil, "bogus")
	if code != errs.ExitUsage || !strings.Contains(stderr, "error: unknown command") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	code, _, stderr = invoke(t, t.TempDir(), nil, "run", "--trials", "x")
	if code != errs.ExitUsage {
		t.Fatalf("bad flag value: exit %d: %s", code, stderr)
	}
}

func TestCoordinatorRequiresDatabaseURL(t *testing.T) {
	code, _, stderr := invoke(t, t.TempDir(), nil, "coordinator")
	if code == 0 || !strings.Contains(stderr, "CRUCIBLE_DATABASE_URL") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	// A non-loopback listen address without tokens is refused before any
	// connection is attempted.
	code, _, stderr = invoke(t, t.TempDir(), map[string]string{"CRUCIBLE_DATABASE_URL": "postgres://u:pw-not-shown@127.0.0.1:1/x"}, "coordinator", "--listen", "0.0.0.0:18299")
	if code == 0 {
		t.Fatalf("exit 0: %s", stderr)
	}
	if strings.Contains(stderr, "pw-not-shown") {
		t.Fatalf("database password leaked: %s", stderr)
	}
}

func TestVersion(t *testing.T) {
	code, stdout, _ := invoke(t, t.TempDir(), nil, "version")
	if code != 0 || !strings.HasPrefix(stdout, "crucible ") {
		t.Fatalf("exit %d: %q", code, stdout)
	}
	code, stdout, _ = invoke(t, t.TempDir(), nil, "version", "--json")
	var v map[string]any
	if code != 0 || json.Unmarshal([]byte(stdout), &v) != nil {
		t.Fatalf("version --json: exit %d: %q", code, stdout)
	}
}
