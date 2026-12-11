package cli

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/store"
	"github.com/crucible-verify/crucible/internal/store/rundir"
)

// runSource is a resolved run reference: a local run directory or a run on
// the coordinator.
type runSource struct {
	reader store.Reader
	id     ids.RunID
	// dir is the run directory of a local run, "" for a coordinator run.
	dir   string
	close func()
}

func (s *runSource) Close() {
	if s != nil && s.close != nil {
		s.close()
	}
}

// isRunDir reports whether dir is a run directory.
func isRunDir(dir string) bool {
	st, err := os.Stat(filepath.Join(dir, rundir.RunFile))
	return err == nil && !st.IsDir()
}

// resolveRun interprets ref as, in order: a run directory path, a run id
// under the local run directory, or a run id on the coordinator (when one is
// configured with CRUCIBLE_COORDINATOR_URL or the project file).
func (a *app) resolveRun(ctx context.Context, ref string, coordinatorURL string) (*runSource, error) {
	ref = strings.TrimRight(ref, "/")
	if ref == "" {
		return nil, usageErr("empty run reference")
	}
	if isRunDir(ref) {
		st, err := rundir.Open(ref)
		if err != nil {
			return nil, err
		}
		return &runSource{reader: st, id: st.RunID(), dir: st.Dir(), close: func() { _ = st.Close() }}, nil
	}
	id, idErr := ids.ParseRunID(ref)
	if idErr == nil {
		local := filepath.Join(a.settings.RunDir, string(id))
		if isRunDir(local) {
			st, err := rundir.Open(local)
			if err != nil {
				return nil, err
			}
			return &runSource{reader: st, id: st.RunID(), dir: st.Dir(), close: func() { _ = st.Close() }}, nil
		}
		if coordinatorURL != "" {
			c, err := a.client(coordinatorURL)
			if err != nil {
				return nil, err
			}
			if _, err := c.GetRun(ctx, id); err != nil {
				return nil, err
			}
			return &runSource{reader: c, id: id, close: c.CloseIdleConnections}, nil
		}
		return nil, errs.Newf(errs.KindNotFound, "cli", "run %s not found under %s", id, a.relPath(a.settings.RunDir)).
			WithHint("pass a run directory path, or set CRUCIBLE_COORDINATOR_URL to read runs from a coordinator")
	}
	return nil, errs.Newf(errs.KindUsage, "cli", "%q is neither a run directory nor a run id", ref).
		WithHint("a run directory contains run.json; run ids look like 20261210T161900Z-7f3a9c21")
}

// trialRef is a parsed <run>[/<scenario>[/<index>]] argument.
type trialRef struct {
	run      string
	scenario string
	// index is -1 when not given.
	index int
}

// parseTrialRef splits a reference into run, scenario and index. The run
// part may itself be a path with separators, so the split is chosen by
// trying the longest prefix that names a run directory or a run id, from
// the whole argument down to the argument minus maxTail trailing elements.
func (a *app) parseTrialRef(arg string, maxTail int) (trialRef, error) {
	arg = strings.TrimRight(filepath.ToSlash(arg), "/")
	parts := strings.Split(arg, "/")
	for tail := 0; tail <= maxTail && tail < len(parts); tail++ {
		head := strings.Join(parts[:len(parts)-tail], "/")
		if !isRunDir(head) {
			if _, err := ids.ParseRunID(head); err != nil {
				continue
			}
		}
		ref := trialRef{run: head, index: -1}
		rest := parts[len(parts)-tail:]
		if len(rest) >= 1 {
			ref.scenario = rest[0]
			if ref.scenario == "" {
				return trialRef{}, usageErr("empty scenario name in %q", arg)
			}
		}
		if len(rest) == 2 {
			n, err := strconv.Atoi(rest[1])
			if err != nil || n < 0 {
				return trialRef{}, usageErr("trial index %q in %q is not a non-negative integer", rest[1], arg)
			}
			ref.index = n
		}
		return ref, nil
	}
	return trialRef{}, errs.Newf(errs.KindUsage, "cli", "%q does not start with a run directory or a run id", arg).
		WithHint("use <run>[/<scenario>[/<index>]], where <run> is a run directory path or a run id")
}

// coordinatorURL returns the flag value or the configured URL.
func (a *app) coordinatorURL(flag string) string {
	if flag != "" {
		return flag
	}
	return a.settings.CoordinatorURL
}
