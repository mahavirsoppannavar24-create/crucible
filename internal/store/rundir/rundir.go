// Package rundir implements store.Store on a local run directory:
//
//	<root>/<run-id>/
//	  run.json                                   model.Run, rewritten atomically
//	  bundle/bundle.json                         document index with digests
//	  bundle/environment.yaml, project.yaml, scenarios/<name>.yaml
//	  audit.jsonl                                guard and operator decisions
//	  scenarios/<name>/trials/<index>/journal.jsonl
//	  scenarios/<name>/trials/<index>/result.json
//	  blobs/sha256/<2 hex>/<62 hex>
//
// Every file except the append-only audit log and the journal (which the
// runner appends and flushes per event) is written with temp file, fsync and
// rename. result.json is the last file written for a trial, so a trial is
// recorded if and only if its result file exists: a crash mid-trial leaves a
// verifiable journal prefix and no result. Likewise run.json is written after
// the bundle, so a run directory without run.json is not a run.
//
// A run directory is self-contained (relative paths only): it can be copied
// anywhere and reopened with Open.
//
// A Store is rooted at a runs directory. It can read every run under the
// root, and it writes to exactly one run: the one passed to Create, the run
// directory passed to Open, or the first run created through CreateRun on a
// store from OpenRoot.
package rundir

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
)

// File and directory names of the layout.
const (
	RunFile      = "run.json"
	BundleDir    = "bundle"
	BundleIndex  = "bundle.json"
	AuditFile    = "audit.jsonl"
	ScenariosDir = "scenarios"
	TrialsDir    = "trials"
	JournalFile  = "journal.jsonl"
	ResultFile   = "result.json"
	BlobsDir     = "blobs"
)

var _ store.Store = (*Store)(nil)

// Store is a run-directory store. It is safe for concurrent use within one
// process; it does not coordinate with other processes writing the same run
// directory (local runs have a single writer).
type Store struct {
	root string
	now  func() time.Time

	mu      sync.Mutex
	closed  bool
	dirs    map[ids.RunID]string // run id -> directory, for runs not at root/<id>
	current ids.RunID            // the writable run, "" until bound
	blobs   *Blobs
	// pending holds audit records for runs whose directory does not exist
	// yet (the guard authorizes before the run is created); they are copied
	// into the run's audit log when the run is created.
	pending map[ids.RunID][]model.AuditRecord

	trialMu sync.Mutex
	trials  map[string]*sync.Mutex
}

// OpenRoot returns a store over the runs directory root (created if
// missing) with no writable run; the first CreateRun binds it.
func OpenRoot(root string) (*Store, error) {
	if root == "" {
		return nil, errs.New(errs.KindUsage, "rundir.open", "run directory root is empty")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, "rundir.open", err, "resolve root")
	}
	if err := mkdirAllSync(abs); err != nil {
		return nil, errs.Wrap(errs.KindStore, "rundir.open", err, "create runs directory "+abs)
	}
	return &Store{
		root:    abs,
		now:     time.Now,
		dirs:    map[ids.RunID]string{},
		pending: map[ids.RunID][]model.AuditRecord{},
		trials:  map[string]*sync.Mutex{},
	}, nil
}

// Create creates the run directory root/<run.ID> with its bundle and
// run.json and returns a store writing to it.
func Create(root string, run *model.Run, bundle *spec.Bundle) (*Store, error) {
	s, err := OpenRoot(root)
	if err != nil {
		return nil, err
	}
	if err := s.CreateRun(context.Background(), run, bundle); err != nil {
		return nil, err
	}
	return s, nil
}

// Open opens an existing run directory (which may have been copied or
// renamed) and returns a store writing to it. Its parent directory is the
// root for ListRuns.
func Open(runDir string) (*Store, error) {
	abs, err := filepath.Abs(runDir)
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, "rundir.open", err, "resolve run directory")
	}
	run, err := readRun(filepath.Join(abs, RunFile))
	if err != nil {
		return nil, err
	}
	s := &Store{
		root:    filepath.Dir(abs),
		now:     time.Now,
		dirs:    map[ids.RunID]string{run.ID: abs},
		current: run.ID,
		blobs:   NewBlobs(filepath.Join(abs, BlobsDir)),
		pending: map[ids.RunID][]model.AuditRecord{},
		trials:  map[string]*sync.Mutex{},
	}
	return s, nil
}

// Root returns the runs directory.
func (s *Store) Root() string { return s.root }

// RunID returns the writable run, or "" when none is bound.
func (s *Store) RunID() ids.RunID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current
}

// Dir returns the directory of the writable run, or "" when none is bound.
func (s *Store) Dir() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current == "" {
		return ""
	}
	return s.dirForLocked(s.current)
}

func (s *Store) dirForLocked(id ids.RunID) string {
	if d, ok := s.dirs[id]; ok {
		return d
	}
	return filepath.Join(s.root, string(id))
}

func (s *Store) dirFor(id ids.RunID) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dirForLocked(id)
}

func (s *Store) checkOpen(op string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errs.New(errs.KindStore, op, "store is closed")
	}
	return nil
}

// writable returns the directory of the bound run and checks that id is it.
func (s *Store) writable(op string, id ids.RunID) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return "", errs.New(errs.KindStore, op, "store is closed")
	}
	if id == "" || id != s.current {
		if _, err := os.Stat(filepath.Join(s.dirForLocked(id), RunFile)); id == "" || err != nil {
			return "", errs.Newf(errs.KindNotFound, op, "run %q does not exist in this store", id)
		}
		return "", errs.Newf(errs.KindConflict, op, "run %s is read-only in this store", id).
			WithHint("open the run directory with rundir.Open to modify it")
	}
	return s.dirForLocked(id), nil
}

// TrialDir returns (creating it) the directory of one trial of the bound run.
func (s *Store) TrialDir(scenario string, index int) (string, error) {
	if !ids.ValidName(scenario) {
		return "", errs.Newf(errs.KindInvalidSpec, "rundir.trial", "invalid scenario name %q", scenario)
	}
	if index < 0 {
		return "", errs.Newf(errs.KindInvalidSpec, "rundir.trial", "invalid trial index %d", index)
	}
	id := s.RunID()
	dir, err := s.writable("rundir.trial", id)
	if err != nil {
		return "", err
	}
	td := trialDir(dir, scenario, index)
	if err := mkdirAllSync(td); err != nil {
		return "", errs.Wrap(errs.KindStore, "rundir.trial", err, "create trial directory")
	}
	return td, nil
}

// JournalPath returns the journal file path of one trial of the bound run,
// creating the trial directory. The runner writes the journal there
// directly, so a crash leaves a verifiable prefix inside the run directory.
func (s *Store) JournalPath(scenario string, index int) (string, error) {
	td, err := s.TrialDir(scenario, index)
	if err != nil {
		return "", err
	}
	return filepath.Join(td, JournalFile), nil
}

func trialDir(runDir, scenario string, index int) string {
	return filepath.Join(runDir, ScenariosDir, scenario, TrialsDir, strconv.Itoa(index))
}

// CreateRun implements store.Store. Creating a run that already exists with
// the same bundle digest is a no-op (a retried create); any other existing
// run with that id is a conflict.
func (s *Store) CreateRun(ctx context.Context, run *model.Run, bundle *spec.Bundle) error {
	const op = "rundir.create"
	if err := ctx.Err(); err != nil {
		return err
	}
	if run == nil || bundle == nil {
		return errs.New(errs.KindInternal, op, "run and bundle are required")
	}
	if _, err := ids.ParseRunID(string(run.ID)); err != nil {
		return errs.Wrap(errs.KindInvalidSpec, op, err, "invalid run id")
	}
	digest := bundle.Digest()
	if run.BundleDigest != "" && run.BundleDigest != digest {
		return errs.Newf(errs.KindInternal, op, "run bundle digest %s does not match the bundle (%s)", run.BundleDigest, digest)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errs.New(errs.KindStore, op, "store is closed")
	}
	if s.current != "" && s.current != run.ID {
		return errs.Newf(errs.KindConflict, op, "this store already writes run %s", s.current).
			WithHint("open a new store for each run")
	}
	dir := s.dirForLocked(run.ID)
	if existing, err := readRun(filepath.Join(dir, RunFile)); err == nil {
		if existing.BundleDigest == digest {
			s.bindLocked(run.ID, dir)
			return nil
		}
		return errs.Newf(errs.KindConflict, op, "run %s already exists with a different bundle", run.ID)
	} else if !errs.Is(err, errs.KindNotFound) {
		return err
	}
	r := *run
	r.BundleDigest = digest
	if err := mkdirAllSync(dir); err != nil {
		return errs.Wrap(errs.KindStore, op, err, "create run directory")
	}
	if err := writeBundle(filepath.Join(dir, BundleDir), bundle, digest); err != nil {
		return err
	}
	if err := mkdirAllSync(filepath.Join(dir, BlobsDir)); err != nil {
		return errs.Wrap(errs.KindStore, op, err, "create blob directory")
	}
	for _, rec := range s.pending[run.ID] {
		if err := appendAudit(filepath.Join(dir, AuditFile), rec); err != nil {
			return err
		}
	}
	delete(s.pending, run.ID)
	// run.json last: its presence is what makes the directory a run.
	if err := writeJSONAtomic(filepath.Join(dir, RunFile), &r); err != nil {
		return errs.Wrap(errs.KindStore, op, err, "write run.json")
	}
	s.bindLocked(run.ID, dir)
	return nil
}

func (s *Store) bindLocked(id ids.RunID, dir string) {
	s.current = id
	if dir != filepath.Join(s.root, string(id)) {
		s.dirs[id] = dir
	}
	s.blobs = NewBlobs(filepath.Join(dir, BlobsDir))
}

// SetRunState implements store.Store. Entering running sets Started (once);
// entering a terminal state sets Finished. Setting the current terminal
// state again with the same message is a no-op; any other transition out of
// a terminal state is a conflict.
func (s *Store) SetRunState(ctx context.Context, id ids.RunID, st model.RunState, errMsg string) error {
	const op = "rundir.set_state"
	if err := ctx.Err(); err != nil {
		return err
	}
	switch st {
	case model.RunPending, model.RunRunning, model.RunCancelling, model.RunCancelled, model.RunCompleted, model.RunFailed:
	default:
		return errs.Newf(errs.KindInternal, op, "unknown run state %q", st)
	}
	dir, err := s.writable(op, id)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	path := filepath.Join(dir, RunFile)
	run, err := readRun(path)
	if err != nil {
		return err
	}
	if run.State.Terminal() {
		if run.State == st && run.Error == errMsg {
			return nil
		}
		return errs.Newf(errs.KindConflict, op, "run %s is %s; it cannot become %s", id, run.State, st)
	}
	now := s.now().UTC()
	run.State = st
	run.Error = errMsg
	if st == model.RunRunning && run.Started == nil {
		run.Started = &now
	}
	if st.Terminal() {
		run.Finished = &now
	}
	if err := writeJSONAtomic(path, run); err != nil {
		return errs.Wrap(errs.KindStore, op, err, "write run.json")
	}
	return nil
}

func (s *Store) trialLock(key string) *sync.Mutex {
	s.trialMu.Lock()
	defer s.trialMu.Unlock()
	m, ok := s.trials[key]
	if !ok {
		m = &sync.Mutex{}
		s.trials[key] = m
	}
	return m
}

// RecordTrial implements store.Store: the first result recorded for a trial
// wins; recording the same attempt again is a no-op and a different attempt
// is errs.KindConflict. The journal blob must already be stored.
func (s *Store) RecordTrial(ctx context.Context, res *model.TrialResult) error {
	const op = "rundir.record_trial"
	if err := ctx.Err(); err != nil {
		return err
	}
	if res == nil {
		return errs.New(errs.KindInternal, op, "nil result")
	}
	if !ids.ValidName(res.Scenario) || res.Index < 0 {
		return errs.Newf(errs.KindInvalidSpec, op, "invalid trial %s/%d", res.Scenario, res.Index)
	}
	dir, err := s.writable(op, res.Run)
	if err != nil {
		return err
	}
	run, err := readRun(filepath.Join(dir, RunFile))
	if err != nil {
		return err
	}
	known := false
	for _, sc := range run.Scenarios {
		if sc.Name == res.Scenario {
			known = true
		}
	}
	if !known {
		return errs.Newf(errs.KindNotFound, op, "scenario %q is not part of run %s", res.Scenario, res.Run)
	}
	if res.JournalBlob != "" {
		ok, err := s.BlobStore().Has(ctx, res.JournalBlob)
		if err != nil {
			return errs.Wrap(errs.KindStore, op, err, "check journal blob")
		}
		if !ok {
			return errs.Newf(errs.KindStore, op, "journal blob %s of trial %s is not stored", res.JournalBlob, res.Key())
		}
	}
	td := trialDir(dir, res.Scenario, res.Index)
	lock := s.trialLock(td)
	lock.Lock()
	defer lock.Unlock()
	path := filepath.Join(td, ResultFile)
	if prev, err := readResult(path); err == nil {
		if prev.Attempt == res.Attempt {
			return nil
		}
		return errs.Newf(errs.KindConflict, op, "trial %s is already recorded (attempt %d); attempt %d rejected", res.Key(), prev.Attempt, res.Attempt)
	} else if !errs.Is(err, errs.KindNotFound) {
		return err
	}
	if err := mkdirAllSync(td); err != nil {
		return errs.Wrap(errs.KindStore, op, err, "create trial directory")
	}
	if err := writeJSONAtomic(path, res); err != nil {
		return errs.Wrap(errs.KindStore, op, err, "write result.json")
	}
	return nil
}

// BlobStore implements store.Store: the bound run's blob store.
func (s *Store) BlobStore() journal.BlobStore {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.blobs == nil {
		return unboundBlobs{}
	}
	return s.blobs
}

// Blobs implements store.Reader. Lookups try the bound run first and then
// the blob directories of the other runs under the root, so a root store
// can read the journals of every run it lists. Content is digest-verified,
// so where a blob is found does not matter.
func (s *Store) Blobs() journal.BlobReader { return rootBlobs{s} }

type rootBlobs struct{ s *Store }

func (r rootBlobs) Get(ctx context.Context, digest string) ([]byte, error) {
	if b, ok := r.s.BlobStore().(*Blobs); ok {
		data, err := b.Get(ctx, digest)
		if err == nil || !errors.Is(err, fs.ErrNotExist) {
			return data, err
		}
	}
	entries, err := os.ReadDir(r.s.root)
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, "rundir.blobs", err, "list runs")
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		data, err := NewBlobs(filepath.Join(r.s.root, e.Name(), BlobsDir)).Get(ctx, digest)
		if err == nil {
			return data, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	return nil, fmt.Errorf("rundir: blob %s: %w", digest, fs.ErrNotExist)
}

// Audit implements store.Store. Records for an existing run are appended to
// its audit.jsonl. Records that precede the run's creation (the guard runs
// before anything is written) go to <root>/audit.jsonl at once, so a refused
// run is audited durably, and are copied into the run's own log when the
// run is created.
func (s *Store) Audit(ctx context.Context, rec model.AuditRecord) error {
	const op = "rundir.audit"
	if err := ctx.Err(); err != nil {
		return err
	}
	if rec.At.IsZero() {
		rec.At = s.now().UTC()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errs.New(errs.KindStore, op, "store is closed")
	}
	if rec.Run != "" {
		dir := s.dirForLocked(rec.Run)
		if _, err := os.Stat(filepath.Join(dir, RunFile)); err == nil {
			return appendAudit(filepath.Join(dir, AuditFile), rec)
		}
		if _, err := ids.ParseRunID(string(rec.Run)); err == nil {
			s.pending[rec.Run] = append(s.pending[rec.Run], rec)
		}
	}
	return appendAudit(filepath.Join(s.root, AuditFile), rec)
}

func appendAudit(path string, rec model.AuditRecord) error {
	b, err := json.Marshal(rec)
	if err != nil {
		return errs.Wrap(errs.KindInternal, "rundir.audit", err, "encode audit record")
	}
	if err := appendSync(path, append(b, '\n')); err != nil {
		return errs.Wrap(errs.KindStore, "rundir.audit", err, "append audit record")
	}
	return nil
}

// Close implements store.Store. Further calls fail.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

// GetRun implements store.Reader.
func (s *Store) GetRun(ctx context.Context, id ids.RunID) (*model.Run, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.checkOpen("rundir.get_run"); err != nil {
		return nil, err
	}
	run, err := readRun(filepath.Join(s.dirFor(id), RunFile))
	if err != nil {
		return nil, err
	}
	if run.ID != id {
		return nil, errs.Newf(errs.KindStore, "rundir.get_run", "directory for run %s holds run %s", id, run.ID)
	}
	return run, nil
}

// ListRuns implements store.Reader: runs under the root (and the opened run
// directory), most recent first. Directories without run.json are not runs.
func (s *Store) ListRuns(ctx context.Context, f store.RunFilter) ([]model.Run, error) {
	const op = "rundir.list_runs"
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.checkOpen(op); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(s.root)
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, op, err, "list "+s.root)
	}
	dirs := map[string]bool{}
	for _, e := range entries {
		if e.IsDir() {
			dirs[filepath.Join(s.root, e.Name())] = true
		}
	}
	s.mu.Lock()
	for _, d := range s.dirs {
		dirs[d] = true
	}
	s.mu.Unlock()
	var runs []model.Run
	seen := map[ids.RunID]bool{}
	for d := range dirs {
		run, err := readRun(filepath.Join(d, RunFile))
		if errs.Is(err, errs.KindNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if seen[run.ID] {
			continue
		}
		seen[run.ID] = true
		if f.Label != "" && run.Label != f.Label {
			continue
		}
		if f.State != "" && run.State != f.State {
			continue
		}
		runs = append(runs, *run)
	}
	sort.Slice(runs, func(i, j int) bool {
		if !runs[i].Created.Equal(runs[j].Created) {
			return runs[i].Created.After(runs[j].Created)
		}
		return runs[i].ID > runs[j].ID
	})
	limit := f.Limit
	if limit <= 0 {
		limit = 50
	}
	if len(runs) > limit {
		runs = runs[:limit]
	}
	return runs, nil
}

// ListTrials implements store.Reader: recorded trials (those with a
// result.json) ordered by scenario then index.
func (s *Store) ListTrials(ctx context.Context, id ids.RunID, scenario string) ([]model.TrialResult, error) {
	const op = "rundir.list_trials"
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := s.GetRun(ctx, id); err != nil {
		return nil, err
	}
	dir := s.dirFor(id)
	var names []string
	if scenario != "" {
		if !ids.ValidName(scenario) {
			return nil, errs.Newf(errs.KindInvalidSpec, op, "invalid scenario name %q", scenario)
		}
		names = []string{scenario}
	} else {
		entries, err := os.ReadDir(filepath.Join(dir, ScenariosDir))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, errs.Wrap(errs.KindStore, op, err, "list scenarios")
		}
		for _, e := range entries {
			if e.IsDir() && ids.ValidName(e.Name()) {
				names = append(names, e.Name())
			}
		}
		sort.Strings(names)
	}
	out := []model.TrialResult{}
	for _, name := range names {
		tdir := filepath.Join(dir, ScenariosDir, name, TrialsDir)
		entries, err := os.ReadDir(tdir)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, errs.Wrap(errs.KindStore, op, err, "list trials")
		}
		var idx []int
		for _, e := range entries {
			n, err := strconv.Atoi(e.Name())
			if e.IsDir() && err == nil && n >= 0 && strconv.Itoa(n) == e.Name() {
				idx = append(idx, n)
			}
		}
		sort.Ints(idx)
		for _, n := range idx {
			res, err := readResult(filepath.Join(tdir, strconv.Itoa(n), ResultFile))
			if errs.Is(err, errs.KindNotFound) {
				// No result.json: the trial was not recorded (crash or
				// in flight).
				continue
			}
			if err != nil {
				return nil, err
			}
			out = append(out, *res)
		}
	}
	return out, nil
}

// GetBundle implements store.Reader. Every document is verified against its
// recorded digest and the bundle against the run's bundle digest.
func (s *Store) GetBundle(ctx context.Context, id ids.RunID) (*spec.Bundle, error) {
	run, err := s.GetRun(ctx, id)
	if err != nil {
		return nil, err
	}
	b, err := readBundle(filepath.Join(s.dirFor(id), BundleDir))
	if err != nil {
		return nil, err
	}
	if d := b.Digest(); d != run.BundleDigest {
		return nil, errs.Newf(errs.KindStore, "rundir.get_bundle", "bundle digest %s does not match run %s (%s)", d, id, run.BundleDigest)
	}
	return b, nil
}

func readRun(path string) (*model.Run, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, errs.Newf(errs.KindNotFound, "rundir.read_run", "no run at %s", filepath.Dir(path))
	}
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, "rundir.read_run", err, "read "+path)
	}
	var run model.Run
	if err := json.Unmarshal(b, &run); err != nil {
		return nil, errs.Wrap(errs.KindStore, "rundir.read_run", err, "corrupt "+path)
	}
	return &run, nil
}

func readResult(path string) (*model.TrialResult, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, errs.Newf(errs.KindNotFound, "rundir.read_result", "no result at %s", path)
	}
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, "rundir.read_result", err, "read "+path)
	}
	var res model.TrialResult
	if err := json.Unmarshal(b, &res); err != nil {
		return nil, errs.Wrap(errs.KindStore, "rundir.read_result", err, "corrupt "+path)
	}
	return &res, nil
}

func writeJSONAtomic(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(path, append(b, '\n'))
}
