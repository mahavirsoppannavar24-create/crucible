package rundir

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/spec"
)

// bundleIndex is bundle/bundle.json: the documents of a bundle without their
// bytes, which live in separate files so they stay readable and diffable.
type bundleIndex struct {
	Digest      string        `json:"digest"`
	Project     *bundleEntry  `json:"project,omitempty"`
	Environment bundleEntry   `json:"environment"`
	Scenarios   []bundleEntry `json:"scenarios"`
}

type bundleEntry struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
	// Path is the path the document was loaded from, as given by the user.
	Path   string `json:"path"`
	Digest string `json:"digest"`
	// File is the document's file relative to the bundle directory.
	File string `json:"file"`
}

func writeBundle(dir string, b *spec.Bundle, digest string) error {
	const op = "rundir.bundle"
	if err := mkdirAllSync(filepath.Join(dir, "scenarios")); err != nil {
		return errs.Wrap(errs.KindStore, op, err, "create bundle directory")
	}
	idx := bundleIndex{Digest: digest, Scenarios: []bundleEntry{}}
	put := func(d spec.Document, file string) (bundleEntry, error) {
		if spec.DigestBytes(d.Bytes) != d.Digest {
			return bundleEntry{}, errs.Newf(errs.KindInternal, op, "document %s: bytes do not match digest %s", d.Path, d.Digest)
		}
		if err := writeFileAtomic(filepath.Join(dir, file), d.Bytes); err != nil {
			return bundleEntry{}, errs.Wrap(errs.KindStore, op, err, "write "+file)
		}
		return bundleEntry{Kind: d.Kind, Name: d.Name, Path: d.Path, Digest: d.Digest, File: file}, nil
	}
	if b.Project != nil {
		e, err := put(*b.Project, "project.yaml")
		if err != nil {
			return err
		}
		idx.Project = &e
	}
	e, err := put(b.Environment, "environment.yaml")
	if err != nil {
		return err
	}
	idx.Environment = e
	for _, d := range b.Scenarios {
		if !ids.ValidName(d.Name) {
			return errs.Newf(errs.KindInvalidSpec, op, "scenario name %q is not valid (%s)", d.Name, ids.NameRule)
		}
		e, err := put(d, filepath.Join("scenarios", d.Name+".yaml"))
		if err != nil {
			return err
		}
		idx.Scenarios = append(idx.Scenarios, e)
	}
	if err := writeJSONAtomic(filepath.Join(dir, BundleIndex), &idx); err != nil {
		return errs.Wrap(errs.KindStore, op, err, "write bundle.json")
	}
	return nil
}

func readBundle(dir string) (*spec.Bundle, error) {
	const op = "rundir.bundle"
	raw, err := os.ReadFile(filepath.Join(dir, BundleIndex))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, errs.Newf(errs.KindNotFound, op, "no bundle at %s", dir)
	}
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, op, err, "read bundle.json")
	}
	var idx bundleIndex
	if err := json.Unmarshal(raw, &idx); err != nil {
		return nil, errs.Wrap(errs.KindStore, op, err, "corrupt bundle.json")
	}
	get := func(e bundleEntry) (spec.Document, error) {
		// Bundle files are addressed relative to the bundle directory;
		// refuse anything that would escape it.
		if !filepath.IsLocal(e.File) {
			return spec.Document{}, errs.Newf(errs.KindStore, op, "bundle entry %q points outside the bundle", e.File)
		}
		b, err := os.ReadFile(filepath.Join(dir, e.File))
		if err != nil {
			return spec.Document{}, errs.Wrap(errs.KindStore, op, err, "read "+e.File)
		}
		if d := spec.DigestBytes(b); d != e.Digest {
			return spec.Document{}, errs.Newf(errs.KindStore, op, "%s: content digest %s does not match %s", e.File, d, e.Digest)
		}
		return spec.Document{Kind: e.Kind, Name: e.Name, Path: e.Path, Digest: e.Digest, Bytes: b}, nil
	}
	out := &spec.Bundle{}
	if idx.Project != nil {
		d, err := get(*idx.Project)
		if err != nil {
			return nil, err
		}
		out.Project = &d
	}
	if out.Environment, err = get(idx.Environment); err != nil {
		return nil, err
	}
	for _, e := range idx.Scenarios {
		d, err := get(e)
		if err != nil {
			return nil, err
		}
		out.Scenarios = append(out.Scenarios, d)
	}
	if d := out.Digest(); d != idx.Digest {
		return nil, errs.Newf(errs.KindStore, op, "bundle digest %s does not match bundle.json (%s)", d, idx.Digest)
	}
	return out, nil
}
