package rundir

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
)

// Blobs is a content-addressed blob store using the journal.FileBlobs layout
// (dir/sha256/<2 hex>/<62 hex>), with durable writes: every blob is fsynced
// before it is renamed into place. A trial result is written only after its
// journal blob, so a recorded result never references a blob that a power
// loss could have left empty.
type Blobs struct {
	dir string
	fb  journal.FileBlobs
}

// NewBlobs returns a store rooted at dir (the run directory's blobs/).
func NewBlobs(dir string) *Blobs {
	return &Blobs{dir: dir, fb: journal.FileBlobs{Dir: dir}}
}

// Dir returns the root directory of the store.
func (b *Blobs) Dir() string { return b.dir }

func (b *Blobs) path(digest string) (string, error) {
	h, err := journal.ParseDigest(digest)
	if err != nil {
		return "", errs.Wrap(errs.KindStore, "rundir.blobs", err, "invalid digest")
	}
	return filepath.Join(b.dir, "sha256", h[:2], h[2:]), nil
}

// Put implements journal.BlobStore. Storing the same bytes twice is a no-op.
func (b *Blobs) Put(ctx context.Context, data []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	d := journal.Digest(data)
	p, err := b.path(d)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(p); err == nil {
		return d, nil
	}
	if err := mkdirAllSync(filepath.Dir(p)); err != nil {
		return "", errs.Wrap(errs.KindStore, "rundir.blobs", err, "create blob directory")
	}
	if err := writeFileAtomic(p, data); err != nil {
		return "", errs.Wrap(errs.KindStore, "rundir.blobs", err, "write blob "+d)
	}
	return d, nil
}

// Get implements journal.BlobReader; content is verified against the digest.
func (b *Blobs) Get(ctx context.Context, digest string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return b.fb.Get(ctx, digest)
}

// Has implements journal.BlobStore.
func (b *Blobs) Has(ctx context.Context, digest string) (bool, error) {
	return b.fb.Has(ctx, digest)
}

// unboundBlobs is the blob store of a Store that has no writable run yet.
type unboundBlobs struct{}

func (unboundBlobs) err() error {
	return errs.New(errs.KindStore, "rundir.blobs", "no run has been created in this store").
		WithHint("call CreateRun (or rundir.Create) before writing blobs")
}

func (u unboundBlobs) Put(context.Context, []byte) (string, error) { return "", u.err() }
func (u unboundBlobs) Get(_ context.Context, d string) ([]byte, error) {
	return nil, errors.Join(u.err(), fs.ErrNotExist)
}
func (unboundBlobs) Has(context.Context, string) (bool, error) { return false, nil }
