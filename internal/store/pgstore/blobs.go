package pgstore

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sort"

	"github.com/jackc/pgx/v5"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
)

// Blobs is a content-addressed journal.BlobStore in the blobs table.
// Content is verified against its digest on every write and every read, so
// a corrupted row surfaces as journal.ErrCorrupt instead of propagating
// into a replay or report.
type Blobs struct {
	db DB
}

// Blobs implements store.Reader.
func (s *Store) Blobs() journal.BlobReader { return s.blobs }

// BlobStore implements store.Store.
func (s *Store) BlobStore() journal.BlobStore { return s.blobs }

// BlobsOn returns a blob store bound to db (for use inside a transaction).
func BlobsOn(db DB) *Blobs { return &Blobs{db: db} }

// Put implements journal.BlobStore. It is idempotent.
func (b *Blobs) Put(ctx context.Context, data []byte) (string, error) {
	return putBlob(ctx, b.db, journal.Digest(data), data)
}

// PutDigest stores data under a digest declared by the caller (an upload)
// and refuses content that does not hash to it.
func (b *Blobs) PutDigest(ctx context.Context, digest string, data []byte) error {
	_, err := putBlob(ctx, b.db, digest, data)
	return err
}

// Get implements journal.BlobReader. A missing blob wraps fs.ErrNotExist.
func (b *Blobs) Get(ctx context.Context, digest string) ([]byte, error) {
	return getBlob(ctx, b.db, digest)
}

// Has implements journal.BlobStore.
func (b *Blobs) Has(ctx context.Context, digest string) (bool, error) {
	if _, err := journal.ParseDigest(digest); err != nil {
		return false, errs.Wrap(errs.KindUsage, "pgstore.blob", err, "invalid digest")
	}
	var one int
	err := b.db.QueryRow(ctx, "SELECT 1 FROM blobs WHERE digest = $1", digest).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, wrapDB("pgstore.blob", err, "look up blob")
	}
	return true, nil
}

// Missing returns the digests (deduplicated, sorted) that are not stored.
func (b *Blobs) Missing(ctx context.Context, digests []string) ([]string, error) {
	return MissingBlobs(ctx, b.db, digests)
}

// MissingBlobs returns the digests (deduplicated, sorted) that are not
// stored. Malformed digests are errs.KindUsage.
func MissingBlobs(ctx context.Context, db DB, digests []string) ([]string, error) {
	uniq := map[string]bool{}
	for _, d := range digests {
		if _, err := journal.ParseDigest(d); err != nil {
			return nil, errs.Wrap(errs.KindUsage, "pgstore.blob", err, "invalid digest")
		}
		uniq[d] = true
	}
	if len(uniq) == 0 {
		return []string{}, nil
	}
	list := make([]string, 0, len(uniq))
	for d := range uniq {
		list = append(list, d)
	}
	rows, err := db.Query(ctx, "SELECT digest FROM blobs WHERE digest = ANY($1)", list)
	if err != nil {
		return nil, wrapDB("pgstore.blob", err, "look up blobs")
	}
	have, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, wrapDB("pgstore.blob", err, "look up blobs")
	}
	for _, d := range have {
		delete(uniq, d)
	}
	out := make([]string, 0, len(uniq))
	for d := range uniq {
		out = append(out, d)
	}
	sort.Strings(out)
	return out, nil
}

func putBlob(ctx context.Context, db DB, digest string, data []byte) (string, error) {
	const op = "pgstore.blob_put"
	if _, err := journal.ParseDigest(digest); err != nil {
		return "", errs.Wrap(errs.KindUsage, op, err, "invalid digest")
	}
	if got := journal.Digest(data); got != digest {
		return "", errs.Newf(errs.KindUsage, op, "content digests to %s, not the declared %s", got, digest).WithSubject(digest)
	}
	_, err := db.Exec(ctx, `
INSERT INTO blobs (digest, size, content) VALUES ($1, $2, $3)
ON CONFLICT (digest) DO NOTHING`, digest, int64(len(data)), data)
	if err != nil {
		return "", wrapDB(op, err, "store blob")
	}
	return digest, nil
}

func getBlob(ctx context.Context, db DB, digest string) ([]byte, error) {
	const op = "pgstore.blob_get"
	if _, err := journal.ParseDigest(digest); err != nil {
		return nil, errs.Wrap(errs.KindUsage, op, err, "invalid digest")
	}
	var data []byte
	err := db.QueryRow(ctx, "SELECT content FROM blobs WHERE digest = $1", digest).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errs.Wrap(errs.KindNotFound, op, fmt.Errorf("blob %s: %w", digest, fs.ErrNotExist), "blob not found")
	}
	if err != nil {
		return nil, wrapDB(op, err, "read blob")
	}
	if got := journal.Digest(data); got != digest {
		return nil, errs.Wrap(errs.KindStore, op, fmt.Errorf("%w: blob %s content digests to %s", journal.ErrCorrupt, digest, got), "stored blob failed verification")
	}
	return data, nil
}
