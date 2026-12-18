package bolttable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
)

func init() { seam.Rewrite = rewrite }

// blockedIndex is the index name Rewriting.Block stores: no declaration
// can name it, since an index name starts with a lowercase letter.
const blockedIndex = "_blocked"

func rewrite(lock any, r seam.Rewriting) (err error) {
	l, ok := lock.(*Lock)
	if !ok || l == nil || l.anchor == nil {
		return fmt.Errorf("%w: Rewrite needs a held *bolttable.Lock", ErrMisuse)
	}
	layout := int64(servedLayout) + int64(r.Layout)
	if layout < 0 || layout > math.MaxUint32 {
		return fmt.Errorf("%w: Rewrite: layout %d is outside a uint32", ErrMisuse, layout)
	}
	if aerr := l.adopt(l.path); aerr != nil {
		return aerr
	}
	defer l.unadopt()
	f, err := openDataFile(l.anchor, filepath.Base(l.path), os.O_RDWR)
	if err != nil {
		return err
	}
	if perr := prepareRewrite(f, r != seam.Rewriting{}); perr != nil || r == (seam.Rewriting{}) {
		closeDescriptor(f)
		return perr
	}
	e, err := startEngine(f, false, openLogger(nil, ""))
	if err != nil {
		return err
	}
	defer func() {
		if cerr := e.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("%w: %w", ErrCloseFailed, engineCause(cerr)))
		}
	}()
	var changed error // change's own answer, which is path-free
	err = e.Update(func(tx *bbolt.Tx) error {
		changed = change(tx, r, layout)
		return changed
	})
	if changed != nil {
		return changed
	}
	return engineCause(err)
}

// prepareRewrite takes f's engine lock and checks its pages as an open
// does, and for a rewrite that writes makes the meta pages durable first.
func prepareRewrite(f *os.File, write bool) error {
	if err := lockData(f, "", true); err != nil {
		return err
	}
	fi, err := f.Stat()
	if err != nil {
		return fileError(FileData, "", err)
	}
	pages, err := checkPages(f, fi.Size())
	if err != nil || !write {
		return err
	}
	return durableMeta(f, pages)
}

func change(tx *bbolt.Tx, r seam.Rewriting, layout int64) error {
	lib := tx.Bucket(libraryBucket)
	if lib == nil {
		return &CorruptError{Namespace: libraryName, What: CorruptRecord}
	}
	if r.Layout != 0 {
		if err := lib.Put(layoutKeyName, binary.BigEndian.AppendUint32(nil, uint32(layout))); err != nil { //nolint:gosec // G115: rewrite checks that layout fits a uint32
			return engineCause(err)
		}
	}
	if r.Block {
		return blockFirstTable(lib, tx)
	}
	return nil
}

func blockFirstTable(lib *bbolt.Bucket, tx *bbolt.Tx) error {
	manifests, err := storedManifests(tx, nil) // Rewrite has no schema: every location reads [*]
	if err != nil {
		return err
	}
	for _, m := range manifests {
		if len(m.tables) == 0 {
			continue
		}
		t := &m.tables[0]
		blocked := derivedID{kind: 'i', name: blockedIndex, revision: "1"}
		if slices.ContainsFunc(t.derived, func(d derivedID) bool { return compareDerived(d, blocked) == 0 }) {
			return nil
		}
		t.derived = append(t.derived, blocked)
		slices.SortFunc(t.derived, compareDerived)
		b, _ := m.encode()
		return engineCause(lib.Bucket(manifestBucket).Put([]byte(m.namespace), b))
	}
	return fmt.Errorf("%w: Rewrite: the file stores no table", ErrMisuse)
}
