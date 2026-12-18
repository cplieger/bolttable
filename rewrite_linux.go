package bolttable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"

	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
)

func init() { seam.RewriteLayout = rewriteLayout }

func rewriteLayout(lock any, offset int) (err error) {
	l, ok := lock.(*Lock)
	if !ok || l == nil || l.anchor == nil {
		return fmt.Errorf("%w: RewriteLayout needs a held *bolttable.Lock", ErrMisuse)
	}
	layout := int64(servedLayout) + int64(offset)
	if layout < 0 || layout > math.MaxUint32 {
		return fmt.Errorf("%w: RewriteLayout: layout %d is outside a uint32", ErrMisuse, layout)
	}
	if aerr := l.adopt(l.path); aerr != nil {
		return aerr
	}
	defer l.unadopt()
	if merr := markAbsent(l.anchor, filepath.Base(l.path)); merr != nil {
		return merr
	}
	f, err := openDataFile(l.anchor, filepath.Base(l.path), os.O_RDWR)
	if err != nil {
		return err
	}
	if perr := prepareRewrite(f); perr != nil {
		closeDescriptor(f)
		return perr
	}
	e, err := startEngine(f, false, openLogger(nil, ""))
	if err != nil {
		return err
	}
	defer func() {
		if cerr := engineClose(e.Close); cerr != nil {
			err = errors.Join(err, fmt.Errorf("%w: %w", ErrCloseFailed, engineCause(cerr)))
		}
	}()
	return engineCause(e.Update(func(tx *bbolt.Tx) error {
		lib := tx.Bucket(libraryBucket)
		if lib == nil {
			return &CorruptError{Namespace: libraryName, What: CorruptRecord}
		}
		return lib.Put(layoutKeyName, binary.BigEndian.AppendUint32(nil, uint32(layout))) //nolint:gosec // G115: rewriteLayout checks that layout fits a uint32
	}))
}

// markAbsent is the writable open's install-mark refusal over the private
// directory only if it exists: a fixture rewrite creates and syncs no
// directory.
func markAbsent(anchor *os.Root, base string) error {
	root, err := existingRoot(dataDir(anchor), privateDirName(base))
	if err != nil || root.Root == nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return (&privateDir{root: root}).markStands()
}

// prepareRewrite skips the open's layout check, so a fixture already
// storing a layout the build refuses can be rewritten again.
func prepareRewrite(f *os.File) error {
	if err := lockData(f, "", true); err != nil {
		return err
	}
	pages, err := checkFile(f)
	if err != nil {
		return err
	}
	return durableMeta(f, pages)
}
