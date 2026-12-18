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
	abandoned, err := writeLayout(e, uint32(layout))
	if abandoned {
		// The engine's close would wait forever on the writer lock the
		// rollback left held.
		releaseEngineFile(f)
		return err
	}
	if cerr := engineClose(e.Close); cerr != nil {
		err = errors.Join(err, fmt.Errorf("%w: %w", ErrCloseFailed, engineCause(cerr)))
	}
	return err
}

// writeLayout writes the layout record in one write transaction of e;
// abandoned reports a rollback that did not finish.
func writeLayout(e *bbolt.DB, layout uint32) (abandoned bool, err error) {
	tx, err := beginEngine(e, true)
	if err != nil {
		return false, engineCause(err)
	}
	err = guardFault("layout rewrite", func() error {
		lib := tx.Bucket(libraryBucket)
		if lib == nil {
			return &CorruptError{Namespace: libraryName, What: CorruptRecord}
		}
		return engineCause(lib.Put(layoutKeyName, binary.BigEndian.AppendUint32(nil, layout)))
	})
	if err == nil {
		err = commitEngine(tx)
	}
	if err != nil {
		if rerr := rollbackEngine(tx); rerr != nil {
			return true, errors.Join(err, rerr)
		}
	}
	return false, err
}

// markAbsent sets up no directory, so a copied fixture's tree stays as
// it was copied.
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
