package bolttable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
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
	lg := l.logger
	if merr := markAbsent(lg, l.anchor, filepath.Base(l.path)); merr != nil {
		return merr
	}
	f, _, err := openDataFile(l.anchor, filepath.Base(l.path), os.O_RDWR, lg)
	if err != nil {
		return err
	}
	if perr := prepareRewrite(f); perr != nil {
		closeDescriptor(f)
		return perr
	}
	e, err := startEngine(f, false, lg)
	if err != nil {
		return err
	}
	return writeLayout(e, f, uint32(layout))
}

// writeLayout writes the layout record in one write transaction of e, which
// runs on f, then closes e; after a rollback that panicked or ended the
// goroutine it releases f instead, since the engine's close would wait
// forever on the writer lock the rollback left held. A failed commit is
// placed as an open's is: ErrCommit when e serves its predecessor, else
// ErrCommitUnknown.
func writeLayout(e *bbolt.DB, f *os.File, layout uint32) (err error) {
	abandoned := false
	defer func() {
		if abandoned {
			releaseEngineFile(f)
			return
		}
		if cerr := engineClose(e); cerr != nil {
			err = errors.Join(err, fmt.Errorf("%w: %w", ErrCloseFailed, engineCause(cerr)))
		}
	}()
	tx, err := beginEngine(e, true)
	if err != nil {
		return engineCause(err)
	}
	var st commitState
	ended := false
	var rolled *PanicError
	rollback := func() {
		if !ended {
			ended = true
			rolled = rollbackEngine(tx, func(*PanicError, bool) { abandoned = true })
		}
	}
	defer func() {
		rollback()
		if rolled != nil {
			err = errors.Join(err, rolled)
		}
	}()
	err = guardFault("layout rewrite", func() error {
		lib := tx.Bucket(libraryBucket)
		if lib == nil {
			return &CorruptError{Namespace: libraryName, What: CorruptRecord}
		}
		return engineCause(lib.Put(layoutKeyName, binary.BigEndian.AppendUint32(nil, layout)))
	})
	if err != nil {
		return err
	}
	attempted := tx.ID()
	_, cerr := commitEngine(tx, commitHook, &st, &ended)
	if cerr == nil {
		return nil
	}
	rollback()
	if !metaBefore(e, attempted) {
		return fmt.Errorf("%w: the layout record's commit: %w", ErrCommitUnknown, cerr)
	}
	return fmt.Errorf("%w: the layout record's commit: %w", ErrCommit, cerr)
}

// markAbsent sets up no directory, so a copied fixture's tree stays as
// it was copied.
func markAbsent(l *slog.Logger, anchor *os.Root, base string) error {
	root, err := existingRoot(l, dataDir(anchor), privateDirName(base))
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
