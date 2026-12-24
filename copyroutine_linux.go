package bolttable

import (
	"bytes"
	"errors"
	"slices"
	"syscall"

	"go.etcd.io/bbolt"
)

// copyCommitBytes bounds the keys and values one commit of a copy writes;
// a larger value commits alone.
const copyCommitBytes = 16 << 20

// copyCommitHook, when set by a test, runs before the n-th commit of a
// copy's engine, from 1; an error it answers replaces the commit.
var copyCommitHook func(n int) error

// errCopyEnded stops a copy whose context is done; fillSecond
// answers the context's error in its place.
var errCopyEnded = errors.New("bolttable: the copy's context ended")

// copyEstimate is what a second file needs: read's in-use pages times the
// page size, plus the engine's growth step. Over a 1 GiB mapping, bbolt
// v1.5.1 grows a file to the size a commit needs plus AllocSize (db.go grow
// and growSize).
func copyEstimate(src *bbolt.DB, read *bbolt.Tx) int64 {
	ps := int64(src.Info().PageSize)
	st := src.Stats()
	pages := read.Size()/ps - int64(st.FreePageN) - int64(st.PendingPageN)
	return max(pages, 0)*ps + int64(src.AllocSize)
}

// outOfSpace answers err as a *SpaceError when the disk or a quota is full,
// with the free space of dir read again, else as itself.
func outOfSpace(err error, what string, dir dirRoot, need int64) error {
	if _, ok := errors.AsType[*SpaceError](err); ok || !diskFull(err) {
		return err
	}
	se := &SpaceError{Err: err, Op: what, Dir: dir.path("."), Need: need}
	if free, ferr := freeSpace(dir.Name()); ferr == nil {
		se.Free = free
	}
	return se
}

func diskFull(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
}

// copyWriter writes a copy in transactions of at most copyCommitBytes.
// done is the copy's context's Done: it runs under guardRead, which
// would answer a panic of the caller's ctx.Err as ErrInvalidFile.
type copyWriter struct {
	done    <-chan struct{}
	dst     *bbolt.DB
	tx      *bbolt.Tx
	commits int
	pending int
}

// bucket creates the bucket name with src's sequence below path and
// copies src's keys into it.
func (w *copyWriter) bucket(path [][]byte, name []byte, src *bbolt.Bucket) error {
	if err := w.create(path, name, src.Sequence()); err != nil {
		return err
	}
	path = append(slices.Clip(path), name)
	c := src.Cursor()
	var prev []byte
	for k, v := c.First(); k != nil; k, v = c.Next() {
		err := keyAbove(prev, k)
		prev = k
		switch {
		case err != nil:
		case v == nil:
			err = w.bucket(path, k, src.Bucket(k))
		default:
			err = w.put(path, k, v)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// create creates the bucket name with sequence seq below path.
func (w *copyWriter) create(path [][]byte, name []byte, seq uint64) error {
	if err := w.room(len(name)); err != nil {
		return err
	}
	var b *bbolt.Bucket
	var err error
	if parent := w.at(path); parent == nil {
		b, err = w.tx.CreateBucket(name)
	} else {
		b, err = parent.CreateBucket(name)
	}
	if err != nil {
		return err
	}
	return b.SetSequence(seq)
}

func (w *copyWriter) put(path [][]byte, k, v []byte) error {
	if err := w.room(len(k) + len(v)); err != nil {
		return err
	}
	return w.at(path).Put(k, v)
}

// sequence sets the sequence of the bucket at path.
func (w *copyWriter) sequence(path [][]byte, seq uint64) error {
	if err := w.room(8); err != nil {
		return err
	}
	return w.at(path).SetSequence(seq)
}

// room commits the open transaction when n more bytes would take it past
// copyCommitBytes, and makes sure one is open.
func (w *copyWriter) room(n int) error {
	if w.tx != nil && w.pending > 0 && w.pending+n > copyCommitBytes {
		if err := w.commit(); err != nil {
			return err
		}
	}
	if w.tx == nil {
		select {
		case <-w.done:
			return errCopyEnded
		default:
		}
		tx, err := beginEngine(w.dst, true)
		if err != nil {
			return err
		}
		w.tx = tx
	}
	w.pending += n
	return nil
}

// at answers the bucket at path in the open transaction, filled whole
// since every key arrives in order; nil for the top level.
func (w *copyWriter) at(path [][]byte) *bbolt.Bucket {
	var b *bbolt.Bucket
	for i, name := range path {
		if i == 0 {
			b = w.tx.Bucket(name)
		} else {
			b = b.Bucket(name)
		}
		b.FillPercent = 1.0
	}
	return b
}

// commit commits the open transaction, if any; a failed commit leaves it
// for rollback.
func (w *copyWriter) commit() error {
	if w.tx == nil {
		return nil
	}
	w.commits++
	if _, err := guardCommit(func() error {
		if copyCommitHook != nil {
			if err := copyCommitHook(w.commits); err != nil {
				return err
			}
		}
		return w.tx.Commit()
	}); err != nil {
		return err
	}
	w.tx, w.pending = nil, 0
	return nil
}

// rollback rolls the open transaction back, if any, answering a panic in
// the engine's rollback.
func (w *copyWriter) rollback() *PanicError {
	tx := w.tx
	if tx == nil {
		return nil
	}
	w.tx = nil
	return rollbackEngine(tx)
}

// keyAbove refuses k when it is not above prev, so a damaged page never
// folds two stored keys into one Put.
func keyAbove(prev, k []byte) error {
	if prev != nil && bytes.Compare(k, prev) <= 0 {
		return invalidFile(faultKeyOrder, "two whole records")
	}
	return nil
}
