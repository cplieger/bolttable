package bolttable

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"syscall"

	"github.com/cplieger/go/filesafe"
	"go.etcd.io/bbolt"
	"golang.org/x/sys/unix"
)

// copyCommitBytes bounds the keys and values one commit of a copy writes;
// a larger value commits alone.
const copyCommitBytes = 16 << 20

// copyCommitHook, when set by a test, runs before the n-th commit of a
// copy's engine, from 1; an error it answers replaces the commit.
var copyCommitHook func(n int) error

// commitPendingFile commits a copy's pending file; a test replaces it.
var commitPendingFile = func(ctx context.Context, pf *filesafe.PendingFile) error {
	_, err := pf.Commit(ctx)
	return err
}

// errCopyEnded stops a copy's walk whose context is done.
var errCopyEnded = errors.New("bolttable: the copy's context ended")

// The library bucket's keys of an upgrade or a clear in progress, which
// no copy holds.
var leftOut = [][]byte{[]byte("staging"), []byte("retired"), []byte("attempt")}

// copyStore copies src through a read transaction into a fresh
// work/copy-<n>, which it answers, once work's free space is checked; op
// names the operation in a *SpaceError, and space is the free-space call
// it asks for work: before the copy, and again when creating, writing or
// committing the copy's file answers ENOSPC or EDQUOT. ended reports that
// ctx ended at one of the copy's checks, err then ctx's error.
func copyStore(ctx context.Context, src *bbolt.DB, work dirRoot, op string, space func(dir string) (int64, error), lg *slog.Logger) (name string, ended bool, err error) {
	read, err := beginEngine(src, false)
	if err != nil {
		return "", false, engineFault("begin the copy's read", err)
	}
	defer func() { _ = read.Rollback() }()
	need, err := guardRead(func() (int64, error) { return copyEstimate(src, read), nil })
	if err != nil {
		return "", false, err
	}
	avail, err := space(work.Name())
	if err != nil {
		return "", false, err
	}
	if avail < need {
		return "", false, &SpaceError{Op: op, Need: need, Free: avail}
	}
	name = freshWorkName("copy")
	// The pending file's create, the engine's writes and the commit's
	// syncs can each meet a full filesystem. err is projected already.
	failed := func(step string, err error) error {
		err = spaceError(err)
		se, ok := errors.AsType[*SpaceError](err)
		if !ok {
			return fmt.Errorf("bolttable: %s the copy: %w", step, err)
		}
		se.Op, se.Need = op, need
		var ferr error
		if se.Free, ferr = space(work.Name()); ferr != nil {
			se.Free = 0
		}
		return err
	}
	pf, err := filesafe.NewPendingFileInRoot(ctx, work.Root, name, filesafe.WithMode(0o600), filesafe.WithLogger(lg))
	if err != nil {
		if endedBy(ctx, err) {
			return "", true, ctx.Err()
		}
		return "", false, failed("create", free(err))
	}
	defer func() { _ = pf.Cleanup() }()
	ended, err = writeCopy(ctx, read, pf.File, lg)
	_ = read.Rollback()
	switch {
	case ended:
		return "", true, err
	case err != nil:
		return "", false, failed("write", err)
	}
	if cerr := commitPendingFile(ctx, pf); cerr != nil {
		if endedBy(ctx, cerr) {
			return "", true, ctx.Err()
		}
		return "", false, failed("commit", free(cerr))
	}
	return name, false, nil
}

// endedBy reports whether ctx has ended and err is its error alone, as it
// stands or wrapped: every branch of err's tree reaches ctx's error, so a
// join that holds any other failure is that failure.
func endedBy(ctx context.Context, err error) bool {
	end := ctx.Err()
	var only func(error) bool
	only = func(e error) bool {
		if e == end { //nolint:errorlint // a node of the tree, compared as errors.Is compares it
			return true
		}
		switch u := e.(type) { //nolint:errorlint // a walk of the tree itself
		case interface{ Unwrap() []error }:
			errs := u.Unwrap()
			return len(errs) > 0 && !slices.ContainsFunc(errs, func(e error) bool { return !only(e) })
		case interface{ Unwrap() error }:
			next := u.Unwrap()
			return next != nil && only(next)
		}
		return false
	}
	return end != nil && err != nil && only(err)
}

// copyEstimate is the copy's need: read's in-use pages, less those of
// the library bucket's left-out buckets, times the page size, plus the
// engine's growth step. Over a 1 GiB mapping, bbolt v1.5.1 grows a file
// to the size a commit needs plus AllocSize (db.go grow and growSize).
func copyEstimate(src *bbolt.DB, read *bbolt.Tx) int64 {
	ps := int64(src.Info().PageSize)
	st := src.Stats()
	pages := read.Size()/ps - int64(st.FreePageN) - int64(st.PendingPageN)
	if lib := read.Bucket(libraryBucket); lib != nil {
		for _, k := range leftOut {
			if b := lib.Bucket(k); b != nil {
				s := b.Stats()
				pages -= int64(s.BranchPageN + s.BranchOverflowN + s.LeafPageN + s.LeafOverflowN)
			}
		}
	}
	return max(pages, 0)*ps + int64(src.AllocSize)
}

// writeCopy writes what read reaches, in key order and without the
// left-out keys, into dst through an engine of its own on a close-on-exec
// duplicate of dst's descriptor, so dst stays open for its publication.
// Its errors are projected, an ENOSPC or EDQUOT a *SpaceError for the
// caller to complete, joined with the engine rollback's panic if any;
// ended reports that the walk's check found ctx ended.
func writeCopy(ctx context.Context, read *bbolt.Tx, dst *os.File, lg *slog.Logger) (ended bool, err error) {
	fd, err := unix.FcntlInt(dst.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return false, free(err)
	}
	f := os.NewFile(uintptr(fd), dst.Name())
	e, err := startEngine(f, false, lg)
	if err != nil {
		return false, spaceError(err)
	}
	w := &copyWriter{done: ctx.Done(), dst: e}
	abandoned := false
	defer func() {
		if abandoned {
			// The engine's close would wait forever on the writer lock the
			// rollback left held.
			releaseEngineFile(f)
			return
		}
		if cerr := engineCause(engineClose(e)); err == nil && cerr != nil {
			err = cerr
		}
	}()
	defer func() {
		if pe := w.rollback(func(*PanicError, bool) { abandoned = true }); pe != nil {
			err = errors.Join(err, pe)
		}
	}()
	_, err = guardRead(func() (struct{}, error) { return struct{}{}, w.walk(read) })
	if errors.Is(err, errCopyEnded) {
		return true, cmp.Or(ctx.Err(), err)
	}
	if err == nil {
		err = w.commit()
	}
	return false, spaceError(err)
}

// spaceError answers err, a projected error, as a *SpaceError when it
// matches ENOSPC or EDQUOT, else as itself; the caller fills in the rest
// of the *SpaceError. A *SpaceError is answered as it stands.
func spaceError(err error) error {
	if _, ok := errors.AsType[*SpaceError](err); ok {
		return err
	}
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		return &SpaceError{Err: err}
	}
	return err
}

// copyWriter writes a copy in transactions of at most copyCommitBytes.
// done is the copy's context's Done: the walk runs under guardRead, which
// would answer a panic of the caller's ctx.Err as ErrInvalidFile.
type copyWriter struct {
	done    <-chan struct{}
	dst     *bbolt.DB
	tx      *bbolt.Tx
	commits int
	pending int
}

// walk copies every top-level bucket of read.
func (w *copyWriter) walk(read *bbolt.Tx) error {
	c := read.Cursor()
	var prev []byte
	for k, _ := c.First(); k != nil; k, _ = c.Next() {
		if err := keyAbove(prev, k); err != nil {
			return err
		}
		prev = k
		b := read.Bucket(k)
		if b == nil {
			return fmt.Errorf("%w: a top-level key is no bucket", ErrInvalidFile)
		}
		if err := w.bucket(nil, k, b, bytes.Equal(k, libraryBucket)); err != nil {
			return err
		}
	}
	return nil
}

// bucket creates the bucket name with src's sequence below path and
// copies src's keys into it; library is set for the library bucket.
func (w *copyWriter) bucket(path [][]byte, name []byte, src *bbolt.Bucket, library bool) error {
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
		case library && isLeftOut(k):
		case v == nil:
			err = w.bucket(path, k, src.Bucket(k), false)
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
		return engineCause(err)
	}
	return engineCause(b.SetSequence(seq))
}

func (w *copyWriter) put(path [][]byte, k, v []byte) error {
	if err := w.room(len(k) + len(v)); err != nil {
		return err
	}
	return engineCause(w.at(path).Put(k, v))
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
		// The walk's one cancellation check: no engine transaction is open
		// here, so writeCopy can answer ctx's error alone.
		select {
		case <-w.done:
			return errCopyEnded
		default:
		}
		tx, err := beginEngine(w.dst, true)
		if err != nil {
			return engineCause(err)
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

// commit commits the open transaction, if any, with copyCommitHook as the
// commit's hook, which runs before the engine's Commit. A transaction the
// engine committed is no longer w's; a failed one stays for the copy's
// rollback.
func (w *copyWriter) commit() error {
	if w.tx == nil {
		return nil
	}
	w.commits++
	n := w.commits
	var st commitState
	ended := false
	_, err := commitEngine(w.tx, func(commit func() error) error {
		if copyCommitHook != nil {
			if err := copyCommitHook(n); err != nil {
				return err
			}
		}
		return commit()
	}, &st, &ended)
	if ended {
		w.tx, w.pending = nil, 0
	}
	return err
}

// rollback rolls the open transaction back, if any, answering a panic in
// the engine's rollback; abandon is rollbackEngine's.
func (w *copyWriter) rollback(abandon func(*PanicError, bool)) *PanicError {
	tx := w.tx
	if tx == nil {
		return nil
	}
	w.tx = nil
	return rollbackEngine(tx, abandon)
}

// keyAbove refuses k when it is not above prev, so a damaged page never
// folds two stored keys into one Put.
func keyAbove(prev, k []byte) error {
	if prev != nil && bytes.Compare(k, prev) <= 0 {
		return fmt.Errorf("%w: key order", ErrInvalidFile)
	}
	return nil
}

func isLeftOut(k []byte) bool {
	return slices.ContainsFunc(leftOut, func(l []byte) bool { return bytes.Equal(k, l) })
}
