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

var commitPendingFile = func(ctx context.Context, pf *filesafe.PendingFile) error {
	_, err := pf.Commit(ctx)
	return err
}

var errCopyEnded = errors.New("bolttable: the copy's context ended")

// Omit the library's staging, retired, and attempt entries so copies
// carry no staged upgrade state or retired bucket contents. Preserve the
// fingerprint-key record so the same row keeps its fingerprint in a copy.
var leftOut = [][]byte{stagingBucket, retiredBucket, attemptKeyName}

// ended reports cancellation observed by the copy, for the upgrade outcome.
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
	// Project foreign errors before calling failed because it preserves
	// the supplied cause.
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

// Require every branch to reach the exact ctx.Err() value so cancellation
// cannot mask a separate error in a join.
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

// Budget AllocSize because bbolt v1.5.1 adds it when growing a file
// whose mapping exceeds AllocSize (DB.grow and DB.growSize).
// https://github.com/etcd-io/bbolt/blob/v1.5.1/db.go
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

// Use a close-on-exec duplicate so closing the copy engine leaves dst
// open for publication.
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
	// Capture ctx.Done before guardRead so the walk checks cancellation
	// without calling application context methods inside the guard.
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

func spaceError(err error) error {
	if _, ok := errors.AsType[*SpaceError](err); ok {
		return err
	}
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		return &SpaceError{Err: err}
	}
	return err
}

type copyWriter struct {
	done    <-chan struct{}
	dst     *bbolt.DB
	tx      *bbolt.Tx
	commits int
	pending int
}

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

func (w *copyWriter) room(n int) error {
	if w.tx != nil && w.pending > 0 && w.pending+n > copyCommitBytes {
		if err := w.commit(); err != nil {
			return err
		}
	}
	if w.tx == nil {
		// Check cancellation between destination transactions so no rollback
		// is needed on this path.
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

// Fill buckets densely because the copy writes keys in sorted order.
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

// Clear w.tx after a successful Commit. On failure, keep it for deferred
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
