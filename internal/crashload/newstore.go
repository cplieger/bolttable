package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/filesafe"
)

// The new store's phases, its creation: the first writable
// open, which creates the private directory; Create, which builds the
// store in work/ and links it whole; and the first reopen of the linked
// name.
func init() {
	register("directory-create", runDirectoryCreate, checkFunc(checkPrivateDirCreated))
	register("new-store", runCreate, checkFunc(checkStoreWhole))
	register("publish", runReopen, checkFunc(checkStorePublished))
}

// checkFunc is an oracle built from a function.
type checkFunc func(img image) error

func (f checkFunc) check(img image) error { return f(img) }

// The marks of the new store's publications.
const (
	markMkdirOK  = "file mkdir ok"
	markCreateOK = "file create ok"
)

// runDirectoryCreate is an app's first start: its Open of the absent
// store creates the private directory and answers fs.ErrNotExist for the
// missing data file, the answer the mark follows.
func runDirectoryCreate(w *workload) error {
	s, err := workloadSchema(w.scratchRev())
	if err != nil {
		return err
	}
	err = w.mark("file mkdir start")
	if err != nil {
		return err
	}
	db, err := bolttable.Open(context.Background(), storePath(w.dir), s, w.options())
	if !errors.Is(err, fs.ErrNotExist) {
		if db != nil {
			_ = closeStore(db)
		}
		return fmt.Errorf("the first open of an absent store answered %v, want fs.ErrNotExist", err)
	}
	return w.mark(markMkdirOK)
}

// runCreate creates the store.
func runCreate(w *workload) error {
	s, err := workloadSchema(w.scratchRev())
	if err != nil {
		return err
	}
	err = w.mark("file create start")
	if err != nil {
		return err
	}
	db, err := bolttable.Create(context.Background(), storePath(w.dir), s, w.options(), nil)
	if err != nil {
		return err
	}
	if err := w.markOpen(); err != nil {
		_ = closeStore(db)
		return err
	}
	if err := closeStore(db); err != nil {
		return err
	}
	return w.mark(markCreateOK)
}

// runReopen opens the linked name for writing and closes it.
func runReopen(w *workload) error {
	s, err := workloadSchema(w.scratchRev())
	if err != nil {
		return err
	}
	db, err := bolttable.Open(context.Background(), storePath(w.dir), s, w.options())
	if err != nil {
		return err
	}
	if err := w.markOpen(); err != nil {
		_ = closeStore(db)
		return err
	}
	return closeStore(db)
}

func privateDirOf(dir string) string { return filepath.Join(dir, "."+storeName+".bolttable") }

// checkPrivateDirCreated: from its mark on, the private directory and its
// work/ and copies/ are directories.
func checkPrivateDirCreated(img image) error {
	if !slices.Contains(img.marks, markMkdirOK) {
		return nil
	}
	p := privateDirOf(img.dir)
	for _, d := range []string{p, filepath.Join(p, "work"), filepath.Join(p, "copies")} {
		if fi, err := os.Lstat(d); err != nil || !fi.IsDir() {
			return fmt.Errorf("after %q, %s is no directory (%v)", markMkdirOK, d, err)
		}
	}
	return nil
}

// checkStoreWhole: a data file at the store's name is never a
// half-initialised one, so it opens read-only with the workload's
// declarations.
func checkStoreWhole(img image) error {
	path := storePath(img.dir)
	if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return opensWhole(path)
}

// opensWhole opens the store file at path read-only and requires the
// workload's declarations, with scratch at the revision the file stores.
func opensWhole(path string) error {
	rev, err := storedScratchRev(path)
	if err != nil {
		return err
	}
	s, err := workloadSchema(rev)
	if err != nil {
		return err
	}
	want, err := s.Declarations()
	if err != nil {
		return err
	}
	db, err := bolttable.OpenReadOnly(context.Background(), path, s, bolttable.ReadOptions{})
	if err != nil {
		return fmt.Errorf("the store does not open read-only: %w", err)
	}
	err = db.View(context.Background(), func(r *bolttable.ReadTx) error {
		got, rerr := r.Declarations()
		if rerr == nil && !slices.Equal(got, want) {
			rerr = fmt.Errorf("the store holds declarations %v, want %v", got, want)
		}
		return rerr
	})
	if cerr := closeReadDB(db); err == nil {
		err = cerr
	}
	return err
}

// privateDirTop are the names a private directory's top may hold besides
// filesafe temporaries.
var privateDirTop = []string{"work", "copies", "install.mark"}

// checkStorePublished: from its creation's mark on, the data name stands,
// and the private directory's top holds only work/, copies/, an install's
// install.mark and filesafe temporaries.
func checkStorePublished(img image) error {
	if slices.Contains(img.marks, markCreateOK) {
		if _, err := os.Lstat(storePath(img.dir)); err != nil {
			return fmt.Errorf("after %q the data name is gone: %w", markCreateOK, err)
		}
	}
	entries, err := os.ReadDir(privateDirOf(img.dir))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if n := e.Name(); !slices.Contains(privateDirTop, n) && !filesafe.IsPackageTemp(n) {
			return fmt.Errorf("the private directory holds %q", n)
		}
	}
	return nil
}
