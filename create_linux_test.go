package bolttable_test

import (
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
	bolterrors "go.etcd.io/bbolt/errors"
)

func init() {
	outageClassCases = append(outageClassCases,
		outageClassCase{"ErrInternal from a prevented engine error", func(t *testing.T) error {
			t.Cleanup(bolttable.SetBucketFault(bolterrors.ErrBucketExists))
			db, err := createStore(t.Context(), filepath.Join(t.TempDir(), "x.db"), storeSchema(t), storeOptions(), nil)
			closeIfOpen(t, db)
			if !errors.Is(err, bolttable.ErrInternal) || errors.Is(err, bolterrors.ErrBucketExists) {
				t.Errorf("Open = %v, want ErrInternal with no engine error in its chain", err)
			}
			if err != nil && !strings.Contains(err.Error(), bolterrors.ErrBucketExists.Error()) {
				t.Errorf("%q does not keep the engine's text", err)
			}
			return err
		}, unreadable},
	)
}

// sealRefusalOpen runs an Open over s, a schema that does not seal, and
// requires Seal's error and an empty directory.
func sealRefusalOpen(t *testing.T, s *bolttable.Schema) {
	t.Helper()
	dir := t.TempDir()
	db, err := createStore(t.Context(), filepath.Join(dir, "x.db"), s, storeOptions(), nil)
	closeIfOpen(t, db)
	if err != s.Seal() {
		t.Errorf("Open = %v, want Seal's error", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("an Open refused for its schema left %v", entries)
	}
}

// workEntries answers the names in the private directory's work/ beside
// path.
func workEntries(t *testing.T, path string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(filepath.Dir(path), ".x.db.bolttable", "work"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// wantNoDataFile fails when path exists.
func wantNoDataFile(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a data file stands at the path: %v", err)
	}
}

// wantBirthRecords opens path and requires the stored description of every
// table to be the schema's.
func wantBirthRecords(t *testing.T, path string) {
	t.Helper()
	s := storeSchema(t)
	db, err := bolttable.Open(t.Context(), path, s, storeOptions())
	if err != nil {
		t.Fatalf("Open of the created store: %v", err)
	}
	defer closeDB(t, db)
	view(t, db, func(r *bolttable.ReadTx) { wantForms(t, r, s) })
}

// wantForms requires the description of every table stored in r's file to
// be the one s declares.
func wantForms(t *testing.T, r *bolttable.ReadTx, s *bolttable.Schema) {
	t.Helper()
	if got, want := bolttable.StoredForms(r), bolttable.DeclaredForms(s); !maps.Equal(got, want) {
		t.Errorf("the stored tables are %v, want %v", got, want)
	}
}

func TestNewStoreBirth(t *testing.T) {
	t.Run("a fault after the birth commit", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		injected := errors.New("stopped before the link")
		restore := bolttable.SetOpenStepHook(func(step string) error {
			if step == "birth" {
				return injected
			}
			return nil
		})
		t.Cleanup(restore)
		db, err := createStore(t.Context(), path, storeSchema(t), storeOptions(), nil)
		restore()
		closeIfOpen(t, db)
		if !errors.Is(err, injected) {
			t.Fatalf("Open = %v, want the injected fault", err)
		}
		wantNoDataFile(t, path)
		db, err = createStore(t.Context(), path, storeSchema(t), storeOptions(), nil)
		if err != nil {
			t.Fatalf("the next Open: %v", err)
		}
		closeDB(t, db)
	})
	t.Run("a rollback that panics after a failed birth commit", func(t *testing.T) {
		var failed error = syscall.EIO
		for _, c := range []struct {
			name   string
			commit func(func() error) error
			is     []error
			panics []any
		}{
			{"an error", func(func() error) error { return failed }, []error{bolttable.ErrCommit, failed}, []any{"engine rollback"}},
			{"a panic", func(func() error) error { panic("engine commit") }, []error{bolttable.ErrCommit}, []any{"engine commit", "engine rollback"}},
		} {
			t.Run("a commit that answers "+c.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "x.db")
				s := storeSchema(t)
				var engineFile *os.File
				t.Cleanup(bolttable.SetDescriptorHook(func(event string, f *os.File) {
					if event == "handed" {
						engineFile = f
					}
				}))
				restoreCommit := bolttable.SetCommitHook(c.commit)
				restoreRollback := bolttable.SetRollbackPanicFirst()
				restore := sync.OnceFunc(func() { restoreRollback(); restoreCommit() })
				t.Cleanup(restore)
				type created struct {
					db  *bolttable.DB
					err error
				}
				done := make(chan created, 1)
				go func() {
					db, err := createStore(t.Context(), path, s, storeOptions(), nil)
					done <- created{db, err}
				}()
				got := await(t, done, "Open's answer after closing an engine whose rollback panicked")
				restore()
				closeIfOpen(t, got.db)
				wantPanicked(t, "Open", got.err, c.is, c.panics)
				if _, err := engineFile.Stat(); !errors.Is(err, os.ErrClosed) {
					t.Errorf("the engine's descriptor after the failed Open: Stat = %v, want it closed", err)
				}
				wantNoDataFile(t, path)
				db, err := createStore(t.Context(), path, s, storeOptions(), nil)
				if err != nil {
					t.Fatalf("the next Open, which needs the lease released: %v", err)
				}
				closeDB(t, db)
			})
		}
	})
}

// storeTables is storeSchema with its table app.users.
func storeTables(t testing.TB) (*bolttable.Schema, *bolttable.Table[uint64, row]) {
	t.Helper()
	s, users, err := newStoreTables()
	if err != nil {
		t.Fatal(err)
	}
	return s, users
}

func TestNewStoreAppearsWhole(t *testing.T) {
	steps := openSteps[1].steps
	linked := slices.Index(steps, "link")
	for i, step := range steps {
		t.Run("a fault after "+step, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "x.db")
			failAt(t, step, errors.New("injected"))
			db, err := createStore(t.Context(), path, storeSchema(t), storeOptions(), nil)
			closeIfOpen(t, db)
			if err == nil {
				t.Fatal("Open answered nil")
			}
			bolttable.SetOpenStepHook(nil)
			if i < linked {
				wantNoDataFile(t, path)
				return
			}
			wantBirthRecords(t, path)
			var st syscall.Stat_t
			if err := syscall.Stat(path, &st); err != nil {
				t.Fatal(err)
			}
			if st.Nlink != 1 {
				t.Errorf("the data file has %d links after the next open, want 1", st.Nlink)
			}
			if w := workEntries(t, path); len(w) != 0 {
				t.Errorf("work/ holds %v after the next open", w)
			}
		})
	}
}

func TestNewStoreNameIsDurable(t *testing.T) {
	t.Run("the parent is synced after the link", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "x.db")
		s := recordSyncs(t)
		linkedAt := -1
		t.Cleanup(bolttable.SetPublishHook(func(to string) {
			if to == "x.db" {
				linkedAt = len(s.synced())
			}
		}))
		db, err := createStore(t.Context(), path, storeSchema(t), storeOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		synced := s.synced()
		closeDB(t, db)
		if linkedAt < 0 || !slices.Contains(synced[linkedAt:], dir) {
			t.Errorf("syncs %v, link after %d: want the parent synced after the link", synced, linkedAt)
		}
	})
	t.Run("a failed parent sync", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "x.db")
		s := recordSyncs(t)
		var cause error = syscall.EIO
		restore := bolttable.SetPublishHook(func(to string) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.fail[dir] = cause
		})
		t.Cleanup(restore)
		db, err := createStore(t.Context(), path, storeSchema(t), storeOptions(), nil)
		restore()
		closeIfOpen(t, db)
		fileErr(t, err, bolttable.FileSync, "")
		if !errors.Is(err, cause) {
			t.Errorf("err = %v, want the sync's cause", err)
		}
		s.mu.Lock()
		delete(s.fail, dir)
		before := len(s.dirs)
		s.mu.Unlock()
		wantBirthRecords(t, path)
		if !slices.Contains(s.synced()[before:], dir) {
			t.Error("the next Open did not sync the parent")
		}
	})
	t.Run("Open syncs the parent", func(t *testing.T) {
		path := newStore(t)
		s := recordSyncs(t)
		openStore(t, path)
		if !slices.Contains(s.synced(), filepath.Dir(path)) {
			t.Errorf("syncs %v, want the parent", s.synced())
		}
	})
}

// wantPanicked requires err to match every error in is and to hold the
// *bolttable.PanicError values panics, in tree order.
func wantPanicked(t *testing.T, call string, err error, is []error, panics []any) {
	t.Helper()
	var got []any
	eachInTree(err, func(e error) {
		if pe, ok := e.(*bolttable.PanicError); ok {
			got = append(got, pe.Value)
		}
	})
	if !slices.Equal(got, panics) {
		t.Errorf("%s = %v with panics %v, want %v", call, err, got, panics)
	}
	for _, want := range is {
		if !errors.Is(err, want) {
			t.Errorf("%s = %v, want it to match %v", call, err, want)
		}
	}
}
