package bolttable_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
	bolterrors "go.etcd.io/bbolt/errors"
)

func init() {
	outageClassCases = append(outageClassCases,
		outageClassCase{"ErrInternal from a prevented engine error", func(t *testing.T) error {
			t.Cleanup(bolttable.SetBucketFault(bolterrors.ErrBucketExists))
			db, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), storeSchema(t), storeOptions(), nil)
			closeIfOpen(t, db)
			if !errors.Is(err, bolttable.ErrInternal) || errors.Is(err, bolterrors.ErrBucketExists) {
				t.Errorf("Create = %v, want ErrInternal with no engine error in its chain", err)
			}
			if err != nil && !strings.Contains(err.Error(), bolterrors.ErrBucketExists.Error()) {
				t.Errorf("%q does not keep the engine's text", err)
			}
			return err
		}, unreadable},
	)
	sealRefusalOpen = func(t *testing.T, s *bolttable.Schema) {
		dir := t.TempDir()
		db, err := bolttable.Create(t.Context(), filepath.Join(dir, "x.db"), s, storeOptions(), nil)
		closeIfOpen(t, db)
		if err != s.Seal() {
			t.Errorf("Create = %v, want Seal's error", err)
		}
		if entries, _ := os.ReadDir(dir); len(entries) != 0 {
			t.Errorf("a Create refused for its schema left %v", entries)
		}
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

// wantBirthRecords opens path and requires the schema's declarations.
func wantBirthRecords(t *testing.T, path string) {
	t.Helper()
	s := storeSchema(t)
	want, err := s.Declarations()
	if err != nil {
		t.Fatal(err)
	}
	db, err := returns2(t, "Open", func() (*bolttable.DB, error) { return bolttable.Open(t.Context(), path, s, storeOptions()) })
	if err != nil {
		t.Fatalf("Open of the created store: %v", err)
	}
	defer closeDB(t, db)
	err = returns(t, "the View", func() error {
		return db.View(t.Context(), func(r *bolttable.ReadTx) error {
			got, err := r.Declarations()
			if err == nil && !slices.Equal(got, want) {
				t.Errorf("Declarations = %v, want %v", got, want)
			}
			return err
		})
	})
	if err != nil {
		t.Error(err)
	}
}

func TestCreateInit(t *testing.T) {
	t.Run("an init error", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		appErr := errors.New("app")
		db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
			return bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), func(*bolttable.Tx) error { return appErr })
		})
		closeIfOpen(t, db)
		if err != appErr {
			t.Errorf("Create = %v, want init's error as is", err)
		}
		wantNoDataFile(t, path)
		if w := workEntries(t, path); len(w) != 0 {
			t.Errorf("work/ holds %v", w)
		}
	})
	t.Run("an init panic", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
			return bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), func(*bolttable.Tx) error { panic("boom") })
		})
		closeIfOpen(t, db)
		ce, ok := errors.AsType[*bolttable.CallbackError](err)
		if !ok || ce.Kind != bolttable.CallbackCreate {
			t.Fatalf("Create = %v, want a *CallbackError of kind create", err)
		}
		pe, ok := errors.AsType[*bolttable.PanicError](err)
		if !ok || pe.Value != "boom" || pe.Trace == "" {
			t.Fatalf("Create = %v, want a *PanicError holding the value and a trace", err)
		}
		if first, _, _ := strings.Cut(pe.Trace, "\n"); !strings.Contains(first, "TestCreateInit") || strings.HasPrefix(first, "runtime.") {
			t.Errorf("Trace's first frame is %q, want the init function", first)
		}
		wantNoDataFile(t, path)
		if w := workEntries(t, path); len(w) != 0 {
			t.Errorf("work/ holds %v", w)
		}
	})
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
		db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
			return bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		})
		restore()
		closeIfOpen(t, db)
		if !errors.Is(err, injected) {
			t.Fatalf("Create = %v, want the injected fault", err)
		}
		wantNoDataFile(t, path)
		db, err = returns2(t, "Create", func() (*bolttable.DB, error) {
			return bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		})
		if err != nil {
			t.Fatalf("the next Create: %v", err)
		}
		closeDB(t, db)
	})
	t.Run("a commit hook that answers nil without the engine's commit", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		restore := sync.OnceFunc(bolttable.SetCommitHook(func(func() error) error { return nil }))
		t.Cleanup(restore)
		db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
			return bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		})
		restore()
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrCommitUnknown) {
			t.Errorf("Create = %v, want ErrCommit: the engine never committed the birth", err)
		}
		wantNoDataFile(t, path)
		db, err = returns2(t, "Create", func() (*bolttable.DB, error) {
			return bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		})
		if err != nil {
			t.Fatalf("the next Create: %v", err)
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
				db, err := returns2(t, "Create's answer after closing an engine whose rollback panicked", func() (*bolttable.DB, error) {
					return bolttable.Create(t.Context(), path, s, storeOptions(), nil)
				})
				restore()
				closeIfOpen(t, db)
				wantPanicked(t, "Create", err, c.is, c.panics)
				if _, err := engineFile.Stat(); !errors.Is(err, os.ErrClosed) {
					t.Errorf("the engine's descriptor after the failed Create: Stat = %v, want it closed", err)
				}
				wantNoDataFile(t, path)
				db, err = returns2(t, "Create", func() (*bolttable.DB, error) { return bolttable.Create(t.Context(), path, s, storeOptions(), nil) })
				if err != nil {
					t.Fatalf("the next Create, which needs the lease released: %v", err)
				}
				closeDB(t, db)
			})
		}
	})
	t.Run("a rollback that ends the goroutine after a failed birth commit", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		s := storeSchema(t)
		var engineFile *os.File
		t.Cleanup(bolttable.SetDescriptorHook(func(event string, f *os.File) {
			if event == "handed" {
				engineFile = f
			}
		}))
		restoreCommit := bolttable.SetCommitHook(func(func() error) error { return syscall.EIO })
		restoreRollback := bolttable.SetRollbackGoexitFirst()
		restore := sync.OnceFunc(func() { restoreRollback(); restoreCommit() })
		t.Cleanup(restore)
		exitsUnanswered(t, "Create", func() { _, _ = bolttable.Create(t.Context(), path, s, storeOptions(), nil) })
		restore()
		if _, err := engineFile.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Errorf("the engine's descriptor after the ended Create: Stat = %v, want it closed", err)
		}
		wantNoDataFile(t, path)
		db, err := returns2(t, "Create", func() (*bolttable.DB, error) { return bolttable.Create(t.Context(), path, s, storeOptions(), nil) })
		if err != nil {
			t.Fatalf("the next Create, which needs the lease released: %v", err)
		}
		closeDB(t, db)
	})
	t.Run("init reads the birth records", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		s := storeSchema(t)
		db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
			return bolttable.Create(t.Context(), path, s, storeOptions(), func(tx *bolttable.Tx) error {
				got, err := tx.Read().Declarations()
				want, _ := s.Declarations()
				if err == nil && !slices.Equal(got, want) {
					t.Errorf("init's Declarations = %v, want %v", got, want)
				}
				return err
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
		wantBirthRecords(t, path)
	})
	t.Run("a row init wrote reads after a later Open", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		s, users := storeTables(t)
		db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
			return bolttable.Create(t.Context(), path, s, storeOptions(), writeInitRow(users))
		})
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
		wantInitRow(t, path)
	})
	t.Run("the birth commit runs BeforeCommit and delivers nothing", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		s, users := storeTables(t)
		var before, delivered atomic.Int64
		o := storeOptions()
		o.BeforeCommit = func(_ *bolttable.Tx, p *bolttable.Pending) ([]bolttable.Subject, error) {
			before.Add(1)
			return p.Touched, nil
		}
		o.OnCommit = func(context.Context, bolttable.Change) { delivered.Add(1) }
		db, err := returns2(t, "Create", func() (*bolttable.DB, error) { return bolttable.Create(t.Context(), path, s, o, writeInitRow(users)) })
		if err != nil {
			t.Fatal(err)
		}
		view(t, db, func(r *bolttable.ReadTx) {
			if head, _, revs, err := bolttable.LogRevisions(r); err != nil || head != 1 || !slices.Equal(revs, []uint64{1}) {
				t.Errorf("head %d, log %v (%v), want the birth's row logged at revision 1", head, revs, err)
			}
		})
		closeDB(t, db)
		if before.Load() != 1 || delivered.Load() != 0 {
			t.Errorf("BeforeCommit ran %d times and OnCommit %d, want once and never", before.Load(), delivered.Load())
		}
		wantInitRow(t, path)
	})
	t.Run("an AfterCommit in init", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		var ran atomic.Bool
		var answered error
		db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
			return bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), func(tx *bolttable.Tx) error {
				answered = tx.AfterCommit(func(context.Context) { ran.Store(true) })
				return answered
			})
		})
		closeIfOpen(t, db)
		if !errors.Is(answered, bolttable.ErrMisuse) || err != answered {
			t.Errorf("AfterCommit in init = %v and Create = %v, want ErrMisuse answered by Create", answered, err)
		}
		wantNoDataFile(t, path)
		if ran.Load() {
			t.Error("init's AfterCommit function ran")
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

// writeInitRow is a Create init that writes users' row 1.
func writeInitRow(users *bolttable.Table[uint64, row]) func(*bolttable.Tx) error {
	return func(tx *bolttable.Tx) error { return users.Put(tx, 1, &row{N: 41}) }
}

// wantInitRow opens path and requires the row writeInitRow wrote.
func wantInitRow(t *testing.T, path string) {
	t.Helper()
	s, users := storeTables(t)
	db, err := returns2(t, "Open", func() (*bolttable.DB, error) { return bolttable.Open(t.Context(), path, s, storeOptions()) })
	if err != nil {
		t.Fatalf("Open of the created store: %v", err)
	}
	defer closeDB(t, db)
	var got row
	var found bool
	err = returns(t, "the View", func() error {
		return db.View(t.Context(), func(r *bolttable.ReadTx) (err error) {
			got, found, err = users.Get(r, 1)
			return err
		})
	})
	if err != nil || !found || got.N != 41 {
		t.Errorf("Get of init's row = %+v, %v, %v, want {N:41}", got, found, err)
	}
}

func TestNewStoreAppearsWhole(t *testing.T) {
	steps := openSteps[1].steps
	linked := slices.Index(steps, "link")
	for i, step := range steps {
		t.Run("a fault after "+step, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "x.db")
			failAt(t, step, errors.New("injected"))
			s, users := storeTables(t)
			db, err := bolttable.Create(t.Context(), path, s, storeOptions(), writeInitRow(users))
			closeIfOpen(t, db)
			if err == nil {
				t.Fatal("Create answered nil")
			}
			bolttable.SetOpenStepHook(nil)
			if i < linked {
				wantNoDataFile(t, path)
				return
			}
			wantBirthRecords(t, path)
			wantInitRow(t, path)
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
	t.Run("a zero-length file at the path", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrInvalidFile) {
			t.Errorf("Open = %v, want ErrInvalidFile", err)
		}
		db, err = bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		closeIfOpen(t, db)
		fileErr(t, err, bolttable.FileData, "")
		if !errors.Is(err, fs.ErrExist) {
			t.Errorf("Create = %v, want fs.ErrExist", err)
		}
		if fi, err := os.Stat(path); err != nil || fi.Size() != 0 {
			t.Errorf("the zero-length file is now %v (%v)", fi, err)
		}
	})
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
		db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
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
		db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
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
