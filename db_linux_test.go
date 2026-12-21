package bolttable_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"runtime/pprof"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/nosync"
	gofilesafe "github.com/cplieger/go/filesafe"
	"go.etcd.io/bbolt"
)

func init() {
	childActions["flock"] = func(path string) error {
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			return err
		}
		holdUntilStdinCloses()
		return nil
	}
	noEngineErrorCases = append(noEngineErrorCases,
		noEngineErrorCase{"closed DB", func(t *testing.T) error {
			db := openStore(t, newStore(t))
			closeDB(t, db)
			return db.View(t.Context(), func(*bolttable.ReadTx) error { return nil })
		}},
		noEngineErrorCase{"ended transaction", func(t *testing.T) error {
			db := openStore(t, newStore(t))
			var kept *bolttable.ReadTx
			if err := db.View(t.Context(), func(r *bolttable.ReadTx) error { kept = r; return nil }); err != nil {
				t.Fatal(err)
			}
			_, err := kept.Declarations()
			if !errors.Is(err, bolttable.ErrTxDone) {
				t.Errorf("a ReadTx after its View: %v, want ErrTxDone", err)
			}
			return err
		}},
		noEngineErrorCase{"invalid file", func(t *testing.T) error {
			path := filepath.Join(t.TempDir(), "x.db")
			b := validPages().bytes()
			b[16+56]++
			b[craftPageSize+16+56]++
			if err := os.WriteFile(path, b, 0o600); err != nil {
				t.Fatal(err)
			}
			db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
			closeIfOpen(t, db)
			if !errors.Is(err, bolttable.ErrInvalidFile) {
				t.Errorf("Open of an invalid file: %v, want ErrInvalidFile", err)
			}
			return err
		}},
	)
	outageClassCases = append(outageClassCases,
		outageClassCase{"ErrInternal from a second OpenFile call", func(t *testing.T) error {
			setDefaultLogger(t, slog.New(slog.DiscardHandler))
			opts := recordEngineOptions(t)
			path := newStore(t)
			db := openStore(t, path)
			defer closeDB(t, db)
			_, err := (*opts)[len(*opts)-1].OpenFile(path, os.O_RDWR, 0o600)
			if !errors.Is(err, bolttable.ErrInternal) {
				t.Errorf("a second OpenFile call: %v, want ErrInternal", err)
			}
			return err
		}, unreadable},
	)
}

// newStore creates a store under storeSchema in a fresh directory and
// answers its path, closed.
func newStore(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return path
}

// openStore opens path under storeSchema and closes it when the test ends.
func openStore(t *testing.T, path string) *bolttable.DB {
	t.Helper()
	db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	return db
}

func closeDB(t *testing.T, db *bolttable.DB) {
	t.Helper()
	if err := closeJoined(t, db); err != nil {
		t.Fatal(err)
	}
}

// recordEngineOptions records the options of every engine open until the
// test ends.
func recordEngineOptions(t *testing.T) *[]bbolt.Options {
	t.Helper()
	var got []bbolt.Options
	t.Cleanup(bolttable.SetEngineOptionsRecorder(func(o bbolt.Options) { got = append(got, o) }))
	return &got
}

// failAt makes the open step named step answer err until the test ends.
func failAt(t *testing.T, step string, err error) {
	t.Helper()
	t.Cleanup(bolttable.SetOpenStepHook(func(s string) error {
		if s == step {
			return err
		}
		return nil
	}))
}

// descriptorsOn counts this process's descriptors open on the file at
// path, under whichever name it was opened.
func descriptorsOn(t *testing.T, path string) int {
	t.Helper()
	want, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0
		}
		t.Fatal(err)
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range entries {
		if fi, err := os.Stat(filepath.Join("/proc/self/fd", e.Name())); err == nil && os.SameFile(fi, want) {
			n++
		}
	}
	return n
}

// descriptorsUnder counts this process's descriptors open on a name under
// dir, deleted names included.
func descriptorsUnder(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range entries {
		if target, err := os.Readlink(filepath.Join("/proc/self/fd", e.Name())); err == nil && strings.HasPrefix(target, dir+"/") {
			n++
		}
	}
	return n
}

// engineGoroutines answers the stacks of every goroutine running engine
// or library code outside a test function.
func engineGoroutines(t *testing.T) []string {
	t.Helper()
	var b bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&b, 2); err != nil {
		t.Fatal(err)
	}
	var found []string
	for g := range strings.SplitSeq(b.String(), "\n\n") {
		if strings.Contains(g, "go.etcd.io/bbolt") || strings.Contains(g, "bolttable/v2.(") {
			found = append(found, g)
		}
	}
	return found
}

func TestOpenNeverCreates(t *testing.T) {
	t.Run("a missing data file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, db)
		fileErr(t, err, bolttable.FileData, "")
		if !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("err = %v, want fs.ErrNotExist", err)
		}
		if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Open made a data file: %v", err)
		}
	})
	t.Run("a zero-length data file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrInvalidFile) {
			t.Errorf("err = %v, want ErrInvalidFile", err)
		}
		if c, ok := bolttable.OutageClass(err); !ok || c != damaged {
			t.Errorf("OutageClass = %q, %v, want damaged", c, ok)
		}
		if fi, err := os.Stat(path); err != nil || fi.Size() != 0 {
			t.Errorf("the zero-length file is now %v (%v)", fi, err)
		}
	})
	t.Run("Create makes the store and Open opens it", func(t *testing.T) {
		openStore(t, newStore(t))
	})
	t.Run("Create over an existing data file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		if err := os.WriteFile(path, []byte("rows"), 0o600); err != nil {
			t.Fatal(err)
		}
		db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		closeIfOpen(t, db)
		fileErr(t, err, bolttable.FileData, "")
		if !errors.Is(err, fs.ErrExist) {
			t.Errorf("err = %v, want fs.ErrExist", err)
		}
		if b, err := os.ReadFile(path); err != nil || string(b) != "rows" {
			t.Errorf("the data file holds %q (%v)", b, err)
		}
	})
}

func TestOptionsRefusedBeforeAnythingIsTouched(t *testing.T) {
	for _, c := range []struct {
		name  string
		edit  func(*bolttable.Options)
		field string
	}{
		{"empty Name", func(o *bolttable.Options) { o.Name = "" }, "Name"},
		{"Name of 65 bytes", func(o *bolttable.Options) { o.Name = "a" + strings.Repeat("b", 64) }, "Name"},
		{"Name with an upper-case letter", func(o *bolttable.Options) { o.Name = "aPp" }, "Name"},
		{"Name with a leading digit", func(o *bolttable.Options) { o.Name = "1app" }, "Name"},
		{"Name with a leading dot", func(o *bolttable.Options) { o.Name = ".app" }, "Name"},
		{"Name holding a colon", func(o *bolttable.Options) { o.Name = "app:1" }, "Name"},
		{"Name holding a non-ASCII letter", func(o *bolttable.Options) { o.Name = "caf\u00e9" }, "Name"},
		{"negative LockWait", func(o *bolttable.Options) { o.LockWait = -time.Second }, "LockWait"},
		{"negative Retention", func(o *bolttable.Options) { o.Retention = -1 }, "Retention"},
	} {
		for _, call := range []struct {
			name string
			open func(t *testing.T, path string, s *bolttable.Schema, o bolttable.Options) error
		}{
			{"Open", func(t *testing.T, path string, s *bolttable.Schema, o bolttable.Options) error {
				db, err := bolttable.Open(t.Context(), path, s, o)
				closeIfOpen(t, db)
				return err
			}},
			{"Create", func(t *testing.T, path string, s *bolttable.Schema, o bolttable.Options) error {
				db, err := bolttable.Create(t.Context(), path, s, o, nil)
				closeIfOpen(t, db)
				return err
			}},
			{"NewLive", func(t *testing.T, path string, s *bolttable.Schema, o bolttable.Options) error {
				l, err := bolttable.NewLive(t.Context(), path, s, o)
				if l != nil {
					t.Error("NewLive answered a Live")
					closeChecked(t, l)
				}
				return err
			}},
		} {
			t.Run(c.name+" "+call.name, func(t *testing.T) {
				dir := t.TempDir()
				o := storeOptions()
				c.edit(&o)
				s := storeSchema(t)
				err := call.open(t, filepath.Join(dir, "x.db"), s, o)
				wantMisuse(t, call.name, err, "Options."+c.field)
				if errors.Is(err, bolttable.ErrFileRefused) {
					t.Errorf("%v also matches ErrFileRefused", err)
				}
				if c.field == "Name" && o.Name != "" && err != nil && strings.Contains(err.Error(), o.Name) {
					t.Errorf("%v repeats the refused Name", err)
				}
				if _, err := s.Namespace("later", bolttable.NamespaceOptions{ID: "later"}); err != nil {
					t.Errorf("a declaration after the refused open: %v, want the schema left unsealed", err)
				}
				entries, err := os.ReadDir(dir)
				if err != nil || len(entries) != 0 {
					t.Errorf("the refused open left %v (%v)", entries, err)
				}
			})
		}
	}
	for _, name := range []string{"product", "accounts", "settings", "a", "z9.._-", "a0._-" + strings.Repeat("z", 59)} {
		t.Run("accepts "+name, func(t *testing.T) {
			o := storeOptions()
			o.Name = name
			db, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), storeSchema(t), o, nil)
			if err != nil {
				t.Fatalf("Create with Name %q: %v", name, err)
			}
			closeDB(t, db)
		})
	}
}

func TestOptionsAreCopiedOnAccept(t *testing.T) {
	exempt := []string{"Logger", "Lock"}
	ot := reflect.TypeFor[bolttable.Options]()
	for f := range ot.Fields() {
		k := f.Type.Kind()
		shared := k == reflect.Slice || k == reflect.Map || (k == reflect.Pointer && f.Type.Elem().Kind() == reflect.Struct)
		if shared && !slices.Contains(exempt, f.Name) && !slices.Contains(bolttable.CopiedOptionFields, f.Name) {
			t.Errorf("Options.%s shares its value with the caller and the copier does not cover it", f.Name)
		}
	}
	for _, name := range bolttable.CopiedOptionFields {
		if _, ok := ot.FieldByName(name); !ok {
			t.Errorf("the copier covers Options.%s, which does not exist", name)
		}
	}

	path := filepath.Join(t.TempDir(), "x.db")
	o := storeOptions()
	db, err := bolttable.Create(t.Context(), path, storeSchema(t), o, nil)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	o.Name = "changed"
	closeDB(t, db)
	err = db.View(t.Context(), func(*bolttable.ReadTx) error { return nil })
	if ce, ok := errors.AsType[*bolttable.ClosedError](err); !ok || ce.Store != "app" {
		t.Errorf("View after Close: %v, want a *ClosedError naming the store as opened", err)
	}
}

// readEngine reads the closed store at path through the engine directly.
func readEngine(t *testing.T, path string, fn func(tx *bbolt.Tx) error) {
	t.Helper()
	e, err := bbolt.Open(path, 0o600, &bbolt.Options{ReadOnly: true, Timeout: watchdog})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	if err := e.View(fn); err != nil {
		t.Fatal(err)
	}
}

// writeEngine changes the closed store at path through the engine directly.
func writeEngine(t *testing.T, path string, fn func(tx *bbolt.Tx) error) {
	t.Helper()
	e, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: watchdog})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	if err := e.Update(fn); err != nil {
		t.Fatal(err)
	}
}

// openSteps are the steps of each entry point, in order, by the names the
// open-step hook sees.
var openSteps = []struct {
	name   string
	steps  []string
	open   func(t *testing.T, path string) error
	exists bool
}{
	{
		"Open",
		[]string{"lease", "private-dir", "data-file", "pages", "clean-up", "parent-sync", "durable-meta", "engine", "library"},
		func(t *testing.T, path string) error {
			db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
			closeIfOpen(t, db)
			return err
		}, true,
	},
	{
		"Create",
		[]string{"lease", "private-dir", "data-file", "clean-up", "work-file", "engine", "birth", "link", "unlink", "library"},
		func(t *testing.T, path string) error {
			db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
			closeIfOpen(t, db)
			return err
		}, false,
	},
	{
		"OpenReadOnly",
		[]string{"data-file", "pages", "engine", "library"},
		func(t *testing.T, path string) error {
			db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
			if db != nil {
				t.Error("the call answered a ReadDB")
				_ = db.Close(closeContext(t))
			}
			return err
		}, true,
	},
}

func TestFailedOpenClosesEverything(t *testing.T) {
	for _, e := range openSteps {
		for _, step := range e.steps {
			t.Run(e.name+" after "+step, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "x.db")
				if e.exists {
					path = newStore(t)
				}
				injected := errors.New("injected at " + step)
				failAt(t, step, injected)
				if err := e.open(t, path); !errors.Is(err, injected) {
					t.Fatalf("err = %v, want the injected error", err)
				}
				if n := descriptorsUnder(t, filepath.Dir(path)); n != 0 {
					t.Errorf("%d descriptors stay open in the store's directory", n)
				}
				if g := engineGoroutines(t); len(g) != 0 {
					t.Errorf("library goroutines still run:\n%s", strings.Join(g, "\n\n"))
				}
				l, err := bolttable.TryLockPath(path, nil)
				if err != nil {
					t.Fatalf("the lease is still held: %v", err)
				}
				if err := l.Release(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// wantFixedOptions fails unless o is the fixed engine options.
func wantFixedOptions(t *testing.T, what string, o bbolt.Options, readOnly bool) {
	t.Helper()
	if o.NoSync || o.NoGrowSync || o.NoFreelistSync || !o.PreLoadFreelist || o.FreelistType != bbolt.FreelistMapType ||
		o.InitialMmapSize != 1<<30 || o.Timeout != time.Nanosecond || o.OpenFile == nil || o.MaxSize != 0 || o.Mlock ||
		o.PageSize != os.Getpagesize() || o.ReadOnly != readOnly || o.Logger != nil || o.MmapFlags != 0 || o.NoStatistics {
		t.Errorf("%s: engine options %s, want the fixed options with ReadOnly %v", what, o.String(), readOnly)
	}
}

func TestEngineOptionsAreDurable(t *testing.T) {
	for _, c := range []struct {
		name     string
		readOnly bool
		// open answers the writable DB, nil for a read-only open.
		open func(t *testing.T, path string) (db *bolttable.DB, closeIt func())
	}{
		{"Create", false, func(t *testing.T, path string) (*bolttable.DB, func()) {
			db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
			if err != nil {
				t.Fatal(err)
			}
			closeAtEnd(t, db)
			return db, func() { closeDB(t, db) }
		}},
		{"Open", false, func(t *testing.T, path string) (*bolttable.DB, func()) {
			db := openStore(t, path)
			return db, func() { closeDB(t, db) }
		}},
		{"OpenReadOnly", true, func(t *testing.T, path string) (*bolttable.DB, func()) {
			db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			return nil, func() {
				if err := db.Close(closeContext(t)); err != nil {
					t.Error(err)
				}
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "x.db")
			if c.name != "Create" {
				path = newStore(t)
			}
			opts := recordEngineOptions(t)
			rec, logger := newRecorder()
			setDefaultLogger(t, logger)
			db, closeIt := c.open(t, path)
			if len(*opts) != 1 {
				t.Fatalf("%d engine opens, want 1", len(*opts))
			}
			o := (*opts)[0]
			wantFixedOptions(t, c.name, o, c.readOnly)
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if f, err := o.OpenFile(path, os.O_RDWR|os.O_TRUNC, 0o600); err == nil || f != nil {
				t.Errorf("a second OpenFile call answered %v, %v; want an error and no file", f, err)
			}
			if after, err := os.ReadFile(path); err != nil || !bytes.Equal(before, after) {
				t.Errorf("the second OpenFile call changed the data file (%v)", err)
			}
			if n := descriptorsOn(t, path); n != 1 {
				t.Errorf("%d descriptors on the data file after the second call, want the engine's one", n)
			}
			reopened := 0
			for _, r := range rec.all() {
				if r.Message == "bolttable.engine.file_reopened" {
					reopened++
				}
			}
			if reopened != 1 {
				t.Errorf("%d bolttable.engine.file_reopened lines, want 1", reopened)
			}
			if db != nil {
				before := servedID(t, db)
				if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "x") }); err != nil || servedID(t, db) != before+1 {
					t.Errorf("an Update after the open = %v, want the store still committing", err)
				}
			}
			closeIt()
		})
	}
	t.Run("Live reopen", func(t *testing.T) {
		l, _ := openLive(t, storeOptions())
		opts := recordEngineOptions(t)
		if err := l.Reopen(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		if len(*opts) != 1 {
			t.Fatalf("%d engine opens at the reopen, want 1", len(*opts))
		}
		wantFixedOptions(t, "Live reopen", (*opts)[0], false)
	})
}

// TestNoSyncSwitchTurnsEngineSyncsOff pins internal/nosync's switch, the
// crash suite's red control: while it is on, every engine open has bbolt's
// NoSync on and the other options fixed; once it is off again, an open
// has the fixed options.
func TestNoSyncSwitchTurnsEngineSyncsOff(t *testing.T) {
	path := newStore(t)
	opts := recordEngineOptions(t)
	nosync.Set(true)
	t.Cleanup(func() { nosync.Set(false) })
	closeDB(t, openStore(t, path))
	ro, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := ro.Close(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	nosync.Set(false)
	closeDB(t, openStore(t, path))
	if len(*opts) != 3 {
		t.Fatalf("%d engine opens, want 3", len(*opts))
	}
	for n, o := range (*opts)[:2] {
		if !o.NoSync {
			t.Errorf("open %d with the switch on has NoSync off", n+1)
		}
		o.NoSync = false
		wantFixedOptions(t, fmt.Sprintf("open %d with the switch on", n+1), o, n == 1)
	}
	wantFixedOptions(t, "an open with the switch off", (*opts)[2], false)
}

func TestOpenLeavesNeighbourStores(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "x.db")
	neighbours := []string{path + ".compact-tmp", path + ".copy-tmp"}
	for _, p := range append([]string{path}, neighbours...) {
		db, err := bolttable.Create(t.Context(), p, storeSchema(t), storeOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
	}
	if err := os.WriteFile(filepath.Join(dir, gofilesafe.TempName()), []byte("temp"), 0o600); err != nil {
		t.Fatal(err)
	}
	before := snapshot(t, dir)
	closeDB(t, openStore(t, path))
	after := snapshot(t, dir)
	for name, v := range before {
		if name == "x.db" || name == "x.db.lock" || name == ".x.db.bolttable" || strings.HasPrefix(name, ".x.db.bolttable/") {
			continue
		}
		if after[name] != v {
			t.Errorf("%s changed", name)
		}
	}
	for _, p := range neighbours {
		closeDB(t, openStore(t, p))
	}
}

func TestValidationHoldsTheDataFileLock(t *testing.T) {
	t.Run("a foreign engine lock", func(t *testing.T) {
		path := newStore(t)
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		startChild(t, "flock", path)
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("err = %v, want ErrLocked", err)
		}
		if after, err := os.ReadFile(path); err != nil || !bytes.Equal(before, after) {
			t.Errorf("the data file changed (%v)", err)
		}
	})
	t.Run("the engine gets the validated descriptor", func(t *testing.T) {
		path := newStore(t)
		var validated, handed []*os.File
		t.Cleanup(bolttable.SetDescriptorHook(func(event string, f *os.File) {
			switch event {
			case "validated":
				validated = append(validated, f)
			case "handed":
				handed = append(handed, f)
			}
		}))
		openStore(t, path)
		if len(validated) != 1 || len(handed) != 1 || validated[0] != handed[0] {
			t.Errorf("validated %v, handed %v; want one descriptor, the same", validated, handed)
		}
	})
}

func TestInvalidFileUntouched(t *testing.T) {
	for _, c := range pageCheckCases {
		if c.passes {
			continue
		}
		for _, e := range openSteps {
			if !e.exists {
				continue
			}
			t.Run(c.name+" "+e.name, func(t *testing.T) {
				dir := t.TempDir()
				path := filepath.Join(dir, "x.db")
				b := c.bytes()
				if err := os.WriteFile(path, b, 0o600); err != nil {
					t.Fatal(err)
				}
				work := filepath.Join(dir, ".x.db.bolttable", "work")
				if e.name == "Open" {
					if err := os.MkdirAll(work, 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(work, "kept"), []byte("w"), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				refusedNaming(t, e.open(t, path), c.check)
				if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, b) {
					t.Errorf("the data file changed (%v)", err)
				}
				if e.name == "Open" {
					if _, err := os.Stat(filepath.Join(work, "kept")); err != nil {
						t.Errorf("a refused file's open emptied work/: %v", err)
					}
				}
			})
		}
	}
	t.Run("a multi-level engine file passes the walk", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		writeEngine(t, path, manyLevels)
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrFormat) || errors.Is(err, bolttable.ErrInvalidFile) {
			t.Errorf("err = %v, want the walk passed and the missing layout's ErrFormat", err)
		}
	})
}

func TestDescriptorClosedOnce(t *testing.T) {
	t.Run("a clean close", func(t *testing.T) {
		path := newStore(t)
		closeDB(t, openStore(t, path))
		if n := descriptorsOn(t, path); n != 0 {
			t.Errorf("%d descriptors after Close", n)
		}
		closeDB(t, openStore(t, path))
	})
	t.Run("a failed engine close", func(t *testing.T) {
		path := newStore(t)
		db := openStore(t, path)
		var cause error = syscall.EIO
		err := func() error {
			defer bolttable.SetEngineClose(func(error) error { return cause })()
			return db.Close(closeContext(t))
		}()
		if !errors.Is(err, bolttable.ErrCloseFailed) || !errors.Is(err, cause) {
			t.Errorf("Close = %v, want ErrCloseFailed with the cause", err)
		}
		if err := db.Close(closeContext(t)); err != nil {
			t.Errorf("a second Close = %v, want nil", err)
		}
		closeDB(t, openStore(t, path))
	})
	t.Run("a failed engine open", func(t *testing.T) {
		path := newStore(t)
		var ours int
		t.Cleanup(bolttable.SetCloseDescriptor(func(f *os.File) { ours++ }))
		var cause error = syscall.EIO
		t.Cleanup(bolttable.SetEngineOpen(func(path string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
			f, err := o.OpenFile(path, os.O_RDWR, mode)
			if err != nil {
				return nil, err
			}
			_ = f.Close()
			return nil, cause
		}))
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, db)
		if !errors.Is(err, cause) {
			t.Errorf("err = %v, want the engine's", err)
		}
		if ours != 0 {
			t.Errorf("the open closed the engine's descriptor %d more times", ours)
		}
		if n := descriptorsOn(t, path); n != 0 {
			t.Errorf("%d descriptors after the failed open", n)
		}
	})
	for _, c := range []struct {
		open     func(t *testing.T, path string, s *bolttable.Schema, l *bolttable.Lock)
		name     string
		readOnly bool // the engine open that ends its goroutine
		lock     bool
	}{
		{func(t *testing.T, path string, s *bolttable.Schema, _ *bolttable.Lock) {
			db, _ := bolttable.Open(context.Background(), path, s, storeOptions())
			closeIfOpen(t, db)
		}, "Open", false, false},
		{func(_ *testing.T, path string, s *bolttable.Schema, _ *bolttable.Lock) {
			_, _ = bolttable.OpenReadOnly(context.Background(), path, s, bolttable.ReadOptions{})
		}, "OpenReadOnly", true, false},
		{func(_ *testing.T, _ string, _ *bolttable.Schema, l *bolttable.Lock) {
			_, _ = l.TakeCopy(context.Background(), gen)
		}, "TakeCopy's read of the live file", true, true},
		{func(_ *testing.T, _ string, _ *bolttable.Schema, l *bolttable.Lock) {
			_, _ = l.TakeCopy(context.Background(), gen)
		}, "TakeCopy's write of the copy", false, true},
	} {
		t.Run("an engine open that ends its goroutine under "+c.name, func(t *testing.T) {
			path := newStore(t)
			s := storeSchema(t)
			var l *bolttable.Lock
			if c.lock {
				l = holdLock(t, path, nil)
			}
			var ours int
			t.Cleanup(bolttable.SetCloseDescriptor(func(f *os.File) { ours++; _ = f.Close() }))
			t.Cleanup(bolttable.SetEngineOpen(func(path string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
				if o.ReadOnly != c.readOnly {
					return bbolt.Open(path, mode, o)
				}
				runtime.Goexit()
				return nil, nil
			}))
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				c.open(t, path, s, l)
			}()
			<-ended
			if ours != 1 {
				t.Errorf("the descriptor was closed %d times, want once", ours)
			}
			if n := descriptorsOn(t, path) + descriptorsUnder(t, workOf(path)) + descriptorsUnder(t, copiesOf(path)); n != 0 {
				t.Errorf("%d descriptors after the open's goroutine ended", n)
			}
		})
	}
	t.Run("an engine open that asks for the file twice", func(t *testing.T) {
		setDefaultLogger(t, slog.New(slog.DiscardHandler))
		path := newStore(t)
		t.Cleanup(bolttable.SetEngineOpen(func(path string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
			f, err := o.OpenFile(path, os.O_RDWR, mode)
			if err != nil {
				return nil, err
			}
			_ = f.Close()
			_, err = o.OpenFile(path, os.O_RDWR, mode)
			return nil, err
		}))
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrInternal) || !strings.Contains(err.Error(), "asked for its file a second time") {
			t.Errorf("err = %v, want ErrInternal naming the second ask", err)
		}
	})
}

func TestOpenReadOnlyCreatesNothing(t *testing.T) {
	t.Run("a store with no lock file or private directory", func(t *testing.T) {
		path := newStore(t)
		dir := filepath.Dir(path)
		if err := os.Remove(path + ".lock"); err != nil {
			t.Fatal(err)
		}
		if err := os.RemoveAll(filepath.Join(dir, ".x.db.bolttable")); err != nil {
			t.Fatal(err)
		}
		before := snapshot(t, dir)
		s := storeSchema(t)
		db, err := bolttable.OpenReadOnly(t.Context(), path, s, bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		want, err := s.Declarations()
		if err != nil {
			t.Fatal(err)
		}
		err = db.View(t.Context(), func(r *bolttable.ReadTx) error {
			got, err := r.Declarations()
			if err == nil && !slices.Equal(got, want) {
				err = fmt.Errorf("Declarations = %v, want %v", got, want)
			}
			return err
		})
		if err != nil {
			t.Error(err)
		}
		if err := db.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		sameTree(t, dir, before)
	})
	t.Run("an absent data file", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "x.db")
		db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		if db != nil {
			t.Fatal("answered a ReadDB")
		}
		fileErr(t, err, bolttable.FileData, "")
		if !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("err = %v, want fs.ErrNotExist", err)
		}
		if entries, _ := os.ReadDir(dir); len(entries) != 0 {
			t.Errorf("OpenReadOnly created %v", entries)
		}
	})
	t.Run("a writer's engine lock", func(t *testing.T) {
		path := newStore(t)
		startChild(t, "flock", path)
		ctx := watchContext(t)
		db, err := bolttable.OpenReadOnly(ctx, path, storeSchema(t), bolttable.ReadOptions{})
		if db != nil {
			t.Fatal("answered a ReadDB")
		}
		if !errors.Is(err, bolttable.ErrLocked) || ctx.Err() != nil {
			t.Errorf("err = %v, want ErrLocked at once", err)
		}
	})
	t.Run("a writable open beside a reader", func(t *testing.T) {
		path := newStore(t)
		r, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close(closeContext(t)) }()
		o := storeOptions()
		o.LockWait = time.Hour
		ctx := watchContext(t)
		db, err := bolttable.Open(ctx, path, storeSchema(t), o)
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrLocked) || ctx.Err() != nil {
			t.Errorf("err = %v under an hour's LockWait, want ErrLocked at once", err)
		}
	})
	t.Run("a reader across an Install", func(t *testing.T) {
		path := newStore(t)
		rawPut(t, path, "old", "live")
		r, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close(closeContext(t)) }()
		l := holdLock(t, path, nil)
		if err := l.Install(filepath.Base(stageStore(t, l, "new"))); err != nil {
			t.Fatal(err)
		}
		err = r.View(t.Context(), func(tx *bolttable.ReadTx) error {
			if _, ok := bolttable.TxGet(tx, []byte("old")); !ok {
				return errors.New("the reader lost the old file's row")
			}
			if _, ok := bolttable.TxGet(tx, []byte("new")); ok {
				return errors.New("the reader sees the installed file's row")
			}
			return nil
		})
		if err != nil {
			t.Error(err)
		}
		o := storeOptions()
		o.Lock = l
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
		if err != nil {
			t.Fatalf("a writable Open under the Lock beside the reader: %v", err)
		}
		closeAtEnd(t, db)
		err = db.View(t.Context(), func(tx *bolttable.ReadTx) error {
			if v, ok := bolttable.TxGet(tx, []byte("new")); !ok || string(v) != "staged" {
				return errors.New("the writable open does not read the installed file")
			}
			return nil
		})
		if err != nil {
			t.Error(err)
		}
		closeDB(t, db)
	})
}

func TestCloseWaitsForCallsInFlight(t *testing.T) {
	db := openStore(t, newStore(t))
	entered, release := make(chan struct{}), make(chan struct{})
	viewDone := make(chan error, 1)
	go func() {
		viewDone <- db.View(context.Background(), func(*bolttable.ReadTx) error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	err := expired(t, db.Close)
	de, ok := errors.AsType[*bolttable.DrainError](err)
	if !ok || de.Op != "close" || !errors.Is(err, context.DeadlineExceeded) || len(de.Holders) != 1 || de.Holders[0].Kind != bolttable.HolderView {
		t.Errorf("Close while a View runs = %v, want a *DrainError of close naming the View, matching context.DeadlineExceeded", err)
	}
	if err := db.View(t.Context(), func(*bolttable.ReadTx) error { return nil }); err != nil {
		t.Errorf("a View after the expired Close: %v, want the handle still serving", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- db.Close(closeContext(t)) }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned %v while a View runs", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-viewDone; err != nil {
		t.Error(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if err := db.Close(closeContext(t)); err != nil {
		t.Errorf("a second Close = %v, want nil", err)
	}
	ended, cancel := context.WithTimeout(t.Context(), time.Hour)
	cancel()
	for i := range 100 {
		if err := db.Close(ended); err != nil {
			t.Fatalf("a second Close with an ended context = %v on try %d, want nil", err, i)
		}
	}
	err = db.View(t.Context(), func(*bolttable.ReadTx) error {
		t.Error("View ran after Close")
		return nil
	})
	ce, ok := errors.AsType[*bolttable.ClosedError](err)
	if !ok || ce.Store != "app" || ce.Class != unreadable {
		t.Errorf("View after Close = %v, want a *ClosedError{app, unreadable}", err)
	}
}

func TestDrainNeedsDeadline(t *testing.T) {
	db := openStore(t, newStore(t))
	if err := db.Close(context.Background()); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("Close with no deadline = %v, want ErrMisuse", err)
	}
	if err := db.View(t.Context(), func(*bolttable.ReadTx) error { return nil }); err != nil {
		t.Errorf("a View after the refused Close: %v", err)
	}
	l, _ := openLive(t, storeOptions())
	epoch := l.Epoch()
	if err := l.Reopen(context.Background()); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("Live.Reopen with no deadline = %v, want ErrMisuse", err)
	}
	if err := l.Close(context.Background()); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("Live.Close with no deadline = %v, want ErrMisuse", err)
	}
	if err := l.View(t.Context(), viewNothing); err != nil || l.Epoch() != epoch {
		t.Errorf("a View after the refused calls = %v with epoch %x, want the same open %x serving", err, l.Epoch(), epoch)
	}
}

func TestViewAnswersAtOnce(t *testing.T) {
	db := openStore(t, newStore(t))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := db.View(ctx, func(*bolttable.ReadTx) error {
		t.Error("View ran with its context done")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("View with a done context = %v, want context.Canceled", err)
	}
	appErr := errors.New("app")
	if err := db.View(t.Context(), func(*bolttable.ReadTx) error { return appErr }); err != appErr {
		t.Errorf("View = %v, want fn's error as is", err)
	}
	if err := db.View(t.Context(), nil); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("View of a nil fn = %v, want ErrMisuse", err)
	}
}

// wantNoStrandedPage fails the test unless bbolt's consistency check of
// the closed store at path passes: pages a commit took and never stored,
// left out of a freelist a later commit stored, read as unreachable
// unfreed.
func wantNoStrandedPage(t *testing.T, path string) {
	t.Helper()
	errs, err := engineCheck(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range errs {
		t.Errorf("Tx.Check: %v", err)
	}
}

// engineCheck answers what bbolt's consistency check finds in the closed
// file at path.
func engineCheck(path string) (found []error, err error) {
	e, err := bbolt.Open(path, 0o600, &bbolt.Options{ReadOnly: true, Timeout: watchdog})
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, e.Close()) }()
	err = e.View(func(tx *bbolt.Tx) error {
		for cerr := range tx.Check() {
			found = append(found, cerr)
		}
		return nil
	})
	return found, err
}

// sameValues reports whether got and want hold the same values, each as
// often, in any order.
func sameValues(got, want []any) bool {
	count := func(vs []any) map[any]int {
		m := map[any]int{}
		for _, v := range vs {
			m[v]++
		}
		return m
	}
	return maps.Equal(count(got), count(want))
}

// panicValues are the Values of every *PanicError in err's tree.
func panicValues(err error) []any {
	var vs []any
	if pe, ok := err.(*bolttable.PanicError); ok { //nolint:errorlint // the walk reads each node itself
		vs = append(vs, pe.Value)
	}
	switch u := err.(type) { //nolint:errorlint // the walk reads each node itself
	case interface{ Unwrap() error }:
		vs = append(vs, panicValues(u.Unwrap())...)
	case interface{ Unwrap() []error }:
		for _, e := range u.Unwrap() {
			vs = append(vs, panicValues(e)...)
		}
	}
	return vs
}

// TestOpenUnwindExitGivesTheLeaseBack ends the goroutine in the engine's
// close while a failed Open unwinds: the Lock the open adopted is the
// caller's again, so it releases.
func TestOpenUnwindExitGivesTheLeaseBack(t *testing.T) {
	path := newStore(t)
	lock := holdLockChecked(t, path)
	restoreStep := bolttable.SetOpenStepHook(func(step string) error {
		if step == "library" {
			return errors.New("stopped after the engine started")
		}
		return nil
	})
	restoreClose := bolttable.SetEngineClose(func(error) error {
		runtime.Goexit()
		return nil
	})
	restore := func() { restoreClose(); restoreStep() }
	t.Cleanup(restore)
	o := storeOptions()
	o.Lock = lock
	s := storeSchema(t)
	var returned *bolttable.DB
	exitsUnanswered(t, "Open", func() {
		db, _ := bolttable.Open(t.Context(), path, s, o)
		if db != nil {
			closeAtEnd(t, db)
		}
		returned = db
	})
	restore()
	closeIfOpen(t, returned)
	if err := lock.Release(); err != nil {
		t.Fatalf("Release after the ended Open = %v, want nil: the open still holds the Lock", err)
	}
	closeDB(t, openStore(t, path))
}
