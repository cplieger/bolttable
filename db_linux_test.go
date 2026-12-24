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
	"runtime"
	"runtime/pprof"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
	"golang.org/x/sys/unix"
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
}

// newStore creates a store under storeSchema in a fresh directory and
// answers its path, closed.
func newStore(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := createStore(t.Context(), path, storeSchema(t), storeOptions(), nil)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return path
}

// openSchema opens path under s and closes it when the test ends.
func openSchema(t *testing.T, path string, s *bolttable.Schema) *bolttable.DB {
	t.Helper()
	db, err := bolttable.Open(t.Context(), path, s, storeOptions())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	return db
}

// rewrite opens the store at path with Options.DropDamaged, which writes the
// file anew whatever it holds, and answers the open's error; a store that
// opened is closed again.
func rewrite(t *testing.T, path string, logger *slog.Logger) error {
	t.Helper()
	o := storeOptions()
	o.Logger, o.DropDamaged = logger, true
	db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
	if err == nil {
		closeDB(t, db)
	}
	return err
}

// openStore opens path under storeSchema and closes it when the test ends.
func openStore(t *testing.T, path string) *bolttable.DB {
	t.Helper()
	return openSchema(t, path, storeSchema(t))
}

func closeDB(t *testing.T, db *bolttable.DB) {
	t.Helper()
	noErr(t, db.Close(closeContext(t)))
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
	noErr(t, pprof.Lookup("goroutine").WriteTo(&b, 2))
	var found []string
	for g := range strings.SplitSeq(b.String(), "\n\n") {
		if strings.Contains(g, "go.etcd.io/bbolt") || strings.Contains(g, "bolttable/v2.(") {
			found = append(found, g)
		}
	}
	return found
}

// TestOpenMakesAMissingStore: an open makes the store where there is none and
// says so once, and refuses, changing nothing, when only a copy of one is left.
func TestOpenMakesAMissingStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	for _, want := range []bool{true, false} {
		db := openStore(t, path)
		if r, err := db.Report(t.Context()); err != nil || r.New != want || r.Copy != "" || len(r.Emptied) != 0 {
			t.Errorf("Report = %+v, %v; want New %v and nothing updated", r, err, want)
		}
		closeDB(t, db)
	}
	noErr(t, os.Rename(path, filepath.Join(copiesOf(path), "old-1")))
	before := snapshot(t, filepath.Dir(path))
	db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
	closeIfOpen(t, db)
	fileErr(t, err, bolttable.FileData, "")
	if !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), filepath.Join(".x.db.bolttable", "copies")) {
		t.Errorf("err = %v, want fs.ErrNotExist and the copies named", err)
	}
	sameTree(t, filepath.Dir(path), before)
}

func openNamed(t *testing.T, name string) error {
	t.Helper()
	db, err := bolttable.Open(t.Context(), filepath.Join(t.TempDir(), "x.db"), storeSchema(t), bolttable.Options{Name: name})
	if err == nil {
		closeDB(t, db)
	}
	return err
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
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			o := storeOptions()
			c.edit(&o)
			s := storeSchema(t)
			db, err := bolttable.Open(t.Context(), filepath.Join(dir, "x.db"), s, o)
			closeIfOpen(t, db)
			wantMisuse(t, "Open", err, "Options."+c.field)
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
	for _, name := range []string{"a", "a0._-" + strings.Repeat("z", 59)} {
		if err := openNamed(t, name); err != nil {
			t.Errorf("Open with Name %q: %v", name, err)
		}
	}
}

// readEngine reads the closed store at path through the engine directly.
func readEngine(t *testing.T, path string, fn func(tx *bbolt.Tx) error) {
	t.Helper()
	e, err := bbolt.Open(path, 0o600, &bbolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	noErr(t, e.View(fn))
}

// writeEngine changes the closed store at path through the engine directly.
func writeEngine(t *testing.T, path string, fn func(tx *bbolt.Tx) error) {
	t.Helper()
	e, err := bbolt.Open(path, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	noErr(t, e.Update(fn))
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
		"Open of a missing store",
		[]string{"lease", "private-dir", "clean-up", "work-file", "engine", "birth", "link", "unlink", "library"},
		func(t *testing.T, path string) error {
			db, err := createStore(t.Context(), path, storeSchema(t), storeOptions(), nil)
			closeIfOpen(t, db)
			return err
		}, false,
	},
	{
		"Look",
		[]string{"data-file", "pages"},
		func(t *testing.T, path string) error {
			_, err := bolttable.Look(t.Context(), path)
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
				l, err := bolttable.TryLockPath(path)
				if err != nil {
					t.Fatalf("the lease is still held: %v", err)
				}
				noErr(t, l.Release())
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
	for _, missing := range []bool{true, false} {
		t.Run(fmt.Sprintf("an Open, the store missing %v", missing), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "x.db")
			if !missing {
				path = newStore(t)
			}
			opts := recordEngineOptions(t)
			rec, logger := newRecorder()
			setDefaultLogger(t, logger)
			db := openStore(t, path)
			if len(*opts) != 1 {
				t.Fatalf("%d engine opens, want 1", len(*opts))
			}
			o := (*opts)[0]
			wantFixedOptions(t, "Open", o, false)
			before := fileBytes(t, path)
			if f, err := o.OpenFile(path, os.O_RDWR|os.O_TRUNC, 0o600); !errors.Is(err, bolttable.ErrInternal) || f != nil {
				t.Errorf("a second OpenFile call answered %v, %v; want ErrInternal and no file", f, err)
			}
			wantBytes(t, path, before)
			if n := descriptorsOn(t, path); n != 1 {
				t.Errorf("%d descriptors on the data file after the second call, want the engine's one", n)
			}
			if lines := rec.all(); len(lines) != 1 || lines[0].Message != "bolttable.engine.file_reopened" {
				t.Errorf("logged %v, want one bolttable.engine.file_reopened line", lines)
			}
			if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "x") }); err != nil {
				t.Errorf("an Update after the refused call = %v, want the store still committing", err)
			}
		})
	}
	t.Run("a look", func(t *testing.T) {
		path := newStore(t)
		opts := recordEngineOptions(t)
		if _, err := bolttable.Look(t.Context(), path); err != nil || len(*opts) != 1 {
			t.Fatalf("Look = %v with %d engine opens, want 1", err, len(*opts))
		}
		wantFixedOptions(t, "Look", (*opts)[0], true)
	})
	t.Run("an update", func(t *testing.T) {
		path := newStore(t)
		opts := recordEngineOptions(t)
		noErr(t, rewrite(t, path, nil))
		if len(*opts) != 2 {
			t.Fatalf("%d engine opens, want the old file's and the new one's", len(*opts))
		}
		for _, o := range *opts {
			wantFixedOptions(t, "an update", o, false)
		}
	})
}

func TestValidationHoldsTheDataFileLock(t *testing.T) {
	t.Run("a foreign engine lock", func(t *testing.T) {
		path := newStore(t)
		before := fileBytes(t, path)
		startChild(t, "flock", path)
		o := storeOptions()
		o.LockWait = time.Hour
		ctx := watchContext(t)
		db, err := bolttable.Open(ctx, path, storeSchema(t), o)
		closeIfOpen(t, db)
		_, lookErr := bolttable.Look(ctx, path)
		if !errors.Is(err, bolttable.ErrLocked) || !errors.Is(lookErr, bolttable.ErrLocked) || ctx.Err() != nil {
			t.Errorf("Open under an hour's LockWait = %v and Look = %v, want ErrLocked of both at once", err, lookErr)
		}
		wantBytes(t, path, before)
	})
	t.Run("a look's shared lock", func(t *testing.T) {
		path := newStore(t)
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()
		noErr(t, syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB))
		if err := openSteps[0].open(t, path); !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("Open beside a look = %v, want ErrLocked", err)
		}
		if _, err := bolttable.Look(t.Context(), path); err != nil {
			t.Errorf("Look beside another = %v, want nil", err)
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
				if flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFD, 0); err != nil || flags&unix.FD_CLOEXEC == 0 {
					t.Errorf("a child process would inherit the file and its lock (flags %#x, %v)", flags, err)
				}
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
				noErr(t, os.WriteFile(path, b, 0o600))
				work := filepath.Join(dir, ".x.db.bolttable", "work")
				if e.name == "Open" {
					noErr(t, os.MkdirAll(work, 0o700))
					noErr(t, os.WriteFile(filepath.Join(work, "kept"), []byte("w"), 0o600))
				}
				refusedNaming(t, e.open(t, path), c.check)
				wantBytes(t, path, b)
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
		open func(path string, s *bolttable.Schema)
		name string
		ends int // the engine open that ends its goroutine, from 1
	}{
		{func(path string, s *bolttable.Schema) {
			_, _ = bolttable.Open(context.Background(), path, s, storeOptions())
		}, "Open", 1},
		{func(path string, _ *bolttable.Schema) { _, _ = bolttable.Look(context.Background(), path) }, "Look", 1},
		{func(path string, s *bolttable.Schema) {
			o := storeOptions()
			o.DropDamaged = true
			_, _ = bolttable.Open(context.Background(), path, s, o)
		}, "an update's second file", 2},
	} {
		t.Run("an engine open that ends its goroutine under "+c.name, func(t *testing.T) {
			path := newStore(t)
			s := storeSchema(t)
			var ours int
			t.Cleanup(bolttable.SetCloseDescriptor(func(f *os.File) { ours++; _ = f.Close() }))
			opens := 0
			t.Cleanup(bolttable.SetEngineOpen(func(path string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
				if opens++; opens != c.ends {
					return bbolt.Open(path, mode, o)
				}
				runtime.Goexit()
				return nil, nil
			}))
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				c.open(path, s)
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
	e, err := bbolt.Open(path, 0o600, &bbolt.Options{ReadOnly: true})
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

// TestLookTouchesNothing: a look needs neither lock file nor private
// directory, makes none, and answers for a missing file.
func TestLookTouchesNothing(t *testing.T) {
	path := newStore(t)
	dir := filepath.Dir(path)
	noErr(t, errors.Join(os.Remove(path+".lock"), os.RemoveAll(privateOf(path))))
	before := snapshot(t, dir)
	c, err := bolttable.Look(t.Context(), path)
	if err != nil || c.Schema != "app" || c.Copy || len(c.Tables) != 2 {
		t.Errorf("Look = %+v, %v, want the store app and its two tables", c, err)
	}
	_, err = bolttable.Look(t.Context(), filepath.Join(dir, "y.db"))
	fileErr(t, err, bolttable.FileData, "y.db")
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Look of a missing file = %v, want fs.ErrNotExist", err)
	}
	sameTree(t, dir, before)
}

func TestCloseAgain(t *testing.T) {
	db := openStore(t, newStore(t))
	if err := db.Close(context.Background()); err != nil {
		t.Errorf("Close with no deadline = %v, want nil", err)
	}
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	for i := range 100 {
		if err := db.Close(ended); err != nil {
			t.Fatalf("a second Close with an ended context = %v on try %d, want nil", err, i)
		}
	}
	if err := db.View(t.Context(), viewNothing); !errors.Is(err, bolttable.ErrClosed) || !strings.Contains(err.Error(), "app") {
		t.Errorf("View after Close = %v, want ErrClosed naming the store app", err)
	}
}
