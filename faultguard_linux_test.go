package bolttable_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
	"golang.org/x/sys/unix"
)

func init() {
	childActions["read-begin-fault"] = readBeginFaultChild
	childActions["write-begin-fault"] = writeBeginFaultChild
	childActions["page-zero-unreadable"] = pageZeroUnreadableChild
}

// faultAt makes the guarded engine body named site meet a memory fault
// until restore is called or the test ends.
func faultAt(t *testing.T, site string) (restore func()) {
	t.Helper()
	restore = bolttable.SetFaultHook(func(s string) {
		if s == site {
			memoryFault()
		}
	})
	t.Cleanup(restore)
	return restore
}

func faulted(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, bolttable.ErrReadFault) || errors.Is(err, bolttable.ErrInvalidFile) {
		t.Fatalf("err = %v, want ErrReadFault and not ErrInvalidFile", err)
	}
}

// faultSchema is the tests' store schema with its tables app.users and
// the clearable cache.pages; widened adds app.extra, an upgrade.
func faultSchema(t *testing.T, widened bool) (*bolttable.Schema, *bolttable.Table[uint64, row], *bolttable.Table[string, row]) {
	t.Helper()
	s := mustSchema(t, "app")
	app := mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"})
	cache := mustNamespace(t, s, "cache", bolttable.NamespaceOptions{ID: "cache", Clearable: true})
	users := bolttable.Must(bolttable.DefineTable(app, 'u', "users", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.users"}))
	pages := bolttable.Must(bolttable.DefineTable(cache, 'p', "pages", bolttable.StringKey{}, rowCodec(), bolttable.TableOptions{ID: "cache.pages"}))
	if widened {
		bolttable.Must(bolttable.DefineTable(app, 'x', "extra", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.extra"}))
	}
	return s, users, pages
}

func openFault(t *testing.T, path string, s *bolttable.Schema, retention int) *bolttable.DB {
	t.Helper()
	o := storeOptions()
	o.Retention = retention
	db, err := bolttable.Open(t.Context(), path, s, o)
	closeAtEnd(t, wantStore(t, db, err))
	return db
}

func userStored(t *testing.T, db *bolttable.DB, users *bolttable.Table[uint64, row], k uint64) bool {
	t.Helper()
	var found bool
	if err := db.View(t.Context(), func(r *bolttable.ReadTx) (err error) {
		_, found, err = users.Get(r, k)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

func TestEngineFaultsAnswerErrReadFault(t *testing.T) {
	t.Run("the open's library read", func(t *testing.T) {
		path := newStore(t)
		restore := faultAt(t, "library read")
		opened, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, opened)
		faulted(t, err)
		ro, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		closeIfOpen(t, ro)
		faulted(t, err)
		restore()
		t.Cleanup(bolttable.SetFaultHook(func(s string) {
			if s == "library read" {
				panic("an engine panic on a page it cannot use")
			}
		}))
		opened, err = bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, opened)
		if !errors.Is(err, bolttable.ErrInvalidFile) {
			t.Errorf("an engine panic in the library read = %v, want ErrInvalidFile", err)
		}
		bolttable.SetFaultHook(nil)
		closeDB(t, openStore(t, path))
	})
	t.Run("the birth's records", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		faultAt(t, "birth records")
		opened, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		closeIfOpen(t, opened)
		faulted(t, err)
		if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the data file after a faulted birth: %v, want none", err)
		}
	})
	t.Run("the upgrade's commit point", func(t *testing.T) {
		path := newStore(t)
		wide, _, _ := faultSchema(t, true)
		restore := faultAt(t, "upgrade")
		opened, err := bolttable.Open(t.Context(), path, wide, storeOptions())
		closeIfOpen(t, opened)
		faulted(t, err)
		if !errors.Is(err, bolttable.ErrUpgrade) {
			t.Errorf("a faulted upgrade = %v, want ErrUpgrade over the fault", err)
		}
		restore()
		narrow, _, _ := faultSchema(t, false)
		closeDB(t, openFault(t, path, narrow, 0))
	})
	for _, c := range []struct {
		site  string
		write func(*bolttable.Table[uint64, row]) func(*bolttable.Tx) error
	}{
		{"stamp", func(users *bolttable.Table[uint64, row]) func(*bolttable.Tx) error {
			return withOp(func(tx *bolttable.Tx) error {
				if _, err := tx.Stamp(); err != nil {
					return err
				}
				return put(tx, "x")
			})
		}},
		{"change log head", func(users *bolttable.Table[uint64, row]) func(*bolttable.Tx) error { return putRow(users, 1, 1) }},
		{"change log", func(users *bolttable.Table[uint64, row]) func(*bolttable.Tx) error { return putRow(users, 1, 1) }},
	} {
		t.Run("the commit's "+c.site, func(t *testing.T) {
			s, users, _ := faultSchema(t, false)
			db := openFault(t, newStore(t), s, 0)
			restore := faultAt(t, c.site)
			faulted(t, db.Update(t.Context(), c.write(users)))
			restore()
			if userStored(t, db, users, 1) || stored(t, db, "x") {
				t.Error("a faulted commit step stored its write")
			}
			if err := db.Update(t.Context(), c.write(users)); err != nil {
				t.Fatalf("the next Update: %v", err)
			}
		})
	}
	t.Run("the commit's clear acknowledgement", func(t *testing.T) {
		s, _, pages := faultSchema(t, false)
		db := openFault(t, newStore(t), s, 0)
		faultAt(t, "clear acknowledgement")
		err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := bind(tx, time.Now()); err != nil {
				return err
			}
			return tx.Clear(pages)
		})
		faulted(t, err)
	})
	t.Run("the open's log trim", func(t *testing.T) {
		s, users, _ := faultSchema(t, false)
		path := newStore(t)
		db := openFault(t, path, s, 0)
		commitRange(t, db, users, 1, 6)
		closeDB(t, db)
		faultAt(t, "log trim")
		faulted(t, join(t, "the log trim", bolttable.WaitLogTrim, openFault(t, path, s, 2)))
	})
	t.Run("the retired area's deletion", func(t *testing.T) {
		s, _, pages := faultSchema(t, false)
		db := openFault(t, newStore(t), s, 0)
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return pages.Put(tx, "a", &row{N: 1}) }); err != nil {
			t.Fatal(err)
		}
		faultAt(t, "retired area")
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := bind(tx, time.Now()); err != nil {
				return err
			}
			if err := tx.Clear(pages); err != nil {
				return err
			}
			return ackAll(tx)
		}); err != nil {
			t.Fatal(err)
		}
		faulted(t, join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db))
	})
	t.Run("the offline row repair", func(t *testing.T) {
		path := newStore(t)
		faultAt(t, "row repair")
		_, err := bolttable.DeleteUnparsableRows(t.Context(), path, storeSchema(t), lockedOptions(t, path), "app.users")
		faulted(t, err)
	})
	t.Run("the layout rewrite", func(t *testing.T) {
		path := newStore(t)
		lock, err := bolttable.TryLockPath(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = lock.Release() })
		faultAt(t, "layout rewrite")
		faulted(t, seam.RewriteLayout(lock, 0))
	})
}

// readBeginFaultChild opens path and meets a memory fault in a View's
// begin, outside any guard.
func readBeginFaultChild(path string) error {
	s, err := newStoreSchema()
	if err != nil {
		return err
	}
	db, err := bolttable.Open(context.Background(), path, s, storeOptions())
	if err != nil {
		return err
	}
	bolttable.SetBeginHook(func() error {
		injectFault()
		return nil
	})
	err = db.View(context.Background(), func(*bolttable.ReadTx) error { return nil })
	return fmt.Errorf("a View whose begin met a memory fault answered %v", err)
}

// writeBeginFaultChild meets a memory fault in the begin of a copy's
// destination write, which runs inside the copy walk's guard.
func writeBeginFaultChild(path string) error {
	l, err := bolttable.TryLockPath(path, nil)
	if err != nil {
		return err
	}
	bolttable.SetFaultHook(func(site string) {
		if site == "write begin" {
			injectFault()
		}
	})
	_, err = l.TakeCopy(context.Background(), gen)
	return fmt.Errorf("a TakeCopy whose destination begin met a memory fault answered %v", err)
}

// faultInjected starts the line a begin-fault child writes to stderr
// before its injected fault, followed by the faulting address.
const faultInjected = "fault injected at "

// injectFault reads a page no access may read after naming its address on
// stderr, so the parent credits only the fault at that address.
func injectFault() {
	b, err := unix.Mmap(-1, 0, os.Getpagesize(), unix.PROT_NONE, unix.MAP_ANON|unix.MAP_PRIVATE)
	if err != nil {
		panic(err)
	}
	_, _ = fmt.Fprintf(os.Stderr, "%s%p\n", faultInjected, &b[0])
	faultSink = b[0]
}

func TestBeginFaultEndsTheProcess(t *testing.T) {
	for _, action := range []string{"read-begin-fault", "write-begin-fault"} {
		t.Run(action, func(t *testing.T) {
			cmd := exec.Command(os.Args[0])
			cmd.Env = append(os.Environ(), childEnv+"="+action, childEnv+"_PATH="+newStore(t))
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			err, ended := receive(done)
			if !ended {
				_ = cmd.Process.Kill()
				await(t, done, "the killed faulting child's end")
				t.Fatal("child still ran at the watchdog after the fault")
			}
			_, after, named := strings.Cut(stderr.String(), faultInjected)
			addr, _, _ := strings.Cut(after, "\n")
			if err == nil || !named || !strings.Contains(after, "unexpected fault address "+addr+"\n") {
				t.Fatalf("child answered %v: %s, want it ended by the injected fault", err, stderr.String())
			}
		})
	}
	t.Run("an engine open's fault is answered", func(t *testing.T) {
		path := newStore(t)
		failEngineOpen(t, func(string) error {
			memoryFault()
			return nil
		})
		opened, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, opened)
		faulted(t, err)
	})
}

// pageZeroUnreadableChild opens path read-only with page zero of the
// engine's mapping made unreadable once the library read is done.
func pageZeroUnreadableChild(path string) error {
	var e *bbolt.DB
	protected := false
	bolttable.SetEngineOpen(func(p string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
		db, err := bbolt.Open(p, mode, o)
		e = db
		return db, err
	})
	bolttable.SetOpenStepHook(func(step string) error {
		if step != "library" {
			return nil
		}
		if _, _, errno := unix.Syscall(unix.SYS_MPROTECT, e.Info().Data, uintptr(os.Getpagesize()), unix.PROT_NONE); errno != 0 {
			return errno
		}
		protected = true
		return nil
	})
	s, err := newStoreSchema()
	if err != nil {
		return err
	}
	ro, err := bolttable.OpenReadOnly(context.Background(), path, s, bolttable.ReadOptions{})
	if ro == nil {
		return cmp.Or(err, errors.New("OpenReadOnly answered neither a store nor an error"))
	}
	if err != nil {
		return fmt.Errorf("OpenReadOnly answered a store and %w", err)
	}
	if !protected {
		return errors.New("the open served without its library step: page zero was never made unreadable")
	}
	return nil
}

func TestReadOnlyOpenReadsNoPageZeroAfterItsLibraryRead(t *testing.T) {
	path := newStore(t)
	cmd := exec.CommandContext(watchContext(t), os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"=page-zero-unreadable", childEnv+"_PATH="+path)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("a read-only open whose page zero turned unreadable after its library read answered %v: %s", err, out)
	}
}

type panicHandler struct{ msg string }

func (panicHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h panicHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == h.msg {
		panic(h)
	}
	return nil
}

func (h panicHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h panicHandler) WithGroup(string) slog.Handler      { return h }

func panicValue(f func()) (v any) {
	defer func() { v = recover() }()
	f()
	return nil
}

func TestLogHandlerPanicLeavesTheOpen(t *testing.T) {
	stamped := func(t *testing.T) (string, *bolttable.Schema) {
		f, db := stampStore(t, make([]byte, 7), slog.New(slog.DiscardHandler))
		closeDB(t, db)
		return f.path, readSchema(t)
	}
	pending := func(t *testing.T) (string, *bolttable.Schema) {
		path := createContract(t, clearable())
		putJournalEntry(t, path, "app", "app.t", string(bolttable.ClearCodec))
		return path, clearable().schema(t)
	}
	writable := func(t *testing.T, path string, s *bolttable.Schema, l *slog.Logger) error {
		db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app", Logger: l})
		return closeAnswer(t, db, err)
	}
	readOnly := func(t *testing.T, path string, s *bolttable.Schema, l *slog.Logger) error {
		db, err := bolttable.OpenReadOnly(t.Context(), path, s, bolttable.ReadOptions{Logger: l})
		return closeAnswer(t, db, err)
	}
	for _, arm := range []struct {
		name, msg string
		store     func(*testing.T) (string, *bolttable.Schema)
		open      func(*testing.T, string, *bolttable.Schema, *slog.Logger) error
	}{
		{"Open warning of a malformed stamp record", "bolttable.stamp.record_replaced", stamped, writable},
		{"Open naming a pending reset", "bolttable.reset.pending", pending, writable},
		{"OpenReadOnly naming a pending reset", "bolttable.reset.pending", pending, readOnly},
	} {
		t.Run(arm.name, func(t *testing.T) {
			path, s := arm.store(t)
			h := panicHandler{arm.msg}
			var handed []*os.File
			restore := bolttable.SetDescriptorHook(func(event string, f *os.File) {
				if event == "handed" {
					handed = append(handed, f)
				}
			})
			var err error
			v := panicValue(func() { err = arm.open(t, path, s, slog.New(h)) })
			restore()
			if v != h {
				t.Errorf("the open with a log handler that panics = %v, panic %v; want the handler's panic", err, v)
			}
			if len(handed) == 0 {
				t.Error("the open handed the engine no descriptor")
			}
			for _, f := range handed {
				if _, serr := f.Stat(); !errors.Is(serr, os.ErrClosed) {
					t.Errorf("the descriptor the open handed the engine answers Stat %v after the panic, want it closed", serr)
				}
			}
			if err := writable(t, path, s, slog.New(slog.DiscardHandler)); err != nil {
				t.Errorf("the writable open after it = %v, want the store served", err)
			}
		})
	}
}
