package bolttable_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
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

// faultSchema is the tests' store schema with its table app.users;
// widened adds app.extra, an upgrade.
func faultSchema(t *testing.T, widened bool) (*bolttable.Schema, *bolttable.Table[uint64, row]) {
	t.Helper()
	s, users := storeTables(t)
	if widened {
		more := mustNamespace(t, s, "more", bolttable.NamespaceOptions{ID: "app.more"})
		bolttable.Must(bolttable.DefineTable(more, "extra", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.extra"}))
	}
	return s, users
}

func TestEngineFaultsAnswerErrReadFault(t *testing.T) {
	t.Run("the open's library read", func(t *testing.T) {
		path := newStore(t)
		restore := faultAt(t, "library read")
		_, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		faulted(t, err)
		_, err = bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		faulted(t, err)
		restore()
		t.Cleanup(bolttable.SetFaultHook(func(s string) {
			if s == "library read" {
				panic("an engine panic on a page it cannot use")
			}
		}))
		if _, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions()); !errors.Is(err, bolttable.ErrInvalidFile) {
			t.Errorf("an engine panic in the library read = %v, want ErrInvalidFile", err)
		}
		bolttable.SetFaultHook(nil)
		closeDB(t, openStore(t, path))
	})
	t.Run("the birth's records", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		faultAt(t, "birth records")
		_, err := createStore(t.Context(), path, storeSchema(t), storeOptions(), nil)
		faulted(t, err)
		if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the data file after a faulted birth: %v, want none", err)
		}
	})
	t.Run("the upgrade's commit", func(t *testing.T) {
		path := newStore(t)
		wide, _ := faultSchema(t, true)
		restore := bolttable.SetCopyCommitHook(func(int) error { memoryFault(); return nil })
		t.Cleanup(restore)
		_, err := bolttable.Open(t.Context(), path, wide, storeOptions())
		faulted(t, err)
		if !errors.Is(err, bolttable.ErrUpgrade) {
			t.Errorf("a faulted upgrade = %v, want ErrUpgrade over the fault", err)
		}
		restore()
		narrow, _ := faultSchema(t, false)
		closeDB(t, openSchema(t, path, narrow))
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

// writeBeginFaultChild meets a memory fault in the begin of an update's
// second file, which runs inside the guard over the first file's pages.
func writeBeginFaultChild(path string) error {
	s, err := newStoreSchema()
	if err != nil {
		return err
	}
	bolttable.SetFaultHook(func(site string) {
		if site == "write begin" {
			injectFault()
		}
	})
	o := storeOptions()
	o.DropDamaged = true
	_, err = bolttable.Open(context.Background(), path, s, o)
	return fmt.Errorf("an update whose second file's begin met a memory fault answered %v", err)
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
			select {
			case err := <-done:
				_, after, named := strings.Cut(stderr.String(), faultInjected)
				addr, _, _ := strings.Cut(after, "\n")
				if err == nil || !named || !strings.Contains(after, "unexpected fault address "+addr+"\n") {
					t.Fatalf("child answered %v: %s, want it ended by the injected fault", err, stderr.String())
				}
			case <-time.After(watchdog):
				_ = cmd.Process.Kill()
				await(t, done, "the killed child's end")
				t.Fatal("child still ran at the watchdog after the fault")
			}
		})
	}
	t.Run("an engine open's fault is answered", func(t *testing.T) {
		path := newStore(t)
		failEngineOpen(t, func(string) error {
			memoryFault()
			return nil
		})
		_, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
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
	if _, err := bolttable.OpenReadOnly(context.Background(), path, s, bolttable.ReadOptions{}); err != nil {
		return err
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

// TestLogHandlerPanicLeavesTheOpen: a log handler that panics in the middle
// of an update ends the open with its panic, both engines closed and the
// lease released, and the next open serves the store.
func TestLogHandlerPanicLeavesTheOpen(t *testing.T) {
	path := newStore(t)
	h := panicHandler{"bolttable.work.sync_failed"}
	stop := bolttable.SetSyncDir(func(dir string) error {
		if dir == workOf(path) {
			return syscall.EIO
		}
		return nil
	})
	t.Cleanup(stop)
	var handed []*os.File
	restore := bolttable.SetDescriptorHook(func(event string, f *os.File) {
		if event == "handed" {
			handed = append(handed, f)
		}
	})
	t.Cleanup(restore)
	var err error
	v := panicValue(func() { err = rewrite(t, path, slog.New(h)) })
	stop()
	if v != h {
		t.Errorf("the open with a log handler that panics = %v, panic %v; want the handler's panic", err, v)
	}
	if len(handed) != 2 {
		t.Errorf("the open handed the engine %d descriptors, want the old file's and the new one's", len(handed))
	}
	for i, f := range handed {
		if _, serr := f.Stat(); !errors.Is(serr, os.ErrClosed) {
			t.Errorf("descriptor %d answers Stat %v after the panic, want it closed", i, serr)
		}
	}
	closeDB(t, openStore(t, path))
}
