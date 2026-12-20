package bolttable_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// metaEvents records the durable-meta step's writes and syncs, and the
// engine's take of the descriptor, in order, until the test ends.
type metaEvents struct {
	events []string
	writes map[int64][]byte
}

func recordMetaStep(t *testing.T, writeErr, syncErr error) *metaEvents {
	t.Helper()
	m := &metaEvents{writes: map[int64][]byte{}}
	t.Cleanup(bolttable.SetMetaWriteHook(func(off int64, b []byte) error {
		m.events = append(m.events, fmt.Sprintf("write %d", off))
		m.writes[off] = bytes.Clone(b)
		return writeErr
	}))
	t.Cleanup(bolttable.SetDataSyncHook(func() error {
		m.events = append(m.events, "sync")
		return syncErr
	}))
	t.Cleanup(bolttable.SetDescriptorHook(func(event string, _ *os.File) {
		if event == "handed" {
			m.events = append(m.events, "handed")
		}
	}))
	return m
}

// pageSizeOf reads the page size the file's first meta records.
func pageSizeOf(b []byte) int64 { return int64(binary.LittleEndian.Uint32(b[16+8:])) }

// wantMetaRefusal requires err to be the durable-meta step's refusal: a
// *FileError with FileData matching ErrCommit and cause.
func wantMetaRefusal(t *testing.T, err, cause error) {
	t.Helper()
	fileErr(t, err, bolttable.FileData, "")
	if !errors.Is(err, bolttable.ErrCommit) || !errors.Is(err, cause) {
		t.Errorf("err = %v, want ErrCommit and %v", err, cause)
	}
	if c, ok := bolttable.OutageClass(err); !ok || c != bolttable.ClassUnwritable {
		t.Errorf("OutageClass = %q, %v, want unwritable", c, ok)
	}
}

func wantBytes(t *testing.T, path string, want []byte) {
	t.Helper()
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
		t.Errorf("%s changed (%v)", path, err)
	}
}

func TestDurableMetaStep(t *testing.T) {
	t.Run("both meta pages written with their validated bytes, then one sync, before the engine", func(t *testing.T) {
		path := newStore(t)
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		ps := pageSizeOf(before)
		m := recordMetaStep(t, nil, nil)
		closeDB(t, openStore(t, path))
		want := []string{"write 0", fmt.Sprintf("write %d", ps), "sync", "handed"}
		if !slices.Equal(m.events, want) {
			t.Errorf("events %v, want %v", m.events, want)
		}
		for off, b := range m.writes {
			if len(b) == 0 || !bytes.Equal(b, before[off:off+int64(len(b))]) {
				t.Errorf("the write at %d holds %d bytes not the file's own", off, len(b))
			}
		}
	})
	for _, c := range []struct {
		name              string
		writeErr, syncErr error
	}{
		{"a failed write", &fs.PathError{Op: "write", Path: "/srv/s3cr3t-tenant/x.db", Err: syscall.EIO}, nil},
		{"a failed sync", nil, os.NewSyscallError("fdatasync /srv/s3cr3t-tenant/x.db", syscall.EIO)},
	} {
		t.Run(c.name+" refuses the open", func(t *testing.T) {
			path := newStore(t)
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			m := recordMetaStep(t, c.writeErr, c.syncErr)
			db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
			closeIfOpen(t, db)
			wantMetaRefusal(t, err, syscall.EIO)
			_, pathErr := errors.AsType[*fs.PathError](err)
			_, sysErr := errors.AsType[*os.SyscallError](err)
			if pathErr || sysErr || strings.Contains(fmt.Sprintf("%v %+v", err, errors.Unwrap(err)), "s3cr3t") {
				t.Errorf("err = %v reaches the failed call's path", err)
			}
			if slices.Contains(m.events, "handed") {
				t.Error("the engine took the descriptor after the step failed")
			}
			wantBytes(t, path, before)
		})
	}
	t.Run("OpenReadOnly and Create write nothing", func(t *testing.T) {
		m := recordMetaStep(t, nil, nil)
		path := newStore(t)
		db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		if slices.ContainsFunc(m.events, func(e string) bool { return e != "handed" }) {
			t.Errorf("events %v, want no write and no sync", m.events)
		}
	})
}

// commitKeys commits one Update per key into the store at path.
func commitKeys(t *testing.T, path string, keys ...string) {
	t.Helper()
	db := openStore(t, path)
	for _, k := range keys {
		if err := returns(t, "the Update", func() error { return db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, k) }) }); err != nil {
			t.Fatal(err)
		}
	}
	closeDB(t, db)
}

// tearMeta changes the txid of the meta page at index i (0 or 1, or the
// newer one for -1) and leaves its checksum as it was.
func tearMeta(t *testing.T, path string, i int) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	ps := pageSizeOf(b)
	txid := func(i int64) int64 { return i*ps + 16 + 48 }
	if i < 0 {
		i = 0
		if binary.LittleEndian.Uint64(b[txid(1):]) > binary.LittleEndian.Uint64(b[txid(0):]) {
			i = 1
		}
	}
	at := txid(int64(i))
	binary.LittleEndian.PutUint64(b[at:], binary.LittleEndian.Uint64(b[at:])+2)
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestTornMetaFallsBack(t *testing.T) {
	t.Run("a torn newer meta serves the earlier commit", func(t *testing.T) {
		path := newStore(t)
		commitKeys(t, path, "a", "b")
		tearMeta(t, path, -1)
		r, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		err = r.View(t.Context(), func(tx *bolttable.ReadTx) error { return earlierCommit(tx) })
		if err != nil {
			t.Errorf("OpenReadOnly: %v", err)
		}
		if err := r.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		db := openStore(t, path)
		if err := db.View(t.Context(), earlierCommit); err != nil {
			t.Errorf("Open: %v", err)
		}
	})
	t.Run("both meta pages torn", func(t *testing.T) {
		path := newStore(t)
		commitKeys(t, path, "a", "b")
		tearMeta(t, path, 0)
		tearMeta(t, path, 1)
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrInvalidFile) {
			t.Errorf("Open = %v, want ErrInvalidFile", err)
		}
		r, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		if r != nil {
			_ = r.Close(closeContext(t))
		}
		if !errors.Is(err, bolttable.ErrInvalidFile) {
			t.Errorf("OpenReadOnly = %v, want ErrInvalidFile", err)
		}
		wantBytes(t, path, before)
	})
}

func earlierCommit(tx *bolttable.ReadTx) error {
	if _, ok := bolttable.TxGet(tx, []byte("a")); !ok {
		return errors.New("the earlier commit's row is missing")
	}
	if _, ok := bolttable.TxGet(tx, []byte("b")); ok {
		return errors.New("the torn commit's row is served")
	}
	return nil
}

// TestSyncFailureOutcomes fails each sync bolttable issues itself, one
// case per sync, and requires the call's typed error with the
// files in one of the row's two states. The engine's own commit and
// growth syncs, and filesafe's, are the crash suite's.
func TestSyncFailureOutcomes(t *testing.T) {
	// failAfter fails the sync of dir once ready reports true, until
	// stop is called.
	failAfter := func(t *testing.T, dir string, ready func() bool) (stop func()) {
		t.Helper()
		syncs := recordSyncs(t)
		stopped := false
		syncs.at = func(d string) {
			delete(syncs.fail, d)
			if d == dir && !stopped && ready() {
				syncs.fail[d] = syscall.EIO
			}
		}
		return func() { stopped = true }
	}
	exists := func(path string) func() bool {
		return func() bool { _, err := os.Lstat(path); return err == nil }
	}
	wantSyncErr := func(t *testing.T, err error, rel string) {
		t.Helper()
		fileErr(t, err, bolttable.FileSync, rel)
		if !errors.Is(err, syscall.EIO) {
			t.Errorf("err = %v, want EIO", err)
		}
	}

	t.Run("a new store's link", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		stop := failAfter(t, filepath.Dir(path), exists(path))
		db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		closeIfOpen(t, db)
		wantSyncErr(t, err, "")
		stop()
		readsDeclarations(t, path)
	})
	t.Run("a copy's link", func(t *testing.T) {
		path := newStore(t)
		rawPut(t, path, "k", "v")
		l := holdLock(t, path, nil)
		failAfter(t, copiesOf(path), func() bool { return true })
		_, err := l.TakeCopy(t.Context(), gen)
		wantSyncErr(t, err, filepath.Join(".x.db.bolttable", "copies"))
		readsKey(t, filepath.Join(copiesOf(path), "old-1-"+gen), "k", "v")
	})
	t.Run("the install mark's link", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		priv := filepath.Dir(copiesOf(path))
		stop := failAfter(t, priv, exists(filepath.Join(priv, "install.mark")))
		wantSyncErr(t, l.MarkInstall([]byte("record")), ".x.db.bolttable")
		stop()
		if rec, ok, err := l.InstallMark(); err != nil || !ok || string(rec) != "record" {
			t.Errorf("InstallMark = %q, %v, %v, want the mark whole", rec, ok, err)
		}
	})
	t.Run("the install mark's removal", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		if err := l.MarkInstall([]byte("record")); err != nil {
			t.Fatal(err)
		}
		priv := filepath.Dir(copiesOf(path))
		mark := filepath.Join(priv, "install.mark")
		stop := failAfter(t, priv, func() bool { return !exists(mark)() })
		wantSyncErr(t, l.ClearInstall(), ".x.db.bolttable")
		stop()
		if _, ok, err := l.InstallMark(); ok || err != nil {
			t.Errorf("InstallMark = %v, %v, want the mark gone", ok, err)
		}
	})
	t.Run("a writable open's private directory", func(t *testing.T) {
		path := newStore(t)
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		stop := failAfter(t, filepath.Dir(path), func() bool { return true })
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, db)
		wantSyncErr(t, err, "")
		wantBytes(t, path, before)
		stop()
		closeDB(t, openStore(t, path))
	})
	t.Run("a writable open's parent at F5", func(t *testing.T) {
		path := newStore(t)
		cleaned := false
		t.Cleanup(bolttable.SetOpenStepHook(func(step string) error {
			cleaned = cleaned || step == "clean-up"
			return nil
		}))
		failAfter(t, filepath.Dir(path), func() bool { return cleaned })
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, db)
		wantSyncErr(t, err, "")
	})
	t.Run("the durable-meta step", func(t *testing.T) {
		path := newStore(t)
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		restore := bolttable.SetDataSyncHook(func() error { return syscall.EIO })
		t.Cleanup(restore)
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		restore()
		closeIfOpen(t, db)
		wantMetaRefusal(t, err, syscall.EIO)
		if !strings.Contains(err.Error(), "the meta pages are not durable") {
			t.Errorf("err = %v, want its text to name the durable-meta step", err)
		}
		wantBytes(t, path, before)
		closeDB(t, openStore(t, path))
	})
	t.Run("a replacement's parent", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		name := stageStore(t, l, "new")
		failAfter(t, filepath.Dir(path), func() bool { return !exists(name)() })
		wantSyncErr(t, l.Install(filepath.Base(name)), "")
		readsKey(t, path, "new", "staged")
	})
}

// readsDeclarations requires the store at path to open with the tests'
// declarations.
func readsDeclarations(t *testing.T, path string) {
	t.Helper()
	db := openStore(t, path)
	s := storeSchema(t)
	want, err := s.Declarations()
	if err != nil {
		t.Fatal(err)
	}
	err = returns(t, "the View", func() error {
		return db.View(t.Context(), func(r *bolttable.ReadTx) error {
			got, err := r.Declarations()
			if err == nil && !slices.Equal(got, want) {
				err = fmt.Errorf("Declarations = %v, want %v", got, want)
			}
			return err
		})
	})
	if err != nil {
		t.Error(err)
	}
	closeDB(t, db)
}
