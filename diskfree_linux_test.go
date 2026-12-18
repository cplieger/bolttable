package bolttable_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	"golang.org/x/sys/unix"
)

// freeFault is a Faults.Free that answers n, or err when it is set, and
// records the directories it was asked with.
type freeFault struct {
	err  error
	dirs []string
	n    int64
	mu   sync.Mutex
}

func (f *freeFault) free(dir string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dirs = append(f.dirs, dir)
	return f.n, f.err
}

func (f *freeFault) asked() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.dirs...)
}

func TestDiskFreeReadsFilesystem(t *testing.T) {
	t.Run("Faults.Free answers", func(t *testing.T) {
		ff := &freeFault{n: 12345}
		f := fixtureWith(t, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Free: ff.free}))
		n, err := f.db.DiskFree()
		if err != nil || n != 12345 {
			t.Errorf("DiskFree = %d, %v, want 12345, nil", n, err)
		}
		if got := ff.asked(); len(got) != 1 || got[0] != filepath.Dir(f.path) {
			t.Errorf("Free was asked with %q, want once with the data file's directory %q", got, filepath.Dir(f.path))
		}
	})
	t.Run("Faults.Free's error", func(t *testing.T) {
		cause := errors.New("statfs refused")
		f := fixtureWith(t, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Free: (&freeFault{err: cause}).free}))
		_, err := f.db.DiskFree()
		if !errors.Is(err, cause) || strings.Contains(err.Error(), filepath.Dir(f.path)) {
			t.Errorf("DiskFree with a failing Free = %v, want its error wrapped without %s", err, filepath.Dir(f.path))
		}
	})
	t.Run("the filesystem", func(t *testing.T) {
		f := newFixture(t)
		asked, restore := bolttable.CountFreeSpace()
		t.Cleanup(restore)
		n, err := f.db.DiskFree()
		restore()
		if err != nil || n <= 0 {
			t.Errorf("DiskFree = %d, %v, want above 0 on the test's directory", n, err)
		}
		if got := asked(); len(got) != 1 || got[0] != filepath.Dir(f.path) {
			t.Errorf("the free-space call was asked with %q, want once with %q", got, filepath.Dir(f.path))
		}
		closeDB(t, f.db)
		if _, err := f.db.DiskFree(); !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("DiskFree after Close = %v, want ErrClosed", err)
		}
	})
	t.Run("ReadDB", func(t *testing.T) {
		f := newFixture(t)
		closeDB(t, f.db)
		rdb := openFixtureReadOnly(t, f.path)
		ff := &freeFault{n: 777}
		t.Cleanup(bolttable.SetFreeSpace(ff.free))
		n, err := rdb.DiskFree()
		if err != nil || n != 777 {
			t.Errorf("ReadDB.DiskFree = %d, %v, want the free-space call's 777, nil", n, err)
		}
		if got := ff.asked(); len(got) != 1 || got[0] != filepath.Dir(f.path) {
			t.Errorf("the free-space call was asked with %q, want once with %q", got, filepath.Dir(f.path))
		}
		if err := rdb.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		if _, err := rdb.DiskFree(); !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("ReadDB.DiskFree after Close = %v, want ErrClosed", err)
		}
	})
	t.Run("Live", func(t *testing.T) {
		path, s, _ := liveStore(t)
		ff := &freeFault{n: 4242}
		l := newLive(t, path, s, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Free: ff.free}))
		if _, err := l.DiskFree(); !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("Live.DiskFree before Open = %v, want the closed-handle error", err)
		}
		if err := l.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		if n, err := l.DiskFree(); err != nil || n != 4242 {
			t.Errorf("Live.DiskFree = %d, %v, want 4242, nil", n, err)
		}
		held, done := make(chan struct{}), make(chan struct{})
		viewEnded := make(chan error, 1)
		go func() {
			viewEnded <- l.View(t.Context(), func(*bolttable.ReadTx) error {
				close(held)
				<-done
				return nil
			})
		}()
		<-held
		closing := make(chan error, 1)
		go func() { closing <- l.Reopen(closeContext(t)) }()
		for deadline := time.Now().Add(5 * time.Second); !errors.Is(l.View(t.Context(), viewNothing), bolttable.ErrClosed); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the Reopen never closed admission")
			}
		}
		if n, err := l.DiskFree(); err != nil || n != 4242 {
			t.Errorf("Live.DiskFree while a Reopen drains the open = %d, %v, want 4242, nil", n, err)
		}
		close(done)
		if err := <-viewEnded; err != nil {
			t.Fatal(err)
		}
		if err := <-closing; err != nil {
			t.Fatal(err)
		}
		pinned, release, err := l.Pin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		release()
		if _, err := pinned.DiskFree(); !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("DiskFree of a released pinned DB = %v, want ErrClosed", err)
		}
		if err := l.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		if _, err := l.DiskFree(); !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("Live.DiskFree after Close = %v, want the closed-handle error", err)
		}
	})
}

func TestFilesystemAtReadsFilesystem(t *testing.T) {
	openDir := func(t *testing.T, dir string) *os.File {
		t.Helper()
		d, err := os.OpenFile(dir, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = d.Close() })
		return d
	}
	t.Run("Free is the free-space call's", func(t *testing.T) {
		dir := t.TempDir()
		d := openDir(t, dir)
		var fs bolttable.Filesystem
		var want int64
		for range 5 { // a busy filesystem may move between the two reads
			var err error
			if fs, err = bolttable.FilesystemAt(d); err != nil {
				t.Fatal(err)
			}
			if want, err = bolttable.FreeSpaceOf(dir); err != nil {
				t.Fatal(err)
			}
			if fs.Free == want {
				break
			}
		}
		if fs.Free != want || want <= 0 {
			t.Errorf("FilesystemAt's Free = %d, want the free-space call's %d, above 0", fs.Free, want)
		}
	})
	t.Run("tmpfs", func(t *testing.T) {
		var st unix.Statfs_t
		if err := unix.Statfs("/dev/shm", &st); err != nil || uint32(st.Type) != unix.TMPFS_MAGIC {
			t.Skipf("/dev/shm is not a tmpfs here (%v)", err)
		}
		dir, err := os.MkdirTemp("/dev/shm", "bolttable-fs-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		fs, err := bolttable.FilesystemAt(openDir(t, dir))
		if err != nil || fs.Type != "tmpfs" || !fs.Enforced {
			t.Errorf("FilesystemAt of a tmpfs directory = %+v, %v, want Type tmpfs and Enforced", fs, err)
		}
	})
	t.Run("the type table", func(t *testing.T) {
		d := openDir(t, t.TempDir())
		for _, c := range []struct {
			name     string
			magic    int64
			enforced bool
		}{
			{"ext4", 0xef53, true},
			{"xfs", 0x58465342, true},
			{"btrfs", 0x9123683e, true},
			{"zfs", 0x2fc12fc1, true},
			{"f2fs", 0xf2f52010, true},
			{"tmpfs", 0x01021994, true},
			{"nfs", 0x6969, false},
			{"smb", 0x517b, false},
			{"smb", 0xfe534d42, false},
			{"cifs", 0xff534d42, false},
			{"fuse", 0x65735546, false},
			{"unknown", 0x12345678, false},
		} {
			restore := bolttable.SetFstatfs(func(_ int, st *unix.Statfs_t) error {
				*st = unix.Statfs_t{Type: c.magic, Bsize: 4096, Bavail: 3}
				return nil
			})
			t.Cleanup(restore)
			fs, err := bolttable.FilesystemAt(d)
			restore()
			if err != nil || fs != (bolttable.Filesystem{Free: 3 * 4096, Type: c.name, Enforced: c.enforced}) {
				t.Errorf("FilesystemAt of magic %#x = %+v, %v, want Type %s, Enforced %t, Free 12288", c.magic, fs, err, c.name, c.enforced)
			}
		}
	})
	t.Run("the call's error", func(t *testing.T) {
		dir := t.TempDir()
		d := openDir(t, dir)
		t.Cleanup(bolttable.SetFstatfs(func(int, *unix.Statfs_t) error {
			return &os.PathError{Op: "fstatfs", Path: dir, Err: unix.EIO}
		}))
		_, err := bolttable.FilesystemAt(d)
		if _, ok := errors.AsType[*os.PathError](err); ok || !errors.Is(err, unix.EIO) || strings.Contains(err.Error(), dir) {
			t.Errorf("FilesystemAt with a failing fstatfs = %v, want EIO wrapped without %s", err, dir)
		}
	})
	t.Run("not a directory", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		file, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		if _, err := bolttable.FilesystemAt(file); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("FilesystemAt of a regular file = %v, want ErrMisuse", err)
		}
		if _, err := bolttable.FilesystemAt(nil); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("FilesystemAt(nil) = %v, want ErrMisuse", err)
		}
	})
}
