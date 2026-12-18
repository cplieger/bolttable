package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	gofilesafe "github.com/cplieger/go/filesafe"
)

func openAnchor(t *testing.T, dir string) *os.Root {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root
}

func openPrivateDir(t *testing.T, dir, base string) *bolttable.PrivateDir {
	t.Helper()
	pd, err := bolttable.OpenPrivateDir(openAnchor(t, dir), base, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := pd.Close(); err != nil {
			t.Error(err)
		}
	})
	return pd
}

// syncLog records every directory sync until the test ends; fail makes the
// sync of that directory answer an error.
type syncLog struct {
	mu   sync.Mutex
	dirs []string
	fail map[string]error
	at   func(dir string)
}

func recordSyncs(t *testing.T) *syncLog {
	t.Helper()
	s := &syncLog{fail: map[string]error{}}
	restore := bolttable.SetSyncDir(func(dir string) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.dirs = append(s.dirs, dir)
		if s.at != nil {
			s.at(dir)
		}
		return s.fail[dir]
	})
	t.Cleanup(restore)
	return s
}

func (s *syncLog) synced() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.dirs)
}

func mode(t *testing.T, path string) os.FileMode {
	t.Helper()
	fi, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode()
}

func TestPrivateDirRules(t *testing.T) {
	t.Run("created 0700 through filesafe's ensure, which syncs each parent", func(t *testing.T) {
		dir := t.TempDir()
		var ensured []string
		t.Cleanup(bolttable.SetEnsurePrivateDir(func(root *os.Root, name string, opts ...gofilesafe.PrivateDirOption) (gofilesafe.PrivateDirResult, error) {
			ensured = append(ensured, name)
			return gofilesafe.EnsurePrivateDirInRoot(root, name, opts...)
		}))
		openPrivateDir(t, dir, "x.db")
		private := filepath.Join(dir, ".x.db.bolttable")
		for _, p := range []string{private, filepath.Join(private, "work"), filepath.Join(private, "copies")} {
			if m := mode(t, p); m != os.ModeDir|0o700 {
				t.Errorf("%s mode %v, want drwx------", p, m)
			}
		}
		if want := []string{".x.db.bolttable", "work", "copies"}; !slices.Equal(ensured, want) {
			t.Errorf("ensured %q, want %q", ensured, want)
		}
		openPrivateDir(t, dir, "x.db")
	})

	refusals := []struct {
		name  string
		root  bool
		plant func(t *testing.T, private string)
	}{
		{"a symlink", false, func(t *testing.T, private string) {
			if err := os.Symlink(t.TempDir(), private); err != nil {
				t.Fatal(err)
			}
		}},
		{"a file", false, func(t *testing.T, private string) {
			if err := os.WriteFile(private, nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{"copies a symlink", false, func(t *testing.T, private string) {
			if err := os.Mkdir(private, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(t.TempDir(), filepath.Join(private, "copies")); err != nil {
				t.Fatal(err)
			}
		}},
		{"owned by another user", true, func(t *testing.T, private string) {
			if err := os.Mkdir(private, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Chown(private, 65534, 65534); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, c := range refusals {
		t.Run("refuses "+c.name, func(t *testing.T) {
			if c.root && os.Geteuid() != 0 {
				t.Skip("runs as root; the symlink arm is its unprivileged witness")
			}
			dir := t.TempDir()
			private := filepath.Join(dir, ".x.db.bolttable")
			c.plant(t, private)
			before := snapshot(t, dir)
			_, err := bolttable.OpenPrivateDir(openAnchor(t, dir), "x.db", slog.New(slog.DiscardHandler))
			var fe *bolttable.FileError
			if !errors.As(err, &fe) || fe.Check != bolttable.FilePrivateDir {
				t.Errorf("err = %v, want a FilePrivateDir *FileError", err)
			}
			sameTree(t, dir, before)
			l, err := bolttable.TryLockPath(filepath.Join(dir, "x.db"))
			if err != nil {
				t.Fatal(err)
			}
			if err := l.Release(); err != nil {
				t.Fatal(err)
			}
			before = snapshot(t, dir)
			for _, e := range openSteps[:2] {
				err := e.open(t, filepath.Join(dir, "x.db"))
				if fe, ok := errors.AsType[*bolttable.FileError](err); !ok || fe.Check != bolttable.FilePrivateDir {
					t.Errorf("%s = %v, want a FilePrivateDir *FileError", e.name, err)
				}
			}
			sameTree(t, dir, before)
		})
	}

	t.Run("a parent the ensure could not sync refuses with FileSync", func(t *testing.T) {
		t.Cleanup(bolttable.SetEnsurePrivateDir(func(root *os.Root, name string, opts ...gofilesafe.PrivateDirOption) (gofilesafe.PrivateDirResult, error) {
			if name == "work" {
				return gofilesafe.PrivateDirResult{}, fmt.Errorf("%w: %w", gofilesafe.ErrParentNotSynced, syscall.EIO)
			}
			return gofilesafe.EnsurePrivateDirInRoot(root, name, opts...)
		}))
		_, err := bolttable.OpenPrivateDir(openAnchor(t, t.TempDir()), "x.db", slog.New(slog.DiscardHandler))
		fe, ok := errors.AsType[*bolttable.FileError](err)
		if !ok || fe.Check != bolttable.FileSync || fe.Path() != ".x.db.bolttable" || !errors.Is(err, syscall.EIO) {
			t.Errorf("err = %v, want a FileSync *FileError naming .x.db.bolttable and wrapping EIO", err)
		}
	})
}

func TestCleanupKeepsRecords(t *testing.T) {
	t.Run("the clean-up", func(t *testing.T) { cleanupKeepsRecords(t, false) })
	t.Run("a writable open", func(t *testing.T) { cleanupKeepsRecords(t, true) })
}

// cleanupKeepsRecords plants entries in a private directory and runs the
// clean-up on it, itself or through a writable Open of a store.
func cleanupKeepsRecords(t *testing.T, viaOpen bool) {
	dir := t.TempDir()
	if viaOpen {
		db, err := bolttable.Create(t.Context(), filepath.Join(dir, "x.db"), storeSchema(t), storeOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
	}
	pd := openPrivateDir(t, dir, "x.db")
	clean := func(l *slog.Logger) error {
		if !viaOpen {
			return pd.Clean(l)
		}
		o := storeOptions()
		o.Logger = l
		db, err := bolttable.Open(t.Context(), filepath.Join(dir, "x.db"), storeSchema(t), o)
		if err == nil {
			closeDB(t, db)
		}
		return err
	}
	private := filepath.Join(dir, ".x.db.bolttable")
	work := filepath.Join(private, "work")
	outside := filepath.Join(dir, "outside")
	if err := os.WriteFile(outside, []byte("kept"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"new-0123456789abcdef", "anything.tmp", "old-1"} {
		if err := os.WriteFile(filepath.Join(work, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(work, "tree", "deeper"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(work, "tree", "deeper", "f"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(work, "fifo"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(work, "link")); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(24 * time.Hour)
	var temps []string
	for _, d := range []string{private, filepath.Join(private, "copies")} {
		for range 2 {
			p := filepath.Join(d, gofilesafe.TempName())
			if err := os.WriteFile(p, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			temps = append(temps, p)
		}
		if err := os.Chtimes(temps[len(temps)-1], future, future); err != nil {
			t.Fatal(err)
		}
	}
	nonRegularTemp := filepath.Join(private, gofilesafe.TempName())
	if err := os.Mkdir(nonRegularTemp, 0o700); err != nil {
		t.Fatal(err)
	}
	kept := map[string]string{
		filepath.Join(private, "copies", "old-1"): "copy",
		filepath.Join(private, "notes"):           "unknown",
	}
	if !viaOpen {
		// A standing mark refuses a writable open, so only the
		// clean-up itself runs beside one.
		kept[filepath.Join(private, "install.mark")] = "mark"
		kept[filepath.Join(dir, "x.db")] = "rows"
	}
	for p, b := range kept {
		if err := os.WriteFile(p, []byte(b), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	workBefore, err := os.Stat(work)
	if err != nil {
		t.Fatal(err)
	}

	rec, logger := newRecorder()
	if err := clean(logger); err != nil {
		t.Fatal(err)
	}

	if entries, err := os.ReadDir(work); err != nil || len(entries) != 0 {
		t.Errorf("work/ holds %v (%v), want nothing", entries, err)
	}
	if workAfter, err := os.Stat(work); err != nil || !os.SameFile(workBefore, workAfter) {
		t.Errorf("work/ is not the directory the open proved (%v)", err)
	}
	if b, err := os.ReadFile(outside); err != nil || string(b) != "kept" {
		t.Errorf("the symlink's target holds %q (%v)", b, err)
	}
	for _, p := range temps {
		if _, err := os.Lstat(p); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("filesafe temporary %s kept (%v)", p, err)
		}
	}
	for p, want := range kept {
		if b, err := os.ReadFile(p); err != nil || string(b) != want {
			t.Errorf("%s holds %q (%v), want %q", p, b, err, want)
		}
	}
	if m := mode(t, nonRegularTemp); !m.IsDir() {
		t.Errorf("the non-regular temporary is now %v", m)
	}
	records := rec.all()
	if len(records) != 1 || records[0].Message != "bolttable.entry.left" || records[0].Level != slog.LevelWarn {
		t.Fatalf("records %v, want one bolttable.entry.left warning", records)
	}
	if code := attrs(records[0])["code"]; code.String() != "directory" {
		t.Errorf("code = %q, want directory", code)
	}

	t.Run("an entry that cannot be removed refuses with FileCleanup", func(t *testing.T) {
		if err := os.WriteFile(filepath.Join(work, "stuck"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		restore := bolttable.SetRemoveWorkEntry(func(string) error { return syscall.EBUSY })
		defer restore()
		err := clean(slog.New(slog.DiscardHandler))
		var fe *bolttable.FileError
		if !errors.As(err, &fe) || fe.Check != bolttable.FileCleanup || !errors.Is(err, syscall.EBUSY) {
			t.Errorf("err = %v, want a FileCleanup *FileError wrapping EBUSY", err)
		}
	})
}

func init() {
	childActions["create-killed-after-link"] = func(path string) error {
		bolttable.SetOpenStepHook(func(step string) error {
			if step == "link" {
				os.Exit(3)
			}
			return nil
		})
		s, err := newStoreSchema()
		if err == nil {
			_, err = bolttable.Create(context.Background(), path, s, storeOptions(), nil)
		}
		return err
	}
}

func TestDataFileLinkedOnce(t *testing.T) {
	t.Run("a crash between the link and the unlink", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		cmd := exec.Command(os.Args[0])
		cmd.Env = append(os.Environ(), childEnv+"=create-killed-after-link", childEnv+"_PATH="+path)
		if out, err := cmd.CombinedOutput(); cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 3 {
			t.Fatalf("the child ended %v: %s", err, out)
		}
		var st syscall.Stat_t
		if err := syscall.Stat(path, &st); err != nil || st.Nlink != 2 {
			t.Fatalf("after the crash the data file has %d links (%v), want 2", st.Nlink, err)
		}
		waitForDeadHolder(t, path)
		wantBirthRecords(t, path)
		if err := syscall.Stat(path, &st); err != nil || st.Nlink != 1 {
			t.Errorf("after the next open the data file has %d links (%v), want 1", st.Nlink, err)
		}
	})
	dir := t.TempDir()
	pd := openPrivateDir(t, dir, "x.db")
	data := filepath.Join(dir, "x.db")
	if err := os.WriteFile(data, []byte("rows"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(data, filepath.Join(dir, ".x.db.bolttable", "work", bolttable.FreshWorkName("new"))); err != nil {
		t.Fatal(err)
	}
	if err := pd.Clean(slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	var st syscall.Stat_t
	if err := syscall.Stat(data, &st); err != nil {
		t.Fatal(err)
	}
	if st.Nlink != 1 {
		t.Errorf("the data file has %d links, want 1", st.Nlink)
	}
	if b, err := os.ReadFile(data); err != nil || string(b) != "rows" {
		t.Errorf("the data file holds %q (%v)", b, err)
	}
}

// waitForDeadHolder waits, up to 10 s, until no process holds the engine
// lock on path. A killed process's lock goes when its file's last
// reference does, and its mapping holds one until every other reader of
// its address space (a /proc reader) lets go, which can outlast its exit.
func waitForDeadHolder(t *testing.T, path string) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the killed child's engine lock is still held after 10 s: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// staged writes a work/ file of kind holding b and answers its name.
func staged(t *testing.T, pd *bolttable.PrivateDir, kind, b string) string {
	t.Helper()
	name := bolttable.FreshWorkName(kind)
	if err := pd.Work.WriteFile(name, []byte(b), 0o600); err != nil {
		t.Fatal(err)
	}
	return name
}

func TestPublishNeverReplaces(t *testing.T) {
	type target struct {
		root     func(pd *bolttable.PrivateDir, anchor *os.Root) *os.Root
		from     func(name string) string
		to       string
		dir      func(pd *bolttable.PrivateDir, anchor *os.Root) *os.Root
		final    func(dir string) string
		syncPath func(dir string) string
		named    string // the *FileError's path of the published name
	}
	targets := map[string]target{
		"a new store in the parent": {
			root:     func(_ *bolttable.PrivateDir, a *os.Root) *os.Root { return a },
			from:     func(n string) string { return filepath.Join(".x.db.bolttable", "work", n) },
			to:       "x.db",
			dir:      func(_ *bolttable.PrivateDir, a *os.Root) *os.Root { return a },
			final:    func(d string) string { return filepath.Join(d, "x.db") },
			syncPath: func(d string) string { return d },
			named:    "",
		},
		"a copy in copies/": {
			root:     func(pd *bolttable.PrivateDir, _ *os.Root) *os.Root { return pd.Root },
			from:     func(n string) string { return filepath.Join("work", n) },
			to:       filepath.Join("copies", "old-1"),
			dir:      func(pd *bolttable.PrivateDir, _ *os.Root) *os.Root { return pd.Copies },
			final:    func(d string) string { return filepath.Join(d, ".x.db.bolttable", "copies", "old-1") },
			syncPath: func(d string) string { return filepath.Join(d, ".x.db.bolttable", "copies") },
			named:    filepath.Join(".x.db.bolttable", "copies", "old-1"),
		},
	}
	for name, tg := range targets {
		t.Run(name+" is linked, synced and unlinked", func(t *testing.T) {
			dir := t.TempDir()
			pd := openPrivateDir(t, dir, "x.db")
			anchor := openAnchor(t, dir)
			work := staged(t, pd, "new", "bytes")
			syncs := recordSyncs(t)
			syncs.at = func(d string) {
				if d != tg.syncPath(dir) {
					return
				}
				if b, err := os.ReadFile(tg.final(dir)); err != nil || string(b) != "bytes" {
					t.Errorf("synced %s before the name held the bytes (%q, %v)", d, b, err)
				}
			}
			if err := bolttable.PublishNew(tg.root(pd, anchor), tg.from(work), tg.to, tg.dir(pd, anchor), pd.Work, slog.New(slog.DiscardHandler)); err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(syncs.synced(), tg.syncPath(dir)) {
				t.Errorf("syncs %v lack %s", syncs.synced(), tg.syncPath(dir))
			}
			if m := mode(t, tg.final(dir)); m != 0o600 {
				t.Errorf("published mode %v, want 0600", m)
			}
			if _, err := pd.Work.Lstat(work); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("the work/ name stayed (%v)", err)
			}
		})

		t.Run(name+" refuses a name another actor created", func(t *testing.T) {
			dir := t.TempDir()
			pd := openPrivateDir(t, dir, "x.db")
			anchor := openAnchor(t, dir)
			work := staged(t, pd, "new", "bytes")
			restore := bolttable.SetPublishHook(func(string) { startChild(t, "create", tg.final(dir)) })
			defer restore()
			err := bolttable.PublishNew(tg.root(pd, anchor), tg.from(work), tg.to, tg.dir(pd, anchor), pd.Work, slog.New(slog.DiscardHandler))
			fileErr(t, err, bolttable.FileData, tg.named)
			if !errors.Is(err, fs.ErrExist) {
				t.Errorf("err = %v, want fs.ErrExist", err)
			}
			if b, err := os.ReadFile(tg.final(dir)); err != nil || string(b) != foreign {
				t.Errorf("the other actor's file holds %q (%v)", b, err)
			}
			if err := pd.Clean(slog.New(slog.DiscardHandler)); err != nil {
				t.Fatal(err)
			}
			if entries, err := os.ReadDir(filepath.Join(dir, ".x.db.bolttable", "work")); err != nil || len(entries) != 0 {
				t.Errorf("the next clean-up left %v (%v)", entries, err)
			}
		})
	}

	t.Run("Create refuses a data name another actor created", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "x.db")
		restore := bolttable.SetPublishHook(func(string) { startChild(t, "create", path) })
		t.Cleanup(restore)
		db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		restore()
		closeIfOpen(t, db)
		fileErr(t, err, bolttable.FileData, "")
		if !errors.Is(err, fs.ErrExist) {
			t.Errorf("err = %v, want fs.ErrExist", err)
		}
		if b, err := os.ReadFile(path); err != nil || string(b) != foreign {
			t.Errorf("the other actor's file holds %q (%v)", b, err)
		}
		if w := workEntries(t, path); len(w) != 1 {
			t.Errorf("work/ holds %v, want the new store left for the next open", w)
		}
		db, err = bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrInvalidFile) {
			t.Errorf("Open of the other actor's file = %v, want ErrInvalidFile", err)
		}
	})
}

func TestReplaceSyncsBothDirectories(t *testing.T) {
	setup := func(t *testing.T) (dir string, pd *bolttable.PrivateDir, anchor *os.Root, from string) {
		t.Helper()
		dir = t.TempDir()
		pd = openPrivateDir(t, dir, "x.db")
		anchor = openAnchor(t, dir)
		if err := os.WriteFile(filepath.Join(dir, "x.db"), []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		return dir, pd, anchor, filepath.Join(".x.db.bolttable", "work", staged(t, pd, "compact", "new"))
	}
	holdsNew := func(t *testing.T, dir string) {
		t.Helper()
		if b, err := os.ReadFile(filepath.Join(dir, "x.db")); err != nil || string(b) != "new" {
			t.Errorf("the data path holds %q (%v), want the new file", b, err)
		}
	}

	t.Run("both directories synced after the rename", func(t *testing.T) {
		dir, pd, anchor, from := setup(t)
		syncs := recordSyncs(t)
		syncs.at = func(string) { holdsNew(t, dir) }
		rec, logger := newRecorder()
		if err := bolttable.PublishReplace(anchor, from, "x.db", pd.Work, logger); err != nil {
			t.Fatal(err)
		}
		work := filepath.Join(dir, ".x.db.bolttable", "work")
		if got := syncs.synced(); !slices.Equal(got, []string{dir, work}) {
			t.Errorf("syncs %v, want the parent then work/", got)
		}
		if r := rec.all(); len(r) != 0 {
			t.Errorf("logged %v", r)
		}
	})

	t.Run("a failed parent sync answers FileSync after the rename", func(t *testing.T) {
		dir, pd, anchor, from := setup(t)
		syncs := recordSyncs(t)
		syncs.fail[dir] = syscall.EIO
		err := bolttable.PublishReplace(anchor, from, "x.db", pd.Work, slog.New(slog.DiscardHandler))
		fileErr(t, err, bolttable.FileSync, "")
		if !errors.Is(err, syscall.EIO) {
			t.Errorf("err = %v, want EIO", err)
		}
		holdsNew(t, dir)
	})

	t.Run("a failed work sync is logged and refuses nothing", func(t *testing.T) {
		dir, pd, anchor, from := setup(t)
		syncs := recordSyncs(t)
		syncs.fail[filepath.Join(dir, ".x.db.bolttable", "work")] = syscall.EIO
		rec, logger := newRecorder()
		if err := bolttable.PublishReplace(anchor, from, "x.db", pd.Work, logger); err != nil {
			t.Fatal(err)
		}
		holdsNew(t, dir)
		r := rec.all()
		if len(r) != 1 || r[0].Message != "bolttable.work.sync_failed" || r[0].Level != slog.LevelWarn {
			t.Fatalf("records %v, want one bolttable.work.sync_failed warning", r)
		}
		if et := attrs(r[0])["error_type"]; et.String() != "FileError" {
			t.Errorf("error_type = %q, want FileError", et)
		}
	})

	t.Run("a failed rename answers FileReplace", func(t *testing.T) {
		dir, pd, anchor, _ := setup(t)
		err := bolttable.PublishReplace(anchor, filepath.Join(".x.db.bolttable", "work", "absent"), "x.db", pd.Work, slog.New(slog.DiscardHandler))
		fileErr(t, err, bolttable.FileReplace, "")
		if b, err := os.ReadFile(filepath.Join(dir, "x.db")); err != nil || string(b) != "old" {
			t.Errorf("the data path holds %q (%v), want the old file", b, err)
		}
	})
}

func init() {
	storedBytesCases = append(storedBytesCases,
		storedBytesCase{"the clean-up's left entry line", func(t *testing.T, marker string, logger *slog.Logger) error {
			dir := filepath.Join(t.TempDir(), marker)
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			pd := openPrivateDir(t, dir, marker+".db")
			if err := pd.Root.Mkdir(gofilesafe.TempName(), 0o700); err != nil {
				t.Fatal(err)
			}
			err := pd.Clean(logger)
			if err != nil {
				t.Fatal(err)
			}
			return nil
		}},
		storedBytesCase{"the work/ sync failure line", func(t *testing.T, marker string, logger *slog.Logger) error {
			dir := filepath.Join(t.TempDir(), marker)
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			pd := openPrivateDir(t, dir, "x.db")
			if err := os.WriteFile(filepath.Join(dir, "x.db"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			from := filepath.Join(".x.db.bolttable", "work", staged(t, pd, "compact", "new"))
			syncs := recordSyncs(t)
			syncs.fail[filepath.Join(dir, ".x.db.bolttable", "work")] = errors.New("sync of " + marker + " failed")
			return bolttable.PublishReplace(openAnchor(t, dir), from, "x.db", pd.Work, logger)
		}},
	)
}

func TestPublicationFaultSkipsSyncs(t *testing.T) {
	publishAll := func(t *testing.T) {
		t.Helper()
		dir := t.TempDir()
		pd := openPrivateDir(t, dir, "x.db")
		anchor := openAnchor(t, dir)
		from := filepath.Join(".x.db.bolttable", "work", staged(t, pd, "new", "bytes"))
		if err := bolttable.PublishNew(anchor, from, "x.db", anchor, pd.Work, slog.New(slog.DiscardHandler)); err != nil {
			t.Fatal(err)
		}
		from = filepath.Join(".x.db.bolttable", "work", staged(t, pd, "compact", "new"))
		if err := bolttable.PublishReplace(anchor, from, "x.db", pd.Work, slog.New(slog.DiscardHandler)); err != nil {
			t.Fatal(err)
		}
	}

	syncs := recordSyncs(t)
	restore := bolttabletest.SkipPublicationSyncs()
	t.Cleanup(restore)
	publishAll(t)
	restore()
	if got := syncs.synced(); len(got) != 0 {
		t.Errorf("under the fault both publications synced %v", got)
	}
	publishAll(t)
	if got := len(syncs.synced()); got != 3 {
		t.Errorf("after restore %d syncs, want 3: the new name's parent, the replaced name's parent and work/ (filesafe syncs each private folder's parent at the open)", got)
	}
}

// TestSwappedLeafKeepsItsTarget swaps work/ for a symlink to copies/
// between its proof and its open: the clean-up refuses, and copies/ keeps
// its copy.
func TestSwappedLeafKeepsItsTarget(t *testing.T) {
	path := newStore(t)
	lock := holdLock(t, path)
	kept := takeCopy(t, lock, gen)
	private := privateOf(path)
	work := filepath.Join(filepath.Base(private), "work")
	t.Cleanup(bolttable.SetDirOpenHook(func(rel string) {
		if rel != work {
			return
		}
		if err := os.Rename(filepath.Join(private, "work"), filepath.Join(private, "moved")); err != nil {
			t.Error(err)
		}
		if err := os.Symlink("copies", filepath.Join(private, "work")); err != nil {
			t.Error(err)
		}
	}))
	err := lock.ClearWork()
	if fe, ok := errors.AsType[*bolttable.FileError](err); !ok || fe.Check != bolttable.FilePrivateDir || !errors.Is(err, gofilesafe.ErrRaced) {
		t.Errorf("ClearWork = %v, want a FilePrivateDir refusal of the swapped work/", err)
	}
	if _, err := os.Stat(kept.Path); err != nil {
		t.Errorf("the copy: %v, want it kept", err)
	}
}
