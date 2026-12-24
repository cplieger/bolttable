package bolttable_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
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
	pd, err := bolttable.OpenPrivateDir(openAnchor(t, dir), base)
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

func TestPrivateDirIsMadeForItsOwner(t *testing.T) {
	path := newStore(t)
	for _, dir := range []string{privateOf(path), workOf(path), copiesOf(path)} {
		if m := mode(t, dir); m.Perm() != 0o700 {
			t.Errorf("%s has mode %v, want 0700", dir, m)
		}
	}
	// One that is there keeps its rights: they are the choice of whoever runs
	// the machine, and never a reason to refuse.
	if err := errors.Join(os.Chmod(privateOf(path), 0o777), os.Chmod(copiesOf(path), 0o755), os.Chmod(path, 0o644)); err != nil {
		t.Fatal(err)
	}
	rec, logger := newRecorder()
	o := storeOptions()
	o.Logger = logger
	db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
	if err != nil {
		t.Fatalf("Open with wide rights = %v", err)
	}
	closeDB(t, db)
	if m := mode(t, copiesOf(path)); m.Perm() != 0o755 {
		t.Errorf("copies/ has mode %v, want it left at 0755", m)
	}
	warned := 0
	for _, r := range rec.all() {
		if r.Message == "bolttable.file.readable_by_all" {
			warned++
		}
	}
	if warned != 1 {
		t.Errorf("%d warnings of a data file every user can read, want one", warned)
	}
}

func TestPrivateDirRefuses(t *testing.T) {
	for _, part := range []string{"", "work", "copies"} {
		for name, plant := range map[string]func(at string) error{
			"a link": func(at string) error { return os.Symlink(t.TempDir(), at) },
			"a file": func(at string) error { return os.WriteFile(at, nil, 0o600) },
		} {
			t.Run(name+" at "+part, func(t *testing.T) {
				path := newStore(t)
				at := filepath.Join(privateOf(path), part)
				if err := errors.Join(os.RemoveAll(at), plant(at)); err != nil {
					t.Fatal(err)
				}
				before := fileBytes(t, path)
				db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
				closeIfOpen(t, db)
				fileErr(t, err, bolttable.FilePrivateDir, filepath.Base(at))
				wantBytes(t, path, before)
			})
		}
	}
}

// TestOpenEmptiesWork: work/ is emptied by a writable open, with links removed
// as links, and nothing else beside the store is touched.
func TestOpenEmptiesWork(t *testing.T) {
	path := newStore(t)
	outside := filepath.Join(t.TempDir(), "outside")
	if err := errors.Join(os.WriteFile(outside, []byte("x"), 0o600), os.Symlink(outside, filepath.Join(workOf(path), "link")),
		os.MkdirAll(filepath.Join(workOf(path), "deep", "er"), 0o700), os.WriteFile(filepath.Join(workOf(path), "next-1"), nil, 0o600)); err != nil {
		t.Fatal(err)
	}
	plant(t, copiesOf(path), "old-1")
	plant(t, privateOf(path), "notes")
	db := openStore(t, path)
	closeDB(t, db)
	if got := names(t, workOf(path)); len(got) != 0 {
		t.Errorf("work/ holds %v", got)
	}
	if !slices.Equal(names(t, copiesOf(path)), []string{"old-1"}) || !slices.Contains(names(t, privateOf(path)), "notes") {
		t.Error("the clean-up took something that is not in work/")
	}
	if _, err := os.Stat(outside); err != nil {
		t.Errorf("a link in work/ was followed: %v", err)
	}
	plant(t, workOf(path), "stuck")
	t.Cleanup(bolttable.SetRemoveWorkEntry(func(string) error { return syscall.EBUSY }))
	db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
	closeIfOpen(t, db)
	fileErr(t, err, bolttable.FileCleanup, "stuck")
	if !errors.Is(err, syscall.EBUSY) {
		t.Errorf("err = %v, want EBUSY", err)
	}
}

// TestNewStoreNeverReplaces: a file somebody else puts at the path while the
// store is built stays, and the open is refused.
func TestNewStoreNeverReplaces(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	t.Cleanup(bolttable.SetPublishHook(func(string) { plant(t, filepath.Dir(path), "x.db") }))
	db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
	closeIfOpen(t, db)
	fileErr(t, err, bolttable.FileData, "x.db")
	if !errors.Is(err, fs.ErrExist) || string(fileBytes(t, path)) != "x.db" {
		t.Errorf("err = %v, want fs.ErrExist and the other file kept", err)
	}
}

// TestSyncFailures: a folder that cannot be synced refuses the open, and what
// is at the path is the whole old or the whole new file.
func TestSyncFailures(t *testing.T) {
	for _, dir := range []string{"copies", ""} {
		t.Run("syncing "+dir, func(t *testing.T) {
			path := newStore(t)
			at := filepath.Dir(path)
			if dir != "" {
				at = copiesOf(path)
			}
			armed := false
			t.Cleanup(bolttable.SetPublishHook(func(string) { armed = true }))
			t.Cleanup(bolttable.SetSyncDir(func(d string) error {
				if armed && d == at {
					return syscall.EIO
				}
				return nil
			}))
			err := rewrite(t, path, nil)
			fileErr(t, err, bolttable.FileSync, filepath.Base(at))
			if !errors.Is(err, syscall.EIO) {
				t.Errorf("err = %v, want EIO", err)
			}
			armed = false
			bolttable.SetPublishHook(nil)
			closeDB(t, openStore(t, path))
		})
	}
}
