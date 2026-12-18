package bolttable_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
)

func TestRewriteChangesWhatItNames(t *testing.T) {
	rewrite := func(t *testing.T, path string, r seam.Rewriting) error {
		t.Helper()
		lock, err := bolttable.TryLockPath(path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := lock.Release(); err != nil {
				t.Error(err)
			}
		}()
		return seam.Rewrite(lock, r)
	}
	created := func(t *testing.T) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "app.db")
		db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
		return path
	}
	open := func(t *testing.T, path string) error {
		t.Helper()
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		if err == nil {
			closeDB(t, db)
		}
		return err
	}
	t.Run("a layout above the build's", func(t *testing.T) {
		path := created(t)
		if err := rewrite(t, path, seam.Rewriting{Layout: 1}); err != nil {
			t.Fatal(err)
		}
		le, ok := errors.AsType[*bolttable.LayoutError](open(t, path))
		if !ok || le.Stored != bolttable.ServedLayout+1 || le.Served != bolttable.ServedLayout {
			t.Errorf("open = %v, want a *LayoutError storing %d", le, bolttable.ServedLayout+1)
		}
	})
	t.Run("a layout below the build's", func(t *testing.T) {
		path := created(t)
		if err := rewrite(t, path, seam.Rewriting{Layout: -1}); err != nil {
			t.Fatal(err)
		}
		if err := open(t, path); !errors.Is(err, bolttable.ErrFormat) {
			t.Errorf("open = %v, want ErrFormat", err)
		}
	})
	t.Run("a blocked upgrade", func(t *testing.T) {
		path := created(t)
		for range 2 {
			if err := rewrite(t, path, seam.Rewriting{Block: true}); err != nil {
				t.Fatal(err)
			}
			err := open(t, path)
			if !errors.Is(err, bolttable.ErrUpgradeBlocked) || !strings.Contains(err.Error(), "the rebuild") {
				t.Errorf("open = %v, want ErrUpgradeBlocked needing the rebuild", err)
			}
		}
	})
	t.Run("the zero value", func(t *testing.T) {
		path := created(t)
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := rewrite(t, path, seam.Rewriting{}); err != nil {
			t.Fatal(err)
		}
		if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, before) {
			t.Errorf("the zero value changed the file (read error %v)", err)
		}
		if err := open(t, path); err != nil {
			t.Errorf("open = %v, want nil", err)
		}
	})
	t.Run("a store held open", func(t *testing.T) {
		path := created(t)
		lock, err := bolttable.TryLockPath(path)
		if err != nil {
			t.Fatal(err)
		}
		o := storeOptions()
		o.Lock = lock
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
		if err != nil {
			t.Fatal(err)
		}
		err = seam.Rewrite(lock, seam.Rewriting{Layout: 1})
		closeDB(t, db)
		if rerr := lock.Release(); rerr != nil {
			t.Fatal(rerr)
		}
		if !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("Rewrite = %v, want ErrLocked", err)
		}
		if err := open(t, path); err != nil {
			t.Errorf("open after the refused rewrite = %v, want nil", err)
		}
	})
	t.Run("a lease no longer held", func(t *testing.T) {
		path := created(t)
		lock, err := bolttable.TryLockPath(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := lock.Release(); err != nil {
			t.Fatal(err)
		}
		for _, l := range []any{lock, path, (*bolttable.Lock)(nil), &bolttable.Lock{}} {
			if err := seam.Rewrite(l, seam.Rewriting{Layout: 1}); !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("Rewrite(%T) = %v, want ErrMisuse", l, err)
			}
		}
		if err := open(t, path); err != nil {
			t.Errorf("open after the refused rewrites = %v, want nil", err)
		}
	})
	t.Run("a store open read-only", func(t *testing.T) {
		path := created(t)
		db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		err = rewrite(t, path, seam.Rewriting{Layout: 1})
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		if cerr := db.Close(ctx); cerr != nil {
			t.Fatal(cerr)
		}
		if !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("Rewrite = %v beside a read-only open, want ErrLocked", err)
		}
		if err := open(t, path); err != nil {
			t.Errorf("open after the refused rewrite = %v, want nil", err)
		}
	})
	t.Run("a data path that is a link", func(t *testing.T) {
		target := created(t)
		path := filepath.Join(t.TempDir(), "link.db")
		if err := os.Symlink(target, path); err != nil {
			t.Fatal(err)
		}
		fe, ok := errors.AsType[*bolttable.FileError](rewrite(t, path, seam.Rewriting{Layout: 1}))
		if !ok || fe.Check != bolttable.FileData {
			t.Errorf("Rewrite = %v, want a *FileError for the data file", fe)
		}
		if err := open(t, target); err != nil {
			t.Errorf("open of the link's target = %v, want nil", err)
		}
	})
	t.Run("a store put at the path after the lease", func(t *testing.T) {
		dir := t.TempDir()
		parent := filepath.Join(dir, "a")
		if err := os.Mkdir(parent, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(parent, "app.db")
		db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
		lock, err := bolttable.TryLockPath(path)
		if err != nil {
			t.Fatal(err)
		}
		moved := filepath.Join(dir, "b")
		if err := os.Rename(parent, moved); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(parent, 0o700); err != nil {
			t.Fatal(err)
		}
		other, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, other)
		err = seam.Rewrite(lock, seam.Rewriting{Layout: 1})
		if rerr := lock.Release(); rerr != nil {
			t.Fatal(rerr)
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := open(t, path); err != nil {
			t.Errorf("open of the store put at the path = %v, want nil", err)
		}
		if _, ok := errors.AsType[*bolttable.LayoutError](open(t, filepath.Join(moved, "app.db"))); !ok {
			t.Error("open of the leased store = nil error, want a *LayoutError")
		}
	})
	t.Run("an empty file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "empty.db")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := rewrite(t, path, seam.Rewriting{Layout: 1}); !errors.Is(err, bolttable.ErrInvalidFile) {
			t.Errorf("Rewrite = %v, want ErrInvalidFile", err)
		}
		if fi, err := os.Stat(path); err != nil || fi.Size() != 0 {
			t.Errorf("Rewrite wrote the empty file (%v)", err)
		}
	})
	t.Run("a missing file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "absent.db")
		if err := rewrite(t, path, seam.Rewriting{Layout: 1}); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Rewrite = %v, want fs.ErrNotExist", err)
		}
		if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Rewrite left a data file (%v)", err)
		}
	})
	t.Run("a store with no table refuses Block", func(t *testing.T) {
		s, err := bolttable.NewSchema("app")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "app.db")
		db, err := bolttable.Create(t.Context(), path, s, storeOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
		err = rewrite(t, path, seam.Rewriting{Layout: 1, Block: true})
		if !errors.Is(err, bolttable.ErrMisuse) || !strings.Contains(fmt.Sprint(err), "the file stores no table") {
			t.Errorf("Rewrite = %v, want ErrMisuse saying the file stores no table", err)
		}
		db, err = bolttable.Open(t.Context(), path, s, storeOptions())
		if err != nil {
			t.Fatalf("open after the refused rewrite = %v, want nil: the layout rolled back", err)
		}
		closeDB(t, db)
	})
	t.Run("an engine open failing on a short name", func(t *testing.T) {
		// The file's one-letter name, e, occurs in EIO's own words, so a
		// projection that cut the name out of the text would break them.
		dir := t.TempDir()
		path := filepath.Join(dir, "e")
		db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
		restore := bolttable.SetEngineOpen(func(p string, _ os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
			if f, err := o.OpenFile(p, os.O_RDWR, 0); err == nil {
				_ = f.Close() // bbolt closes the file it took when its open fails
			}
			return nil, &fs.PathError{Op: "open", Path: p, Err: syscall.EIO}
		})
		defer restore()
		err = rewrite(t, path, seam.Rewriting{Layout: 1})
		text := fmt.Sprintf("%v %+v %#v", err, err, err)
		if !errors.Is(err, syscall.EIO) || !strings.Contains(text, syscall.EIO.Error()) || strings.Contains(text, dir) {
			t.Errorf("Rewrite = %q, want EIO in its own words naming no path", text)
		}
	})
	t.Run("a layout outside a uint32", func(t *testing.T) {
		path := created(t)
		if err := rewrite(t, path, seam.Rewriting{Layout: -int(bolttable.ServedLayout) - 1}); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("Rewrite = %v, want ErrMisuse", err)
		}
		if err := open(t, path); err != nil {
			t.Errorf("open after the refused rewrite = %v, want nil", err)
		}
	})
}
