package snapshot

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/filesafe"
	"github.com/cplieger/go/sealed/v2"
)

// sealedProduct makes c's product part declare the sealed table
// app.secrets, with its re-seal hook.
func sealedProduct(t *testing.T, c *OfflineConfig) {
	t.Helper()
	c.Product.Schema = testSchema(t, "product", table{ns: "app", name: "items"}, table{ns: "app", name: "secrets", sealed: true})
	c.Product.Reseal = map[string]func(*bolttable.DB) sealed.ResealHook{"app.secrets": noReseal}
}

func TestOpenOfflineChecksConfig(t *testing.T) {
	refusals := []struct {
		name   string
		field  string // what the error names
		change func(t *testing.T, c *OfflineConfig)
	}{
		{"an empty product path", "Product.Path", func(_ *testing.T, c *OfflineConfig) { c.Product.Path = "" }},
		{"a relative accounts path", "Accounts.Path", func(_ *testing.T, c *OfflineConfig) { c.Accounts.Path = "a/accounts.db" }},
		{"two parts at one path", "Product.Path", func(_ *testing.T, c *OfflineConfig) { c.Product.Path = c.Accounts.Path }},
		{"a nil schema", "Product.Schema", func(_ *testing.T, c *OfflineConfig) { c.Product.Schema = nil }},
		{"a nil restore hook", "Accounts.Restore", func(_ *testing.T, c *OfflineConfig) { c.Accounts.Restore = nil }},
		{"a nil accounts trust reset", "Accounts.TrustReset", func(_ *testing.T, c *OfflineConfig) { c.Accounts.TrustReset = nil }},
		{"a nil accounts HoldsUser", "Accounts.HoldsUser", func(_ *testing.T, c *OfflineConfig) { c.Accounts.HoldsUser = nil }},
		{"an empty key file", "KeyFile", func(_ *testing.T, c *OfflineConfig) { c.KeyFile = "" }},
		{"a relative key file", "KeyFile", func(_ *testing.T, c *OfflineConfig) { c.KeyFile = "k/app.key" }},
		{"a negative LongestTTL", "LongestTTL", func(_ *testing.T, c *OfflineConfig) { c.LongestTTL = -time.Second }},
		{"an empty DefaultFolder", "DefaultFolder", func(_ *testing.T, c *OfflineConfig) { c.DefaultFolder = "" }},
		{"a relative DefaultFolder", "DefaultFolder", func(_ *testing.T, c *OfflineConfig) { c.DefaultFolder = "exports" }},
		{"a relative protected path", "Protected", func(_ *testing.T, c *OfflineConfig) { c.Protected = []string{"/run/admin", "keys"} }},
		{"a relative confined root", "ConfinedRoots", func(_ *testing.T, c *OfflineConfig) { c.ConfinedRoots = []string{"media"} }},
		{"an empty App", "App", func(_ *testing.T, c *OfflineConfig) { c.App = "" }},
		{"an App outside its bytes", "App", func(_ *testing.T, c *OfflineConfig) { c.App = "App_1" }},
		{"an App over 64 bytes", "App", func(_ *testing.T, c *OfflineConfig) { c.App = strings.Repeat("a", 65) }},
		{"an empty AppVersion", "AppVersion", func(_ *testing.T, c *OfflineConfig) { c.AppVersion = "" }},
		{"an AppVersion with a control byte", "AppVersion", func(_ *testing.T, c *OfflineConfig) { c.AppVersion = "1.0\n" }},
		{"an AppVersion over 64 bytes", "AppVersion", func(_ *testing.T, c *OfflineConfig) { c.AppVersion = strings.Repeat("1", 65) }},
		{"a MaxArchive over 1 TiB", "MaxArchive", func(_ *testing.T, c *OfflineConfig) { c.MaxArchive = 1<<40 + 1 }},
		{"a negative MaxArchive", "MaxArchive", func(_ *testing.T, c *OfflineConfig) { c.MaxArchive = -1 }},
		{"a sealed table with no re-seal hook", "Product.Reseal", func(t *testing.T, c *OfflineConfig) {
			sealedProduct(t, c)
			c.Product.Reseal = nil
		}},
		{"a re-seal hook of no sealed table", "Product.Reseal", func(t *testing.T, c *OfflineConfig) {
			sealedProduct(t, c)
			c.Product.Reseal["app.items"] = noReseal
		}},
		{"a re-seal hook of an undeclared table", "Accounts.Reseal", func(_ *testing.T, c *OfflineConfig) {
			c.Accounts.Reseal = map[string]func(*bolttable.DB) sealed.ResealHook{"acct.keys": noReseal}
		}},
		{"a durable namespace in IncludeClearable", "Product.IncludeClearable", func(_ *testing.T, c *OfflineConfig) {
			c.Product.IncludeClearable = []string{"app"}
		}},
		{"an unknown namespace in IncludeClearable", "Product.IncludeClearable", func(_ *testing.T, c *OfflineConfig) {
			c.Product.IncludeClearable = []string{"other"}
		}},
		{"a namespace named twice in IncludeClearable", "Product.IncludeClearable", func(_ *testing.T, c *OfflineConfig) {
			c.Product.IncludeClearable = []string{"cache", "cache"}
		}},
	}
	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			rec := recordOps(t)
			c := validConfig(t)
			tc.change(t, &c)
			o, err := OpenOffline(t.Context(), c)
			if err == nil {
				_ = o.Close()
				t.Fatal("OpenOffline admitted the configuration")
			}
			if !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("error %v does not match ErrMisuse", err)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Errorf("error %q does not name %s", err, tc.field)
			}
			if calls := lockCalls(rec); len(calls) != 0 {
				t.Errorf("a refused configuration took leases: %v", calls)
			}
			for _, dir := range []string{filepath.Dir(c.Accounts.Path), filepath.Dir(c.Product.Path)} {
				if dir == "." {
					continue
				}
				if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("a refused configuration left %s (stat: %v)", dir, err)
				}
			}
		})
	}

	t.Run("one error names every refused field", func(t *testing.T) {
		c := validConfig(t)
		c.Accounts.HoldsUser = nil
		c.KeyFile = "rel"
		c.App = ""
		c.MaxArchive = -1
		_, err := OpenOffline(t.Context(), c)
		if err == nil {
			t.Fatal("OpenOffline admitted the configuration")
		}
		for _, field := range []string{"Accounts.HoldsUser", "KeyFile", "App", "MaxArchive"} {
			if !strings.Contains(err.Error(), field) {
				t.Errorf("error %q does not name %s", err, field)
			}
		}
	})

	t.Run("an empty or malformed Producer is admitted", func(t *testing.T) {
		for _, producer := range []string{"", "not-a-setup-mark"} {
			c := validConfig(t)
			c.Producer = producer
			openOffline(t, c)
		}
	})

	t.Run("a clearable namespace in IncludeClearable is admitted", func(t *testing.T) {
		c := validConfig(t)
		c.Product.IncludeClearable = []string{"cache"}
		openOffline(t, c)
	})

	t.Run("the parts' missing parent directories are made at 0700", func(t *testing.T) {
		c := validConfig(t)
		openOffline(t, c)
		for _, dir := range []string{filepath.Dir(c.Accounts.Path), filepath.Dir(c.Product.Path)} {
			fi, err := os.Lstat(dir)
			if err != nil {
				t.Fatal(err)
			}
			if !fi.IsDir() || fi.Mode().Perm() != 0o700 {
				t.Errorf("%s: mode %v, want a 0700 directory", dir, fi.Mode())
			}
		}
	})

	t.Run("KeyFile is nil with no sealed table", func(t *testing.T) {
		c := validConfig(t)
		createKey(t, c.KeyFile)
		o := openOffline(t, c)
		if kf := o.KeyFile(); kf != nil {
			t.Errorf("KeyFile() = %v, want nil", kf)
		}
	})

	t.Run("KeyFile answers the open key file until Close", func(t *testing.T) {
		c := validConfig(t)
		sealedProduct(t, &c)
		c.LongestTTL = time.Hour
		createKey(t, c.KeyFile)
		o := openOffline(t, c)
		kf := o.KeyFile()
		if kf == nil {
			t.Fatal("KeyFile() = nil with a sealed table")
		}
		if kf.LongestTTL() != time.Hour {
			t.Errorf("KeyFile().LongestTTL() = %v, want the configured %v", kf.LongestTTL(), time.Hour)
		}
		if _, err := kf.Sealer().Seal("test", []byte("payload"), time.Minute); err != nil {
			t.Errorf("a Seal within LongestTTL: %v", err)
		}
		if _, err := kf.Sealer().Seal("test", []byte("payload"), 2*time.Hour); !errors.Is(err, sealed.ErrLongTTL) {
			t.Errorf("a Seal over LongestTTL answered %v, want sealed.ErrLongTTL", err)
		}
		if err := o.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := kf.Sealer().Seal("test", []byte("payload"), time.Minute); err == nil {
			t.Error("the key file still seals after Close")
		}
	})
}

func TestDuplicateSealedNameRefused(t *testing.T) {
	rec := recordOps(t)
	c := validConfig(t)
	sealedProduct(t, &c)
	c.Accounts.Schema = testSchema(t, "accounts", table{ns: "acct", name: "users"}, table{ns: "app", name: "secrets", sealed: true})
	c.Accounts.Reseal = map[string]func(*bolttable.DB) sealed.ResealHook{"app.secrets": noReseal}
	o, err := OpenOffline(t.Context(), c)
	if err == nil {
		_ = o.Close()
		t.Fatal("OpenOffline admitted one sealed table name in both parts")
	}
	if !errors.Is(err, bolttable.ErrMisuse) || !strings.Contains(err.Error(), "app.secrets") {
		t.Errorf("error %v: want ErrMisuse naming app.secrets", err)
	}
	if calls := lockCalls(rec); len(calls) != 0 {
		t.Errorf("the refusal took leases: %v", calls)
	}
}

func TestOpenOfflineLeases(t *testing.T) {
	t.Run("both parts' leases, in part order, held until Close", func(t *testing.T) {
		rec := recordOps(t)
		c := validConfig(t)
		o := openOffline(t, c)
		want := []string{"tryLock " + c.Accounts.Path, "tryLock " + c.Product.Path}
		if got := lockCalls(rec); !slices.Equal(got, want) {
			t.Errorf("leases taken %v, want %v", got, want)
		}
		for _, p := range []string{c.Accounts.Path, c.Product.Path} {
			if !holdsLease(t, p) {
				t.Errorf("%s: lease not held while the Offline is open", p)
			}
		}
		if err := o.Close(); err != nil {
			t.Fatal(err)
		}
		if err := o.Close(); err != nil {
			t.Errorf("a second Close: %v", err)
		}
		for _, p := range []string{c.Accounts.Path, c.Product.Path} {
			if holdsLease(t, p) {
				t.Errorf("%s: lease still held after Close", p)
			}
		}
	})

	t.Run("a held part lease refuses naming its part, releasing the other", func(t *testing.T) {
		c := validConfig(t)
		privateDir(t, filepath.Dir(c.Product.Path))
		held, err := bolttable.TryLockPath(c.Product.Path, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = held.Release() })
		ctx, cancel := context.WithTimeout(t.Context(), watchdog)
		defer cancel()
		type opened struct {
			o   *Offline
			err error
		}
		answer := make(chan opened, 1)
		go func() {
			o, err := OpenOffline(ctx, c)
			answer <- opened{o, err}
		}()
		var got opened
		select {
		case got = <-answer:
		case <-time.After(watchdog):
			_ = held.Release()
			cancel()
			select {
			case got = <-answer:
			case <-time.After(watchdog):
			}
			if got.o != nil {
				_ = got.o.Close()
			}
			t.Fatal("OpenOffline still waited at the watchdog on a held part lease")
		}
		if got.o != nil {
			_ = got.o.Close()
		}
		err = got.err
		if !errors.Is(err, bolttable.ErrLocked) || !strings.Contains(err.Error(), string(PartProduct)) {
			t.Fatalf("error %v: want ErrLocked naming the part %s", err, PartProduct)
		}
		wantNoPath(t, err, c)
		if holdsLease(t, c.Accounts.Path) {
			t.Error("the accounts lease is still held after the refusal")
		}
	})

	t.Run("a held key file refuses within keyFileWait naming no path", func(t *testing.T) {
		saved := keyFileWait
		keyFileWait = 100 * time.Millisecond
		t.Cleanup(func() { keyFileWait = saved })
		c := validConfig(t)
		createKey(t, c.KeyFile)
		holder, err := sealed.OpenKeyFile(t.Context(), c.KeyFile)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = holder.Close() })
		ctx, cancel := context.WithTimeout(t.Context(), watchdog)
		defer cancel()
		_, err = OpenOffline(ctx, c)
		for _, want := range []error{bolttable.ErrLocked, sealed.ErrKeyFileInUse, filesafe.ErrLeaseHeld} {
			if !errors.Is(err, want) {
				t.Errorf("error %v: want %v", err, want)
			}
		}
		wantNoPath(t, err, c)
		if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			t.Errorf("error %v: want the key file's wait ended by keyFileWait, never the caller's deadline", err)
		}
		for _, p := range []string{c.Accounts.Path, c.Product.Path} {
			if holdsLease(t, p) {
				t.Errorf("%s: lease still held after the refusal", p)
			}
		}
	})

	t.Run("an unsafe key file refuses naming no path", func(t *testing.T) {
		c := validConfig(t)
		createKey(t, c.KeyFile)
		if err := os.Rename(c.KeyFile, c.KeyFile+".target"); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Base(c.KeyFile)+".target", c.KeyFile); err != nil {
			t.Fatal(err)
		}
		_, err := OpenOffline(t.Context(), c)
		if !errors.Is(err, sealed.ErrUnsafeKeyFile) || errors.Is(err, bolttable.ErrLocked) {
			t.Fatalf("error %v: want ErrUnsafeKeyFile and not ErrLocked", err)
		}
		wantNoPath(t, err, c)
		for _, p := range []string{c.Accounts.Path, c.Product.Path} {
			if holdsLease(t, p) {
				t.Errorf("%s: lease still held after the refusal", p)
			}
		}
	})
}

// wantNoPath requires that no rendering of err names a directory of c's
// paths and that no error in its tree answers a path: no *fs.PathError,
// *os.LinkError or *os.SyscallError, and no Name or Path method answering
// an absolute path.
func wantNoPath(t *testing.T, err error, c OfflineConfig) {
	t.Helper()
	text := fmt.Sprintf("%v %+v %#v", err, err, err)
	for _, p := range []string{c.Accounts.Path, c.Product.Path, c.KeyFile} {
		if dir := filepath.Dir(p); strings.Contains(text, dir) {
			t.Errorf("error %q names %s", text, dir)
		}
	}
	walkErrors(err, func(e error) {
		switch e := e.(type) {
		case *fs.PathError, *os.LinkError, *os.SyscallError:
			t.Errorf("error %v reaches a %T", err, e)
		case interface{ Path() string }:
			if filepath.IsAbs(e.Path()) {
				t.Errorf("error %v reaches a %T answering a path", err, e)
			}
		case interface{ Name() string }:
			if filepath.IsAbs(e.Name()) {
				t.Errorf("error %v reaches a %T answering a name", err, e)
			}
		}
	})
}

// walkErrors calls f for err and every error in its tree.
func walkErrors(err error, f func(error)) {
	if err == nil {
		return
	}
	f(err)
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		walkErrors(u.Unwrap(), f)
	case interface{ Unwrap() []error }:
		for _, c := range u.Unwrap() {
			walkErrors(c, f)
		}
	}
}

// TestOpenOfflineNamesNoPath pins that the parent setup failing with an
// error naming a path, or a lease's file operation failing with the
// core's path-free error, answers an error that names none and still
// matches the errno.
func TestOpenOfflineNamesNoPath(t *testing.T) {
	for _, call := range []string{"makeParent", "installMark", "clearWork"} {
		t.Run(call, func(t *testing.T) {
			c := validConfig(t)
			r := recordOps(t)
			key := call
			if call == "makeParent" {
				key += " " + filepath.Dir(c.Accounts.Path)
			}
			r.fail[key] = &bolttable.FileError{Check: bolttable.FileCleanup, Err: syscall.EIO}
			if call == "makeParent" {
				r.fail[key] = &fs.PathError{Op: "open", Path: filepath.Join(filepath.Dir(c.Accounts.Path), "x"), Err: syscall.EIO}
			}
			_, err := OpenOffline(t.Context(), c)
			if errno, ok := errors.AsType[syscall.Errno](err); !ok || errno != syscall.EIO {
				t.Fatalf("error %v: want errors.As to reach EIO", err)
			}
			wantNoPath(t, err, c)
		})
	}
	t.Run("makeParent naming its directory in its own text", func(t *testing.T) {
		c := validConfig(t)
		r := recordOps(t)
		dir := filepath.Dir(c.Accounts.Path)
		r.fail["makeParent "+dir] = fmt.Errorf("mkdir %s/./: %w", dir, syscall.EIO)
		_, err := OpenOffline(t.Context(), c)
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("error %v: want EIO", err)
		}
		wantNoPath(t, err, c)
	})
	t.Run("Close", func(t *testing.T) {
		c := validConfig(t)
		o, err := OpenOffline(t.Context(), c)
		if err != nil {
			t.Fatal(err)
		}
		saved := closeKeyFile
		t.Cleanup(func() { closeKeyFile = saved })
		closeKeyFile = func(k *sealed.KeyFile) error {
			return errors.Join(saved(k), &fs.PathError{Op: "close", Path: c.KeyFile, Err: syscall.EIO})
		}
		err = o.Close()
		if errno, ok := errors.AsType[syscall.Errno](err); !ok || errno != syscall.EIO {
			t.Fatalf("error %v: want errors.As to reach EIO", err)
		}
		wantNoPath(t, err, c)
		for _, p := range []string{c.Accounts.Path, c.Product.Path} {
			if holdsLease(t, p) {
				t.Errorf("%s: lease still held after Close", p)
			}
		}
	})
}
