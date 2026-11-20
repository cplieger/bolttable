package snapshot

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/cplieger/bolttable"
)

// recoverFixture is Recover over the fixture's paths, its locks released at
// cleanup.
func recoverFixture(t *testing.T, p Paths) *Files {
	t.Helper()
	files, err := Recover(p)
	if err != nil {
		t.Fatalf("Recover = %v", err)
	}
	t.Cleanup(func() { _ = files.Close() })
	return files
}

// assertLocked fails the test unless another holder keeps path's lock.
func assertLocked(t *testing.T, path string) {
	t.Helper()
	l, err := bolttable.LockPath(path, 0)
	if err == nil {
		_ = l.Release()
		t.Errorf("%s.lock is free", path)
		return
	}
	if !errors.Is(err, bolttable.ErrLocked) {
		t.Errorf("LockPath(%s) = %v, want ErrLocked", path, err)
	}
}

// assertFree fails the test unless path's lock can be taken.
func assertFree(t *testing.T, path string) {
	t.Helper()
	l, err := bolttable.LockPath(path, 0)
	if err != nil {
		t.Errorf("LockPath(%s) = %v, want the lock free", path, err)
		return
	}
	if err := l.Release(); err != nil {
		t.Error(err)
	}
}

// writeFiles writes each live file and the leftovers of an operation, so a
// scan shows whether Recover touched any of them.
func (f *fixture) writeFiles(t *testing.T) {
	t.Helper()
	for _, part := range partOrder {
		live := f.paths.live(part)
		if err := os.WriteFile(live, []byte("live "+part), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(stagedName(live), []byte("staged "+part), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	marker := filepath.Join(filepath.Dir(f.paths.Accounts), "import.marker")
	if err := os.WriteFile(marker, []byte("not a marker"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// takeLocksOnce makes each live path's lock file, as any earlier start did,
// and releases it.
func (f *fixture) takeLocksOnce(t *testing.T) {
	t.Helper()
	for _, part := range partOrder {
		l, err := bolttable.LockPath(f.paths.live(part), 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Release(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRecoverRefusesHeldLock(t *testing.T) {
	cases := map[string]struct {
		holder holderSpec
		named  []string
	}{
		"running app": {holderSpec{Recover: true}, partOrder[:]},
		"data":        {holderSpec{Lock: []string{partData}}, []string{partData}},
		"accounts":    {holderSpec{Lock: []string{partAccounts}}, []string{partAccounts}},
		"settings":    {holderSpec{Lock: []string{partSettings}}, []string{partSettings}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.writeFiles(t)
			f.takeLocksOnce(t)
			tc.holder.Paths = f.paths
			startHolder(t, &tc.holder)
			before := scanTree(t, f.dir)

			files, err := Recover(f.paths)
			if err == nil {
				_ = files.Close()
				t.Fatal("Recover succeeded while another process holds a lock")
			}
			if !errors.Is(err, bolttable.ErrLocked) {
				t.Errorf("Recover = %v, want ErrLocked", err)
			}
			if !strings.Contains(err.Error(), "is the app running") {
				t.Errorf("Recover = %q, want it to ask whether the app is running", err)
			}
			if !namesLivePath(err.Error(), f.paths, tc.named) {
				t.Errorf("Recover = %q, want it to name the held path among %v", err, tc.named)
			}
			if after := scanTree(t, f.dir); !maps.Equal(before, after) {
				t.Errorf("a refused Recover changed the tree:\nbefore %v\nafter  %v", before, after)
			}
			if !tc.holder.Recover {
				for _, part := range partOrder {
					if part != tc.named[0] {
						assertFree(t, f.paths.live(part))
					}
				}
			}
		})
	}
}

// namesLivePath reports whether msg names the live path of one of parts.
func namesLivePath(msg string, p Paths, parts []string) bool {
	for _, part := range parts {
		if strings.Contains(msg, p.live(part)) {
			return true
		}
	}
	return false
}

func TestRecoverHeldLockMakesNoDirectory(t *testing.T) {
	for _, missing := range partOrder {
		for _, held := range partOrder {
			if held == missing {
				continue
			}
			t.Run(missing+" missing "+held+" held", func(t *testing.T) {
				f := newFixture(t)
				f.takeLocksOnce(t)
				startHolder(t, &holderSpec{Paths: f.paths, Lock: []string{held}})
				p := f.paths
				absent := filepath.Join(f.dir, "absent")
				*p.at(missing) = filepath.Join(absent, missing+".db")
				files, err := Recover(p)
				if !errors.Is(err, bolttable.ErrLocked) {
					if err == nil {
						_ = files.Close()
					}
					t.Fatalf("Recover = %v, want ErrLocked", err)
				}
				if _, err := os.Lstat(absent); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("a refused Recover made the %s directory: %v", missing, err)
				}
			})
		}
	}
}

// at is part's live path in p, to replace it.
func (p *Paths) at(part string) *string {
	switch part {
	case partData:
		return &p.Data
	case partAccounts:
		return &p.Accounts
	}
	return &p.Settings
}

func TestRecoverMakesMissingParent(t *testing.T) {
	dir := t.TempDir()
	p := Paths{
		Data:     filepath.Join(dir, "data", "product.db"),
		Accounts: filepath.Join(dir, "config", "accounts.db"),
		Settings: filepath.Join(dir, "config", "settings.db"),
	}
	files := recoverFixture(t, p)
	if b := files.Outcome().Blocked; b != nil {
		t.Fatalf("Outcome().Blocked = %v, want none", b)
	}
	for _, sub := range []string{"data", "config"} {
		info, err := os.Lstat(filepath.Join(dir, sub))
		if err != nil {
			t.Fatal(err)
		}
		if !info.IsDir() || info.Mode().Perm() != 0o700 {
			t.Errorf("%s = %v, want a directory at 0700", sub, info.Mode())
		}
	}
	for _, part := range partOrder {
		if files.Lock(part) == nil {
			t.Errorf("Lock(%s) = nil", part)
		}
		assertLocked(t, p.live(part))
	}
}

func TestRecoverLeavesExistingParent(t *testing.T) {
	f := newFixture(t)
	data := filepath.Dir(f.paths.Data)
	if err := os.Chmod(data, 0o750); err != nil {
		t.Fatal(err)
	}
	files := recoverFixture(t, f.paths)
	if b := files.Outcome().Blocked; b != nil {
		t.Fatalf("Outcome().Blocked = %v, want none", b)
	}
	info, err := os.Lstat(data)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o750 {
		t.Errorf("the data directory = %v, want its 0750 kept", info.Mode().Perm())
	}
	assertLocked(t, f.paths.Data)
}

func TestRecoverParentDirFailureBlocks(t *testing.T) {
	cases := map[string]func(t *testing.T, dir string) string{
		"grandparent missing": func(_ *testing.T, dir string) string {
			return filepath.Join(dir, "absent", "data")
		},
		"grandparent a file": func(t *testing.T, dir string) string {
			file := filepath.Join(dir, "absent")
			if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
			return filepath.Join(file, "data")
		},
	}
	for name, parent := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			p := f.paths
			unmade := parent(t, f.dir)
			p.Data = filepath.Join(unmade, "product.db")
			files := recoverFixture(t, p)

			b := files.Outcome().Blocked
			if b == nil {
				t.Fatal("Outcome().Blocked = nil, want finish_failed")
			}
			if b.State != "finish_failed" || b.Err == nil || b.Live {
				t.Errorf("Blocked = %+v, want a start's finish_failed with its error", b)
			}
			if len(b.Paths) != 1 || b.Paths[0] != unmade {
				t.Errorf("Blocked.Paths = %v, want [%s]", b.Paths, unmade)
			}
			if files.Lock(partData) != nil {
				t.Error("Lock(data) is set for a path whose directory could not be made")
			}
			assertLocked(t, p.Accounts)
			assertLocked(t, p.Settings)
			if _, err := os.Lstat(unmade); err == nil {
				t.Errorf("%s was made", unmade)
			}
			if err := files.Close(); err != nil {
				t.Fatal(err)
			}
			assertFree(t, p.Accounts)
			assertFree(t, p.Settings)
		})
	}
}

func TestRecoverRefusesPaths(t *testing.T) {
	dir := t.TempDir()
	shared := filepath.Join(dir, "absent", "one.db")
	files, err := Recover(Paths{Data: shared, Accounts: shared, Settings: filepath.Join(dir, "absent", "settings.db")})
	if err == nil {
		_ = files.Close()
		t.Fatal("Recover accepted two parts on one file")
	}
	if _, err := os.Lstat(filepath.Join(dir, "absent")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a refused Recover made a directory: %v", err)
	}
}

func TestRecoverLocksAdoptedByLive(t *testing.T) {
	for _, part := range partOrder {
		t.Run(part, func(t *testing.T) {
			f := newFixture(t)
			files := recoverFixture(t, f.paths)
			live := f.paths.live(part)
			l, err := bolttable.NewLive(live, schemaOf(part), bolttable.Options{Lock: files.Lock(part)})
			if err != nil {
				t.Fatal(err)
			}
			if err := l.Open(); err != nil {
				t.Fatal(err)
			}
			if err := l.Swap(t.Context(), func() error { return nil }); err != nil {
				t.Fatal(err)
			}
			assertLocked(t, live)
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			assertLocked(t, live)
			if err := files.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Lstat(lockName(live)); err != nil {
				t.Errorf("the live lock file after Close: %v", err)
			}
			assertFree(t, live)
		})
	}
}

func TestFilesCloseAfterHandles(t *testing.T) {
	for _, part := range partOrder {
		t.Run(part, func(t *testing.T) {
			f := newFixture(t)
			files := recoverFixture(t, f.paths)
			l, err := bolttable.NewLive(f.paths.live(part), schemaOf(part), bolttable.Options{Lock: files.Lock(part)})
			if err != nil {
				t.Fatal(err)
			}
			if err := l.Open(); err != nil {
				t.Fatal(err)
			}
			if err := files.Close(); err == nil {
				t.Error("Close succeeded while a handle holds a lock")
			}
			for _, other := range partOrder {
				assertLocked(t, f.paths.live(other))
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			if err := files.Close(); err != nil {
				t.Fatalf("Close after the handle closed = %v", err)
			}
			if err := files.Close(); err != nil {
				t.Errorf("a second Close = %v, want nil", err)
			}
			for _, other := range partOrder {
				assertFree(t, f.paths.live(other))
			}
		})
	}
}

func TestBlockedError(t *testing.T) {
	cause := errors.New("read-only file system")
	b := &Blocked{State: stateFinishFailed, Paths: []string{"/a/product.db", "/a/accounts.db"}, Err: cause}
	var err error = b
	if !errors.Is(err, cause) {
		t.Error("a Blocked does not wrap its Err")
	}
	if got, ok := errors.AsType[*Blocked](fmt.Errorf("open: %w", err)); !ok || got != b {
		t.Error("a wrapped Blocked is not found by errors.As")
	}
	for _, want := range []string{"finish_failed", "/a/product.db", "/a/accounts.db", "read-only file system"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Error() = %q, want it to name %q", err, want)
		}
	}
}

func TestFilesLockOfUnknownPartPanics(t *testing.T) {
	files := recoverFixture(t, newFixture(t).paths)
	defer func() {
		if recover() == nil {
			t.Error("Lock of an unknown part did not panic")
		}
	}()
	files.Lock("product")
}

// logRecords is a slog handler keeping each record's level and message.
type logRecords struct {
	records []slog.Record
	mu      sync.Mutex
}

func (l *logRecords) Enabled(context.Context, slog.Level) bool { return true }

func (l *logRecords) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, r)
	return nil
}

func (l *logRecords) WithAttrs([]slog.Attr) slog.Handler { return l }

func (l *logRecords) WithGroup(string) slog.Handler { return l }

// levels is each record's level at WARN or above.
func (l *logRecords) levels() []slog.Level {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []slog.Level
	for _, r := range l.records {
		if r.Level >= slog.LevelWarn {
			out = append(out, r.Level)
		}
	}
	return out
}

// captureLogs points the default logger at a capture until cleanup.
func captureLogs(t *testing.T) *logRecords {
	t.Helper()
	prev := slog.Default()
	l := &logRecords{}
	slog.SetDefault(slog.New(l))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return l
}

// TestRecoverLogLevels swaps the default logger, so it runs serially.
func TestRecoverLogLevels(t *testing.T) {
	cases := map[string]struct {
		setup func(t *testing.T, f *stateFixture)
		want  []slog.Level
	}{
		"nothing to do": {setup: func(*testing.T, *stateFixture) {}},
		"a committed import finished": {
			setup: func(t *testing.T, f *stateFixture) { f.afterMarker(t, []string{partData}) },
			want:  []slog.Level{slog.LevelWarn},
		},
		"an import discarded": {
			setup: func(t *testing.T, f *stateFixture) {
				put(t, f.resolved.Data, "old data")
				put(t, stagedName(f.resolved.Data), "new data")
			},
			want: []slog.Level{slog.LevelError},
		},
		"a blocked start": {
			setup: func(t *testing.T, f *stateFixture) { put(t, preImportName(f.resolved.Data), "old data") },
			want:  []slog.Level{slog.LevelError},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f := newStateFixture(t)
			c.setup(t, f)
			logs := captureLogs(t)
			recoverFixture(t, f.paths)
			if got := logs.levels(); !slices.Equal(got, c.want) {
				t.Errorf("Recover logged at %v, want %v", got, c.want)
			}
		})
	}
}

func TestRecoverNeverFailsForFileState(t *testing.T) {
	for name, c := range blockedCases {
		t.Run(name, func(t *testing.T) {
			f := newStateFixture(t)
			c.setup(t, f)
			files, err := Recover(f.paths)
			if err != nil {
				t.Fatalf("Recover = %v, want Files with the blocked state", err)
			}
			t.Cleanup(func() { _ = files.Close() })
			if files.Outcome().Blocked == nil {
				t.Errorf("Outcome().Blocked = nil, want %s", c.state)
			}
		})
	}
	t.Run("a failure that persists", func(t *testing.T) {
		f := newStateFixture(t)
		f.afterMarker(t, []string{partData})
		files, err := recoverFiles(&f.paths, &hookFS{fail: failEvery(errStuck, func(c fsCall) bool { return c.op == "rename" })})
		if err != nil {
			t.Fatalf("Recover = %v, want Files with the blocked state", err)
		}
		t.Cleanup(func() { _ = files.Close() })
		if b := files.Outcome().Blocked; b == nil || b.State != "finish_failed" {
			t.Errorf("Outcome().Blocked = %v, want finish_failed", b)
		}
	})
}
