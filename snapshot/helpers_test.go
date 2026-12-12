package snapshot

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/ordkey"
	"github.com/cplieger/go/sealed/v2"
)

// recordingOps passes every call to the real fileOps and records it, and
// fails a call whose record fail names.
type recordingOps struct {
	real fileOps
	fail map[string]error

	mu    sync.Mutex
	calls []string
}

func (r *recordingOps) record(call string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, call)
	return r.fail[call]
}

func (r *recordingOps) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

func (r *recordingOps) makeParent(dir string) error {
	if err := r.record("makeParent " + dir); err != nil {
		return err
	}
	return r.real.makeParent(dir)
}

func (r *recordingOps) lstat(path string) (fs.FileInfo, error) {
	if err := r.record("lstat " + filepath.Base(path)); err != nil {
		return nil, err
	}
	return r.real.lstat(path)
}

func (r *recordingOps) tryLock(path string) (*bolttable.Lock, error) {
	if err := r.record("tryLock " + path); err != nil {
		return nil, err
	}
	return r.real.tryLock(path)
}

func (r *recordingOps) installMark(l *bolttable.Lock) ([]byte, bool, error) {
	if err := r.record("installMark"); err != nil {
		return nil, false, err
	}
	return r.real.installMark(l)
}

func (r *recordingOps) staged(l *bolttable.Lock) ([]string, error) {
	if err := r.record("staged"); err != nil {
		return nil, err
	}
	return r.real.staged(l)
}

func (r *recordingOps) install(l *bolttable.Lock, base string) error {
	if err := r.record("install " + base); err != nil {
		return err
	}
	return r.real.install(l, base)
}

func (r *recordingOps) removeLive(path string) error {
	if err := r.record("removeLive " + path); err != nil {
		return err
	}
	return r.real.removeLive(path)
}

func (r *recordingOps) clearInstall(l *bolttable.Lock) error {
	if err := r.record("clearInstall"); err != nil {
		return err
	}
	return r.real.clearInstall(l)
}

func (r *recordingOps) clearWork(l *bolttable.Lock) error {
	if err := r.record("clearWork"); err != nil {
		return err
	}
	return r.real.clearWork(l)
}

// recordOps routes the package's file operations through a recordingOps
// for the test.
func recordOps(t *testing.T) *recordingOps {
	t.Helper()
	r := &recordingOps{real: ops, fail: map[string]error{}}
	saved := ops
	ops = r
	t.Cleanup(func() { ops = saved })
	return r
}

// lockCalls answers the tryLock calls r recorded.
func lockCalls(r *recordingOps) []string {
	var out []string
	for _, c := range r.recorded() {
		if strings.HasPrefix(c, "tryLock ") {
			out = append(out, c)
		}
	}
	return out
}

func stringKey() bolttable.KeyCodec[string] {
	return bolttable.OrderedKey(bolttable.OrderedKeyOptions{Format: "dev.test.name"},
		ordkey.AppendString, func(r *ordkey.Reader) (string, error) { return r.ReadString() })
}

// table names one table a test schema declares: its namespace (name and
// ID alike), its table name, and whether the namespace is clearable and
// the table sealed. Its qualified name, ns + "." + name, is also its ID.
type table struct {
	ns, name          string
	clearable, sealed bool
}

// testSchema declares tables in a schema named name and seals it.
func testSchema(t *testing.T, name string, tables ...table) *bolttable.Schema {
	t.Helper()
	s, err := bolttable.NewSchema(name)
	if err != nil {
		t.Fatal(err)
	}
	namespaces := map[string]*bolttable.Namespace{}
	for i, tb := range tables {
		ns, ok := namespaces[tb.ns]
		if !ok {
			if ns, err = s.Namespace(tb.ns, bolttable.NamespaceOptions{ID: tb.ns, Clearable: tb.clearable}); err != nil {
				t.Fatal(err)
			}
			namespaces[tb.ns] = ns
		}
		o := bolttable.TableOptions{ID: tb.ns + "." + tb.name, Sealed: tb.sealed}
		if _, err := bolttable.DefineTable(ns, byte(i+1), tb.name, stringKey(), bolttable.JSON[string](bolttable.JSONOptions{}), o); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Seal(); err != nil {
		t.Fatal(err)
	}
	return s
}

func noRestore(context.Context, RestoreInput) (RestoreReport, error) { return RestoreReport{}, nil }

func noTrustReset(context.Context, *bolttable.Tx, Part) error { return nil }

func noUser(context.Context, *bolttable.ReadTx) (bool, error) { return false, nil }

func noReseal(*bolttable.DB) sealed.ResealHook { return sealed.ResealHook{} }

// privateDir makes dir at 0700.
func privateDir(t *testing.T, dir string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return dir
}

// validConfig answers a configuration OpenOffline accepts, under a fresh
// temporary directory: neither part declares a sealed table, the parts'
// parent directories and the key file do not exist yet.
func validConfig(t *testing.T) OfflineConfig {
	t.Helper()
	dir := t.TempDir()
	return OfflineConfig{
		Accounts: OfflinePart{
			Path:       filepath.Join(dir, "a", "accounts.db"),
			Schema:     testSchema(t, "accounts", table{ns: "acct", name: "users"}),
			Restore:    noRestore,
			TrustReset: noTrustReset,
			HoldsUser:  noUser,
		},
		Product: OfflinePart{
			Path:    filepath.Join(dir, "d", "product.db"),
			Schema:  testSchema(t, "product", table{ns: "app", name: "items"}, table{ns: "cache", name: "pages", clearable: true}),
			Restore: noRestore,
		},
		KeyFile:       filepath.Join(dir, "k", "app.key"),
		DefaultFolder: filepath.Join(dir, "exports"),
		App:           "app",
		AppVersion:    "1.0.0",
	}
}

// createKey writes a key file holding one key at path.
func createKey(t *testing.T, path string) {
	t.Helper()
	kf, err := sealed.OpenKeyFile(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	if err := kf.Create(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := kf.Close(); err != nil {
		t.Fatal(err)
	}
}

// openOffline opens c, failing the test on an error, and closes the
// Offline at the test's end.
func openOffline(t *testing.T, c OfflineConfig) *Offline {
	t.Helper()
	o, err := OpenOffline(t.Context(), c)
	if err != nil {
		t.Fatalf("OpenOffline: %v", err)
	}
	t.Cleanup(func() { _ = o.Close() })
	return o
}

// holdsLease reports whether path's lease is held by another holder.
func holdsLease(t *testing.T, path string) bool {
	t.Helper()
	l, err := bolttable.TryLockPath(path)
	if err != nil {
		return true
	}
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
	return false
}
