package storecmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/ordkey"
	"github.com/cplieger/bolttable/v2/snapshot"
)

// recordOpens counts Run's OpenOffline calls for the test.
func recordOpens(t *testing.T) *int {
	t.Helper()
	n := new(int)
	saved := openOffline
	openOffline = func(ctx context.Context, c snapshot.OfflineConfig) (*snapshot.Offline, error) {
		*n++
		return saved(ctx, c)
	}
	t.Cleanup(func() { openOffline = saved })
	return n
}

// withCommand adds a command named name to the table for the test.
func withCommand(t *testing.T, name string, cmd command) {
	t.Helper()
	if _, taken := commands[name]; taken {
		t.Fatalf("the table already holds %q", name)
	}
	commands[name] = cmd
	t.Cleanup(func() { delete(commands, name) })
}

// runs answers a command whose parse takes no argument and whose run
// writes out to stdout and answers err.
func runs(out string, err error) command {
	return command{parse: func(args []string) (runFunc, error) {
		if len(args) != 0 {
			return nil, fmt.Errorf("unexpected argument %q", args[0])
		}
		return func(_ context.Context, _ *snapshot.Offline, stdout io.Writer) error {
			_, _ = io.WriteString(stdout, out)
			return err
		}, nil
	}}
}

func schema(t *testing.T, name, ns string) *bolttable.Schema {
	t.Helper()
	s := bolttable.Must(bolttable.NewSchema(name))
	n := bolttable.Must(s.Namespace(ns, bolttable.NamespaceOptions{ID: ns}))
	key := bolttable.OrderedKey(bolttable.OrderedKeyOptions{Format: "dev.test.name"},
		ordkey.AppendString, func(r *ordkey.Reader) (string, error) { return r.ReadString() })
	bolttable.Must(bolttable.DefineTable(n, 1, "rows", key, bolttable.JSON[string](bolttable.JSONOptions{}), bolttable.TableOptions{ID: ns + ".rows"}))
	if err := s.Seal(); err != nil {
		t.Fatal(err)
	}
	return s
}

func config(t *testing.T) Config {
	t.Helper()
	dir := t.TempDir()
	restore := func(context.Context, snapshot.RestoreInput) (snapshot.RestoreReport, error) {
		return snapshot.RestoreReport{}, nil
	}
	return Config{Offline: snapshot.OfflineConfig{
		Accounts: snapshot.OfflinePart{
			Path: filepath.Join(dir, "a", "accounts.db"), Schema: schema(t, "accounts", "acct"), Restore: restore,
			TrustReset: func(context.Context, *bolttable.Tx, snapshot.Part) error { return nil },
			HoldsUser:  func(context.Context, *bolttable.ReadTx) (bool, error) { return false, nil },
		},
		Product: snapshot.OfflinePart{
			Path: filepath.Join(dir, "d", "product.db"), Schema: schema(t, "product", "app"), Restore: restore,
		},
		KeyFile:       filepath.Join(dir, "k", "app.key"),
		DefaultFolder: filepath.Join(dir, "exports"),
		App:           "app",
		AppVersion:    "1.0.0",
	}}
}

func run(t *testing.T, c Config, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = Run(t.Context(), c, args, &out, &errOut)
	return code, out.String(), errOut.String()
}

// markAccounts plants an install marker copy in the accounts part alone,
// which the next OpenOffline abandons.
func markAccounts(t *testing.T, c Config) {
	t.Helper()
	path := c.Offline.Accounts.Path
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	l, err := bolttable.TryLockPath(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Release() }()
	stage, err := l.WorkFile("stage")
	if err != nil {
		t.Fatal(err)
	}
	mark, err := json.Marshal(map[string]any{
		"format": 1, "id": "0123456789abcdef0123456789abcdef", "op": "restore",
		"started": time.Date(2026, 12, 10, 20, 0, 0, 0, time.UTC), "files": map[string]string{"accounts": filepath.Base(stage)}, "remove": []string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.MarkInstall(mark); err != nil {
		t.Fatal(err)
	}
}
