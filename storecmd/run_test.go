package storecmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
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

func TestUsageTouchesNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"no command", nil},
		{"an unknown command", []string{"frobnicate"}},
		{"an unknown command that looks like a flag", []string{"--help"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opens := recordOpens(t)
			code, stdout, stderr := run(t, config(t), tc.args...)
			if code != 2 {
				t.Errorf("exit %d, want 2", code)
			}
			if !strings.Contains(stderr, "usage:") {
				t.Errorf("stderr %q holds no usage", stderr)
			}
			if stdout != "" {
				t.Errorf("stdout %q, want nothing", stdout)
			}
			if *opens != 0 {
				t.Errorf("OpenOffline ran %d times before the usage error", *opens)
			}
		})
	}
}

// markAccounts plants an install marker copy in the accounts part alone,
// which the next OpenOffline abandons.
func markAccounts(t *testing.T, c Config) {
	t.Helper()
	path := c.Offline.Accounts.Path
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	l, err := bolttable.TryLockPath(path)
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

func TestRunFrame(t *testing.T) {
	t.Run("an argument the command refuses exits 2 before OpenOffline", func(t *testing.T) {
		withCommand(t, "probe", runs("", nil))
		opens := recordOpens(t)
		code, stdout, stderr := run(t, config(t), "probe", "extra")
		if code != 2 || stdout != "" || !strings.Contains(stderr, "extra") {
			t.Errorf("exit %d, stdout %q, stderr %q: want 2, nothing, the refused argument", code, stdout, stderr)
		}
		if *opens != 0 {
			t.Errorf("OpenOffline ran %d times", *opens)
		}
	})

	t.Run("what OpenOffline finished is printed before the command's output", func(t *testing.T) {
		withCommand(t, "probe", runs("probe output\n", nil))
		c := config(t)
		markAccounts(t, c)
		code, stdout, _ := run(t, c, "probe")
		if code != 0 {
			t.Fatalf("exit %d, want 0", code)
		}
		lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
		if len(lines) != 2 || lines[1] != "probe output" {
			t.Fatalf("stdout %q: want the finished install, then the command's line", stdout)
		}
		for _, want := range []string{"abandoned", "restore", "0123456789abcdef0123456789abcdef", "accounts"} {
			if !strings.Contains(lines[0], want) {
				t.Errorf("first line %q does not name %q", lines[0], want)
			}
		}
	})

	t.Run("the leases are released after the command", func(t *testing.T) {
		withCommand(t, "probe", runs("", nil))
		c := config(t)
		if code, _, stderr := run(t, c, "probe"); code != 0 {
			t.Fatalf("exit %d: %s", code, stderr)
		}
		l, err := bolttable.TryLockPath(c.Offline.Accounts.Path)
		if err != nil {
			t.Fatalf("the accounts lease is still held: %v", err)
		}
		_ = l.Release()
	})

	t.Run("a held lease exits 3 naming the part", func(t *testing.T) {
		withCommand(t, "probe", runs("", nil))
		c := config(t)
		path := c.Offline.Product.Path
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		held, err := bolttable.TryLockPath(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = held.Release() })
		code, _, stderr := run(t, c, "probe")
		if code != 3 || !strings.Contains(stderr, string(snapshot.PartProduct)) || strings.Contains(stderr, filepath.Dir(path)) {
			t.Errorf("exit %d, stderr %q: want 3 naming the part %s and no path", code, stderr, snapshot.PartProduct)
		}
	})

	for _, tc := range []struct {
		name string
		err  error
		want int
	}{
		{"a damaged file exits 4", fmt.Errorf("stage: %w", snapshot.ErrDamaged), 4},
		{"a refusal exits 1", fmt.Errorf("part: %w", bolttable.ErrMisuse), 1},
		{"a lease exits 3", fmt.Errorf("work: %w", bolttable.ErrLocked), 3},
		{"an ended context exits 5", context.Canceled, 5},
		{"any other error exits 5", errors.New("disk: input/output error"), 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withCommand(t, "probe", runs("", tc.err))
			code, _, stderr := run(t, config(t), "probe")
			if code != tc.want || !strings.Contains(stderr, tc.err.Error()) {
				t.Errorf("exit %d, stderr %q: want %d with the cause", code, stderr, tc.want)
			}
		})
	}
}
