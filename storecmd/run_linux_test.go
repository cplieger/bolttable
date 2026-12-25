package storecmd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/snapshot"
)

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
		l, err := bolttable.TryLockPath(c.Offline.Accounts.Path, nil)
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
		held, err := bolttable.TryLockPath(path, nil)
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
