package snapshot

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

const installID = "0123456789abcdef0123456789abcdef"

var installStarted = time.Date(2026, 12, 10, 20, 0, 0, 0, time.UTC)

// markPath and workPath are section 7's names in path's private
// directory.
func markPath(path string) string {
	return filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".bolttable", "install.mark")
}

func workPath(path string) string {
	return filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".bolttable", "work")
}

// markerJSON is section 7's marker record.
func markerJSON(t *testing.T, op string, files map[Part]string, remove []Part) []byte {
	t.Helper()
	if remove == nil {
		remove = []Part{}
	}
	b, err := json.Marshal(map[string]any{
		"format": 1, "id": installID, "op": op, "started": installStarted.Format(time.RFC3339Nano),
		"files": files, "remove": remove,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// install is one part's planted state: its live file's bytes ("" for
// none), a staged file's bytes ("" for none) and the marker copy to plant
// (nil for none).
type install struct {
	live, staged string
	mark         []byte
}

// plant writes p's state under path's lease and answers the staged file's
// base name ("" with none). The lease is released before it returns.
func plant(t *testing.T, path string, p install) string {
	t.Helper()
	privateDir(t, filepath.Dir(path))
	if p.live != "" {
		if err := os.WriteFile(path, []byte(p.live), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	l, err := bolttable.TryLockPath(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := l.Release(); err != nil {
			t.Fatal(err)
		}
	}()
	var base string
	if p.staged != "" {
		name, err := l.WorkFile("stage")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(p.staged), 0o600); err != nil {
			t.Fatal(err)
		}
		base = filepath.Base(name)
	}
	if p.mark != nil {
		if err := l.MarkInstall(p.mark); err != nil {
			t.Fatal(err)
		}
	}
	return base
}

// stageName draws a WorkFile("stage") name for path without a file.
func stageName(t *testing.T, path string) string {
	t.Helper()
	privateDir(t, filepath.Dir(path))
	l, err := bolttable.TryLockPath(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Release() }()
	name, err := l.WorkFile("stage")
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Base(name)
}

func wantFile(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Errorf("%s: %v, want %q", path, err, want)
		return
	}
	if string(got) != want {
		t.Errorf("%s holds %q, want %q", path, got, want)
	}
}

func wantAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("%s stands (stat: %v), want none", path, err)
	}
}

func wantEmptyWork(t *testing.T, path string) {
	t.Helper()
	entries, err := os.ReadDir(workPath(path))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("%s holds %d entries, want none", workPath(path), len(entries))
	}
}

func wantFinished(t *testing.T, o *Offline, abandoned bool, op Op, parts ...Part) {
	t.Helper()
	out, ok := o.Finished()
	if !ok {
		t.Fatal("Finished() reports no interrupted install")
	}
	if out.Abandoned != abandoned || out.Op != op || out.ID != installID || !out.Started.Equal(installStarted) {
		t.Errorf("Finished() = %+v, want Op %s, ID %s, Started %v, Abandoned %v", out, op, installID, installStarted, abandoned)
	}
	var got []Part
	for _, p := range out.Parts {
		got = append(got, p.Part)
	}
	if !slices.Equal(got, parts) {
		t.Errorf("Finished() parts %v, want %v", got, parts)
	}
}

func TestOpenOfflineFinishesInstall(t *testing.T) {
	t.Run("no marker: nothing finished, work emptied", func(t *testing.T) {
		c := validConfig(t)
		plant(t, c.Accounts.Path, install{live: "old accounts", staged: "left by a crash"})
		o := openOffline(t, c)
		if out, ok := o.Finished(); ok {
			t.Errorf("Finished() = %+v, true with no marker", out)
		}
		wantFile(t, c.Accounts.Path, "old accounts")
		wantEmptyWork(t, c.Accounts.Path)
	})

	t.Run("both copies stand: every staged file installed, the marker cleared", func(t *testing.T) {
		c := validConfig(t)
		a, p := stageName(t, c.Accounts.Path), stageName(t, c.Product.Path)
		mark := markerJSON(t, "restore", map[Part]string{PartAccounts: a, PartProduct: p}, nil)
		plantNamed(t, c.Accounts.Path, a, "new accounts", "old accounts", mark)
		plantNamed(t, c.Product.Path, p, "new product", "old product", mark)
		rec := recordOps(t)
		o := openOffline(t, c)
		wantFinished(t, o, false, OpRestore, PartAccounts, PartProduct)
		wantFile(t, c.Accounts.Path, "new accounts")
		wantFile(t, c.Product.Path, "new product")
		wantAbsent(t, markPath(c.Accounts.Path))
		wantAbsent(t, markPath(c.Product.Path))
		wantEmptyWork(t, c.Accounts.Path)
		wantEmptyWork(t, c.Product.Path)
		calls := rec.recorded()
		if i, j := slices.Index(calls, "install "+a), slices.Index(calls, "install "+p); i < 0 || j < i {
			t.Errorf("calls %v: want accounts' install before product's", calls)
		}
	})

	t.Run("a staged file already renamed is not installed again", func(t *testing.T) {
		c := validConfig(t)
		a, p := stageName(t, c.Accounts.Path), stageName(t, c.Product.Path)
		mark := markerJSON(t, "restore", map[Part]string{PartAccounts: a, PartProduct: p}, nil)
		plant(t, c.Accounts.Path, install{live: "new accounts", mark: mark})
		plantNamed(t, c.Product.Path, p, "new product", "old product", mark)
		o := openOffline(t, c)
		wantFinished(t, o, false, OpRestore, PartAccounts, PartProduct)
		wantFile(t, c.Accounts.Path, "new accounts")
		wantFile(t, c.Product.Path, "new product")
		wantAbsent(t, markPath(c.Accounts.Path))
	})

	t.Run("a removal the marker names is made", func(t *testing.T) {
		c := validConfig(t)
		a := stageName(t, c.Accounts.Path)
		mark := markerJSON(t, "reset", map[Part]string{PartAccounts: a}, []Part{PartProduct})
		plantNamed(t, c.Accounts.Path, a, "empty accounts", "old accounts", mark)
		plant(t, c.Product.Path, install{live: "old product", mark: mark})
		o := openOffline(t, c)
		wantFinished(t, o, false, OpReset, PartAccounts, PartProduct)
		wantFile(t, c.Accounts.Path, "empty accounts")
		wantAbsent(t, c.Product.Path)
		wantAbsent(t, markPath(c.Product.Path))
	})

	t.Run("product's copy alone is finished by clearing it", func(t *testing.T) {
		c := validConfig(t)
		a, p := stageName(t, c.Accounts.Path), stageName(t, c.Product.Path)
		mark := markerJSON(t, "restore", map[Part]string{PartAccounts: a, PartProduct: p}, nil)
		plant(t, c.Accounts.Path, install{live: "new accounts"})
		plant(t, c.Product.Path, install{live: "new product", mark: mark})
		o := openOffline(t, c)
		wantFinished(t, o, false, OpRestore, PartAccounts, PartProduct)
		wantFile(t, c.Accounts.Path, "new accounts")
		wantFile(t, c.Product.Path, "new product")
		wantAbsent(t, markPath(c.Product.Path))
	})

	t.Run("accounts' copy alone is abandoned with nothing installed", func(t *testing.T) {
		c := validConfig(t)
		a, p := stageName(t, c.Accounts.Path), stageName(t, c.Product.Path)
		mark := markerJSON(t, "restore", map[Part]string{PartAccounts: a, PartProduct: p}, nil)
		plantNamed(t, c.Accounts.Path, a, "new accounts", "old accounts", mark)
		plantNamed(t, c.Product.Path, p, "new product", "old product", nil)
		o := openOffline(t, c)
		wantFinished(t, o, true, OpRestore, PartAccounts, PartProduct)
		wantFile(t, c.Accounts.Path, "old accounts")
		wantFile(t, c.Product.Path, "old product")
		wantAbsent(t, markPath(c.Accounts.Path))
		wantEmptyWork(t, c.Accounts.Path)
		wantEmptyWork(t, c.Product.Path)
	})

	damaged := []struct {
		name              string
		accounts, product func(t *testing.T, c OfflineConfig) []byte
	}{
		{"copies that differ", func(t *testing.T, c OfflineConfig) []byte {
			return markerJSON(t, "restore", map[Part]string{PartAccounts: stageName(t, c.Accounts.Path)}, nil)
		}, func(t *testing.T, c OfflineConfig) []byte {
			return markerJSON(t, "reset", map[Part]string{PartAccounts: stageName(t, c.Accounts.Path)}, nil)
		}},
		{"a copy that does not decode", func(*testing.T, OfflineConfig) []byte {
			return []byte(`{"format":1`)
		}, func(*testing.T, OfflineConfig) []byte { return []byte(`{"format":1`) }},
		{"accounts' copy alone naming a file outside work", func(t *testing.T, _ OfflineConfig) []byte {
			return markerJSON(t, "restore", map[Part]string{PartAccounts: "../accounts.db"}, nil)
		}, nil},
	}
	for _, tc := range damaged {
		t.Run(tc.name+" refuses snapshot_damaged", func(t *testing.T) {
			c := validConfig(t)
			am := tc.accounts(t, c)
			plant(t, c.Accounts.Path, install{live: "old accounts", staged: "staged", mark: am})
			var pm []byte
			if tc.product != nil {
				pm = tc.product(t, c)
			}
			plant(t, c.Product.Path, install{live: "old product", mark: pm})
			_, err := OpenOffline(t.Context(), c)
			if !errors.Is(err, ErrDamaged) {
				t.Fatalf("error %v, want ErrDamaged", err)
			}
			for _, m := range []string{markPath(c.Accounts.Path), markPath(c.Product.Path)} {
				if !strings.Contains(err.Error(), m) {
					t.Errorf("error %q does not name %s", err, m)
				}
			}
			wantFile(t, c.Accounts.Path, "old accounts")
			wantFile(t, c.Product.Path, "old product")
			if got, err := os.ReadFile(markPath(c.Accounts.Path)); err != nil || !bytes.Equal(got, am) {
				t.Errorf("accounts' marker copy changed: %q, %v", got, err)
			}
			if entries, _ := os.ReadDir(workPath(c.Accounts.Path)); len(entries) == 0 {
				t.Error("the refusal emptied accounts' work/")
			}
			for _, p := range []string{c.Accounts.Path, c.Product.Path} {
				if holdsLease(t, p) {
					t.Errorf("%s: lease still held after the refusal", p)
				}
			}
		})
	}
}

// plantNamed plants path's live bytes, a staged file at the drawn base
// name with staged bytes, and the marker copy mark (nil for none).
func plantNamed(t *testing.T, path, base, staged, live string, mark []byte) {
	t.Helper()
	plant(t, path, install{live: live, mark: mark})
	if err := os.WriteFile(filepath.Join(workPath(path), base), []byte(staged), 0o600); err != nil {
		t.Fatal(err)
	}
}
