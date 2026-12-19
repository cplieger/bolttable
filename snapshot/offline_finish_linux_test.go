package snapshot

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/filesafe"
)

const installID = "0123456789abcdef0123456789abcdef"

var installStarted = time.Date(2026, 12, 10, 20, 0, 0, 0, time.UTC)

// markPath and workPath name the marker copy and work/ in path's private
// directory.
func markPath(path string) string {
	return filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".bolttable", "install.mark")
}

func workPath(path string) string {
	return filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".bolttable", "work")
}

// markerJSON is the install marker's record.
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

// plant writes p's state under path's lease, released before it returns.
func plant(t *testing.T, path string, p install) {
	t.Helper()
	privateDir(t, filepath.Dir(path))
	if p.live != "" {
		if err := os.WriteFile(path, []byte(p.live), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	l, err := bolttable.TryLockPath(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := l.Release(); err != nil {
			t.Fatal(err)
		}
	}()
	if p.staged != "" {
		name, err := l.WorkFile("stage")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(p.staged), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if p.mark != nil {
		if err := l.MarkInstall(p.mark); err != nil {
			t.Fatal(err)
		}
	}
}

// stageName draws a WorkFile("stage") name for path without a file.
func stageName(t *testing.T, path string) string {
	t.Helper()
	privateDir(t, filepath.Dir(path))
	l, err := bolttable.TryLockPath(path, nil)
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

// reachWarnings counts the bolttable.file.reachable records of buf, those
// about file alone when file is not empty.
func reachWarnings(t *testing.T, buf *bytes.Buffer, file string) int {
	t.Helper()
	n := 0
	for line := range strings.Lines(buf.String()) {
		var r struct{ Msg, File string }
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("a log line that is no JSON record: %q", line)
		}
		if r.Msg == "bolttable.file.reachable" && (file == "" || r.File == file) {
			n++
		}
	}
	return n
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

// wantFinishCalls checks the Install calls r recorded, in order, and
// that no recorded call names a path inside a private directory: the
// finish names a staged file only by the marker's base name.
func wantFinishCalls(t *testing.T, r *recordingOps, want ...string) {
	t.Helper()
	var got []string
	for _, c := range r.recorded() {
		if strings.HasPrefix(c, "install ") {
			got = append(got, c)
		}
		if strings.Contains(c, ".bolttable") {
			t.Errorf("call %q names a private-directory path", c)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("finish calls %q, want %q", got, want)
	}
}

func TestOpenOfflineFinishesInstall(t *testing.T) {
	t.Run("no marker: nothing finished, work emptied", func(t *testing.T) {
		c := validConfig(t)
		plant(t, c.Accounts.Path, install{live: "old accounts", staged: "left by a crash"})
		rec := recordOps(t)
		o := openOffline(t, c)
		if out, ok := o.Finished(); ok {
			t.Errorf("Finished() = %+v, true with no marker", out)
		}
		wantFile(t, c.Accounts.Path, "old accounts")
		wantEmptyWork(t, c.Accounts.Path)
		wantFinishCalls(t, rec)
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
		wantFinishCalls(t, rec, "install "+a, "install "+p)
	})

	t.Run("a marker its group can read: installed, the marker cleared", func(t *testing.T) {
		c := validConfig(t)
		a, p := stageName(t, c.Accounts.Path), stageName(t, c.Product.Path)
		mark := markerJSON(t, "restore", map[Part]string{PartAccounts: a, PartProduct: p}, nil)
		plantNamed(t, c.Accounts.Path, a, "new accounts", "old accounts", mark)
		plantNamed(t, c.Product.Path, p, "new product", "old product", mark)
		for _, path := range []string{c.Accounts.Path, c.Product.Path} {
			if err := os.Chmod(markPath(path), 0o640); err != nil {
				t.Fatal(err)
			}
		}
		o := openOffline(t, c)
		wantFinished(t, o, false, OpRestore, PartAccounts, PartProduct)
		wantFile(t, c.Accounts.Path, "new accounts")
		wantFile(t, c.Product.Path, "new product")
		wantAbsent(t, markPath(c.Accounts.Path))
		wantAbsent(t, markPath(c.Product.Path))
	})
	for _, part := range Parts() {
		t.Run("the "+string(part)+" marker its group can read warns on the config's logger", func(t *testing.T) {
			c := validConfig(t)
			var logged, stray bytes.Buffer
			c.Logger = slog.New(slog.NewJSONHandler(&logged, nil))
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&stray, nil)))
			t.Cleanup(func() { slog.SetDefault(prev) })
			a, p := stageName(t, c.Accounts.Path), stageName(t, c.Product.Path)
			mark := markerJSON(t, "restore", map[Part]string{PartAccounts: a, PartProduct: p}, nil)
			plantNamed(t, c.Accounts.Path, a, "new accounts", "old accounts", mark)
			plantNamed(t, c.Product.Path, p, "new product", "old product", mark)
			if err := os.Chmod(markPath(c.part(part).Path), 0o640); err != nil {
				t.Fatal(err)
			}
			openOffline(t, c)
			if n := reachWarnings(t, &logged, "install_mark"); n != 1 {
				t.Errorf("%d install mark warnings on OfflineConfig.Logger, want one:\n%s", n, logged.String())
			}
			if n := reachWarnings(t, &stray, ""); n != 0 {
				t.Errorf("%d reach warnings on slog.Default, want none:\n%s", n, stray.String())
			}
		})
	}
	t.Run("the finish calls no part's Op", func(t *testing.T) {
		c := validConfig(t)
		calls := 0
		op := func() bolttable.Op {
			calls++
			return bolttable.Op{Now: time.Now()}
		}
		c.Accounts.Op, c.Product.Op = op, op
		a, p := stageName(t, c.Accounts.Path), stageName(t, c.Product.Path)
		mark := markerJSON(t, "restore", map[Part]string{PartAccounts: a, PartProduct: p}, nil)
		plantNamed(t, c.Accounts.Path, a, "new accounts", "old accounts", mark)
		plantNamed(t, c.Product.Path, p, "new product", "old product", mark)
		o := openOffline(t, c)
		wantFinished(t, o, false, OpRestore, PartAccounts, PartProduct)
		if calls != 0 {
			t.Errorf("OpenOffline called a part's Op %d times; its finish opens no write transaction", calls)
		}
	})

	t.Run("a staged file already renamed is not installed again", func(t *testing.T) {
		c := validConfig(t)
		a, p := stageName(t, c.Accounts.Path), stageName(t, c.Product.Path)
		mark := markerJSON(t, "restore", map[Part]string{PartAccounts: a, PartProduct: p}, nil)
		plant(t, c.Accounts.Path, install{live: "new accounts", mark: mark})
		plantNamed(t, c.Product.Path, p, "new product", "old product", mark)
		rec := recordOps(t)
		o := openOffline(t, c)
		wantFinished(t, o, false, OpRestore, PartAccounts, PartProduct)
		wantFile(t, c.Accounts.Path, "new accounts")
		wantFile(t, c.Product.Path, "new product")
		wantAbsent(t, markPath(c.Accounts.Path))
		wantFinishCalls(t, rec, "install "+a, "install "+p)
	})

	t.Run("a removal the marker names is made", func(t *testing.T) {
		c := validConfig(t)
		a := stageName(t, c.Accounts.Path)
		mark := markerJSON(t, "reset", map[Part]string{PartAccounts: a}, []Part{PartProduct})
		plantNamed(t, c.Accounts.Path, a, "empty accounts", "old accounts", mark)
		plant(t, c.Product.Path, install{live: "old product", mark: mark})
		rec := recordOps(t)
		o := openOffline(t, c)
		wantFinished(t, o, false, OpReset, PartAccounts, PartProduct)
		wantFile(t, c.Accounts.Path, "empty accounts")
		wantAbsent(t, c.Product.Path)
		wantAbsent(t, markPath(c.Product.Path))
		wantFinishCalls(t, rec, "install "+a)
	})

	t.Run("product's copy alone is finished by clearing it", func(t *testing.T) {
		c := validConfig(t)
		a, p := stageName(t, c.Accounts.Path), stageName(t, c.Product.Path)
		mark := markerJSON(t, "restore", map[Part]string{PartAccounts: a, PartProduct: p}, nil)
		plant(t, c.Accounts.Path, install{live: "new accounts"})
		plant(t, c.Product.Path, install{live: "new product", mark: mark})
		rec := recordOps(t)
		o := openOffline(t, c)
		wantFinished(t, o, false, OpRestore, PartAccounts, PartProduct)
		wantFile(t, c.Accounts.Path, "new accounts")
		wantFile(t, c.Product.Path, "new product")
		wantAbsent(t, markPath(c.Product.Path))
		wantFinishCalls(t, rec, "install "+a, "install "+p)
	})

	t.Run("accounts' copy alone is abandoned with nothing installed", func(t *testing.T) {
		c := validConfig(t)
		a, p := stageName(t, c.Accounts.Path), stageName(t, c.Product.Path)
		mark := markerJSON(t, "restore", map[Part]string{PartAccounts: a, PartProduct: p}, nil)
		plantNamed(t, c.Accounts.Path, a, "new accounts", "old accounts", mark)
		plantNamed(t, c.Product.Path, p, "new product", "old product", nil)
		rec := recordOps(t)
		o := openOffline(t, c)
		wantFinished(t, o, true, OpRestore, PartAccounts, PartProduct)
		wantFile(t, c.Accounts.Path, "old accounts")
		wantFile(t, c.Product.Path, "old product")
		wantAbsent(t, markPath(c.Accounts.Path))
		wantEmptyWork(t, c.Accounts.Path)
		wantEmptyWork(t, c.Product.Path)
		wantFinishCalls(t, rec)
	})

	damaged := []struct {
		name              string
		accounts, product func(t *testing.T, c OfflineConfig) []byte
		// tamper damages accounts' planted copy on disk; nil for none.
		tamper func(t *testing.T, mark string)
	}{
		{"copies that differ", func(t *testing.T, c OfflineConfig) []byte {
			return markerJSON(t, "restore", map[Part]string{PartAccounts: stageName(t, c.Accounts.Path)}, nil)
		}, func(t *testing.T, c OfflineConfig) []byte {
			return markerJSON(t, "reset", map[Part]string{PartAccounts: stageName(t, c.Accounts.Path)}, nil)
		}, nil},
		{"a copy that does not decode", func(*testing.T, OfflineConfig) []byte {
			return []byte(`{"format":1`)
		}, func(*testing.T, OfflineConfig) []byte { return []byte(`{"format":1`) }, nil},
		{"accounts' copy alone naming a file outside work", func(t *testing.T, _ OfflineConfig) []byte {
			return markerJSON(t, "restore", map[Part]string{PartAccounts: "../accounts.db"}, nil)
		}, nil, nil},
		{"a copy over 4 KiB", validMark, nil, func(t *testing.T, mark string) {
			if err := os.WriteFile(mark, bytes.Repeat([]byte{'{'}, 4<<10+1), 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{"a copy that is a symlink", validMark, nil, func(t *testing.T, mark string) {
			target := filepath.Join(filepath.Dir(mark), "work", "elsewhere")
			if err := os.Rename(mark, target); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, mark); err != nil {
				t.Fatal(err)
			}
		}},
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
			if tc.tamper != nil {
				tc.tamper(t, markPath(c.Accounts.Path))
			}
			am, _ = os.ReadFile(markPath(c.Accounts.Path))
			_, err := OpenOffline(t.Context(), c)
			if !errors.Is(err, ErrDamaged) {
				t.Fatalf("error %v, want ErrDamaged", err)
			}
			wantNoPath(t, err, c)
			for _, part := range []string{string(PartAccounts), string(PartProduct)} {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("error %q does not name the part %s", err, part)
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

func TestOpenOfflineStagedEntryDamaged(t *testing.T) {
	kinds := map[string]func(t *testing.T, staged string){
		"a directory": func(t *testing.T, staged string) {
			if err := os.Mkdir(staged, 0o700); err != nil {
				t.Fatal(err)
			}
		},
		"a symlink to nothing": func(t *testing.T, staged string) {
			if err := os.Symlink(filepath.Join(filepath.Dir(staged), "elsewhere"), staged); err != nil {
				t.Fatal(err)
			}
		},
		"a symlink to a regular file": func(t *testing.T, staged string) {
			target := filepath.Join(filepath.Dir(staged), "elsewhere")
			if err := os.WriteFile(target, []byte("new product"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, staged); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, plantKind := range kinds {
		t.Run("product's staged name is "+name, func(t *testing.T) {
			c := validConfig(t)
			a, p := stageName(t, c.Accounts.Path), stageName(t, c.Product.Path)
			mark := markerJSON(t, "restore", map[Part]string{PartAccounts: a, PartProduct: p}, nil)
			plantNamed(t, c.Accounts.Path, a, "new accounts", "old accounts", mark)
			plant(t, c.Product.Path, install{live: "old product", mark: mark})
			staged := filepath.Join(workPath(c.Product.Path), p)
			plantKind(t, staged)
			o, err := OpenOffline(t.Context(), c)
			if !errors.Is(err, ErrDamaged) || o != nil {
				t.Fatalf("OpenOffline = %v, %v, want a nil Offline and ErrDamaged", o, err)
			}
			if errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("error %v matches bolttable.ErrMisuse, want the damage alone", err)
			}
			wantNoPath(t, err, c)
			if !strings.Contains(err.Error(), string(PartProduct)) || strings.Contains(err.Error(), p) {
				t.Errorf("error %q, want the part %s and not the staged name %s", err, PartProduct, p)
			}
			if strings.Contains(err.Error(), ".bolttable") {
				t.Errorf("error %q names a private-directory path", err)
			}
			wantFile(t, c.Product.Path, "old product")
			for _, path := range []string{c.Accounts.Path, c.Product.Path} {
				if _, err := os.Lstat(markPath(path)); err != nil {
					t.Errorf("%s's marker copy: %v, want it standing", path, err)
				}
				if holdsLease(t, path) {
					t.Errorf("%s: lease still held after the refusal", path)
				}
			}
		})
	}
}

// TestOpenOfflineRecoveryFailures fails each file operation of a recovery
// in turn: OpenOffline answers the failure, naming no path, with every
// lease released, a failure before the marker is cleared leaves the
// marker and the staged file standing, and the next OpenOffline finishes
// the install.
func TestOpenOfflineRecoveryFailures(t *testing.T) {
	cases := []struct {
		name string
		call func(c OfflineConfig, a, p string) string
		// staged is the part whose staged file the failure leaves in work/
		// ("" for none).
		staged Part
		// reset plants a reset that stages accounts and removes product.
		reset, beforeClear bool
		// foreign marks an operating system call, whose failure is
		// injected naming the file it acts on.
		foreign bool
	}{
		{"accounts' install", func(_ OfflineConfig, a, _ string) string { return "install " + a }, PartAccounts, false, true, false},
		{"product's install", func(_ OfflineConfig, _, p string) string { return "install " + p }, PartProduct, false, true, false},
		{"product's removal", func(c OfflineConfig, _, _ string) string { return "removeLive " + c.Product.Path }, "", true, true, true},
		{"the first marker clear", func(OfflineConfig, string, string) string { return "clearInstall" }, "", false, true, false},
		{"emptying work", func(OfflineConfig, string, string) string { return "clearWork" }, "", false, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := validConfig(t)
			a, p := stageName(t, c.Accounts.Path), stageName(t, c.Product.Path)
			files, remove, op := map[Part]string{PartAccounts: a, PartProduct: p}, []Part(nil), "restore"
			if tc.reset {
				files, remove, op = map[Part]string{PartAccounts: a}, []Part{PartProduct}, "reset"
			}
			mark := markerJSON(t, op, files, remove)
			plantNamed(t, c.Accounts.Path, a, "new accounts", "old accounts", mark)
			if tc.reset {
				plant(t, c.Product.Path, install{live: "old product", mark: mark})
			} else {
				plantNamed(t, c.Product.Path, p, "new product", "old product", mark)
			}
			var injected error = syscall.EIO
			if tc.foreign {
				injected = &fs.PathError{Op: "remove", Path: c.Product.Path, Err: syscall.EIO}
			}
			rec := recordOps(t)
			rec.fail[tc.call(c, a, p)] = injected
			o, err := OpenOffline(t.Context(), c)
			if !errors.Is(err, syscall.EIO) || o != nil {
				t.Fatalf("OpenOffline = %v, %v, want a nil Offline and the injected errno", o, err)
			}
			wantNoPath(t, err, c)
			for _, path := range []string{c.Accounts.Path, c.Product.Path} {
				if holdsLease(t, path) {
					t.Errorf("%s: lease still held after the failure", path)
				}
			}
			if tc.beforeClear {
				for _, path := range []string{c.Accounts.Path, c.Product.Path} {
					if _, err := os.Lstat(markPath(path)); err != nil {
						t.Errorf("%s's marker copy: %v, want it standing", path, err)
					}
				}
				switch tc.staged {
				case PartAccounts:
					wantFile(t, filepath.Join(workPath(c.Accounts.Path), a), "new accounts")
				case PartProduct:
					wantFile(t, filepath.Join(workPath(c.Product.Path), p), "new product")
				}
			} else if want := "finished the interrupted restore " + installID; !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not report %q", err, want)
			}
			delete(rec.fail, tc.call(c, a, p))
			o = openOffline(t, c)
			if tc.beforeClear {
				wantFinished(t, o, false, Op(op), PartAccounts, PartProduct)
			} else if out, ok := o.Finished(); ok {
				t.Errorf("Finished() = %+v after the install was finished", out)
			}
			wantFile(t, c.Accounts.Path, "new accounts")
			if tc.reset {
				wantAbsent(t, c.Product.Path)
			} else {
				wantFile(t, c.Product.Path, "new product")
			}
			for _, path := range []string{c.Accounts.Path, c.Product.Path} {
				wantAbsent(t, markPath(path))
				wantEmptyWork(t, path)
			}
		})
	}
}

// TestOpenOfflineRemovalRefused projects a real filesafe refusal, whose
// error carries the refused name.
func TestOpenOfflineRemovalRefused(t *testing.T) {
	c := validConfig(t)
	a := stageName(t, c.Accounts.Path)
	mark := markerJSON(t, "reset", map[Part]string{PartAccounts: a}, []Part{PartProduct})
	plantNamed(t, c.Accounts.Path, a, "new accounts", "old accounts", mark)
	plant(t, c.Product.Path, install{mark: mark})
	if err := os.Mkdir(c.Product.Path, 0o700); err != nil {
		t.Fatal(err)
	}
	o, err := OpenOffline(t.Context(), c)
	if !errors.Is(err, filesafe.ErrNotRegular) || o != nil {
		t.Fatalf("OpenOffline = %v, %v, want a nil Offline and filesafe.ErrNotRegular", o, err)
	}
	if name, ok := filesafe.FailedName(err); ok {
		t.Errorf("error %v answers the refused name %q", err, name)
	}
	wantNoPath(t, err, c)
	if base := filepath.Base(c.Product.Path); strings.Contains(fmt.Sprintf("%v %+v", err, err), base) {
		t.Errorf("error %v names %s", err, base)
	}
	if fi, err := os.Lstat(c.Product.Path); err != nil || !fi.IsDir() {
		t.Errorf("product's path: %v, want the directory standing", err)
	}
	if err := os.Remove(c.Product.Path); err != nil {
		t.Fatal(err)
	}
	o = openOffline(t, c)
	wantFinished(t, o, false, Op("reset"), PartAccounts, PartProduct)
	wantFile(t, c.Accounts.Path, "new accounts")
	wantAbsent(t, c.Product.Path)
}

// validMark answers a well-formed marker staging accounts.
func validMark(t *testing.T, c OfflineConfig) []byte {
	return markerJSON(t, "restore", map[Part]string{PartAccounts: stageName(t, c.Accounts.Path)}, nil)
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
