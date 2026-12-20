package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
	gofilesafe "github.com/cplieger/go/filesafe"
)

func reachLines(t *testing.T, rec *recorder, dir string) map[string][]string {
	t.Helper()
	got := map[string][]string{}
	for _, r := range rec.all() {
		if strings.HasPrefix(r.Message, "filesafe: private") {
			t.Errorf("a second warning, filesafe's: %s", r.Message)
		}
		if r.Message != "bolttable.file.reachable" {
			continue
		}
		if r.Level != slog.LevelWarn {
			t.Errorf("level %v, want WARN", r.Level)
		}
		a := attrs(r)
		for k, v := range a {
			if strings.Contains(v.String(), dir) {
				t.Errorf("field %s = %q names the fixture's path", k, v.String())
			}
		}
		got[a["file"].String()] = append(got[a["file"].String()], a["reach"].String())
	}
	return got
}

// reachOf is how a warning renders who else can reach the fixture at
// path, or why it cannot be read, so the call's own error is the one
// reported.
func reachOf(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return err.Error()
	}
	defer func() { _ = f.Close() }()
	r, err := gofilesafe.ReachOf(f)
	if err != nil || r == nil {
		return fmt.Sprintf("ReachOf = %v, %v", r, err)
	}
	return r.String()
}

var unproven = (&gofilesafe.Reach{Kind: gofilesafe.ReachUnproven}).String()

// notStored stands for a filesystem that keeps a mode of its own: the new
// file comes out readable by its group, and the mode is reported not
// stored.
func notStored(f *os.File, _ os.FileMode) (os.FileMode, error) {
	if err := f.Chmod(0o640); err != nil {
		return 0, err
	}
	return 0o640, fmt.Errorf("%w: the test's filesystem", gofilesafe.ErrModeNotStored)
}

// chmodRefused stands for a filesystem that refuses the chmod.
func chmodRefused(*os.File, os.FileMode) (os.FileMode, error) { return 0, syscall.EPERM }

func chmodPath(t *testing.T, path string, m os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, m); err != nil {
		t.Fatal(err)
	}
}

// reachableStore is a closed store whose private directory, work/ and
// copies/ its group can enter, and the reach of each by its file.
func reachableStore(t *testing.T) (path string, reach map[string]string) {
	t.Helper()
	path = newStore(t)
	private := privateOf(path)
	reach = map[string]string{}
	for file, dir := range map[string]string{"private_dir": private, "work": filepath.Join(private, "work"), "copies": filepath.Join(private, "copies")} {
		chmodPath(t, dir, 0o770)
		reach[file] = reachOf(dir)
	}
	return path, reach
}

// reachableCopies is a closed store whose copies/ its group can enter,
// and that folder's reach.
func reachableCopies(t *testing.T) (path, reach string) {
	t.Helper()
	path = newStore(t)
	copies := filepath.Join(privateOf(path), "copies")
	chmodPath(t, copies, 0o770)
	return path, reachOf(copies)
}

// only keeps the files of reach a call opens.
func only(reach map[string]string, files ...string) map[string]string {
	out := map[string]string{}
	for _, f := range files {
		out[f] = reach[f]
	}
	return out
}

func TestReachIsReportedNotRefused(t *testing.T) {
	type want map[string]string
	cases := []struct {
		name string
		run  func(t *testing.T, l *slog.Logger) (want, error)
	}{
		{"the data file at a writable open", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			chmodPath(t, path, 0o640)
			o := storeOptions()
			o.Logger = l
			db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
			if err == nil {
				closeDB(t, db)
			}
			return want{"data": reachOf(path)}, err
		}},
		{"the data file at OpenReadOnly", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			chmodPath(t, path, 0o640)
			db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{Logger: l})
			if err == nil {
				err = db.Close(closeContext(t))
			}
			return want{"data": reachOf(path)}, err
		}},
		{"the live file a copy reads", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			chmodPath(t, path, 0o640)
			_, err := holdLock(t, path, l).TakeCopy(t.Context(), gen)
			return want{"data": reachOf(path)}, err
		}},
		{"the install mark", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			lock := holdLock(t, path, l)
			if err := lock.MarkInstall([]byte("r")); err != nil {
				t.Fatal(err)
			}
			mark := filepath.Join(privateOf(path), "install.mark")
			chmodPath(t, mark, 0o640)
			record, ok, err := lock.InstallMark()
			if err == nil && (!ok || string(record) != "r") {
				t.Errorf("InstallMark = %q, %v, want the mark's record", record, ok)
			}
			return want{"install_mark": reachOf(mark)}, err
		}},
		{"a new data file whose mode the filesystem did not store", func(t *testing.T, l *slog.Logger) (want, error) {
			t.Cleanup(bolttable.SetEnforceMode(notStored))
			path := filepath.Join(t.TempDir(), "x.db")
			o := storeOptions()
			o.Logger = l
			db, err := bolttable.Create(t.Context(), path, storeSchema(t), o, nil)
			if err == nil {
				closeDB(t, db)
			}
			return want{"data": reachOf(path)}, err
		}},
		{"a new data file whose chmod the filesystem refused", func(t *testing.T, l *slog.Logger) (want, error) {
			t.Cleanup(bolttable.SetEnforceMode(chmodRefused))
			o := storeOptions()
			o.Logger = l
			db, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), storeSchema(t), o, nil)
			if err == nil {
				closeDB(t, db)
			}
			return want{"data": unproven}, err
		}},
		{"a new install mark whose mode the filesystem did not store", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			lock := holdLock(t, path, l)
			t.Cleanup(bolttable.SetEnforceMode(notStored))
			err := lock.MarkInstall([]byte("r"))
			return want{"install_mark": reachOf(filepath.Join(privateOf(path), "install.mark"))}, err
		}},
		{"a listing of copies", func(t *testing.T, l *slog.Logger) (want, error) {
			path, copies := reachableCopies(t)
			_, err := bolttable.Copies(path, l)
			return want{"copies": copies}, err
		}},
		{"a listing of copies whose private directory is reachable too", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			_, err := bolttable.Copies(path, l)
			return only(reach, "private_dir", "copies"), err
		}},
		{"two listings of copies with no logger, each on the default of its call", func(t *testing.T, l *slog.Logger) (want, error) {
			path, copies := reachableCopies(t)
			first, firstLogger := newRecorder()
			setDefaultLogger(t, firstLogger)
			if _, err := bolttable.Copies(path, nil); err != nil {
				t.Fatal(err)
			}
			if got := reachLines(t, first, filepath.Dir(t.TempDir())); len(got) != 1 || len(got["copies"]) != 1 {
				t.Errorf("the first listing's lines %v on its default, want one about copies", got)
			}
			setDefaultLogger(t, l)
			_, err := bolttable.Copies(path, nil)
			return want{"copies": copies}, err
		}},
		{"a fresh work name", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			chmodPath(t, privateOf(path), 0o770)
			_, err := holdLock(t, path, l).WorkFile("new")
			return want{"private_dir": reachOf(privateOf(path))}, err
		}},
		{"a read of the install mark through a Lock from LockPath", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			lock, err := bolttable.LockPath(t.Context(), path, l)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = lock.Release() })
			_, _, err = lock.InstallMark()
			return only(reach, "private_dir"), err
		}},
		{"a read of the install mark through a Lock from TryLockPath with no logger", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			stray := setDefaultLogger(t, l)
			lock := holdLock(t, path, nil)
			slog.SetDefault(stray)
			_, _, err := lock.InstallMark()
			return only(reach, "private_dir"), err
		}},
		{"a read of the install mark through a Lock from LockPath with no logger", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			stray := setDefaultLogger(t, l)
			lock, err := bolttable.LockPath(t.Context(), path, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = lock.Release() })
			slog.SetDefault(stray)
			_, _, err = lock.InstallMark()
			return only(reach, "private_dir"), err
		}},
		{"a prune of copies", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			lock := holdLock(t, path, l)
			return only(reach, "private_dir", "copies"), lock.PruneCopies(1)
		}},
		{"a clean-up of work/", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			lock := holdLock(t, path, l)
			return only(reach, "private_dir", "work", "copies"), lock.ClearWork()
		}},
		{"a read of the install mark", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			lock := holdLock(t, path, l)
			_, _, err := lock.InstallMark()
			return only(reach, "private_dir"), err
		}},
		{"a clear of the install mark", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			lock := holdLock(t, path, l)
			return only(reach, "private_dir"), lock.ClearInstall()
		}},
		{"the layout rewrite", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			lock := holdLock(t, path, l)
			return only(reach, "private_dir"), seam.RewriteLayout(lock, 0)
		}},
	}
	for _, sub := range []string{"", "work", "copies"} {
		cases = append(cases, struct {
			name string
			run  func(t *testing.T, l *slog.Logger) (want, error)
		}{"a found private directory ." + sub + " its group can enter, at Create", func(t *testing.T, l *slog.Logger) (want, error) {
			dir := t.TempDir()
			target := filepath.Join(dir, ".x.db.bolttable", sub)
			if err := os.MkdirAll(target, 0o700); err != nil {
				t.Fatal(err)
			}
			chmodPath(t, target, 0o770)
			o := storeOptions()
			o.Logger = l
			db, err := bolttable.Create(t.Context(), filepath.Join(dir, "x.db"), storeSchema(t), o, nil)
			if err == nil {
				closeDB(t, db)
			}
			if m := mode(t, target); m != os.ModeDir|0o770 {
				t.Errorf("mode %v, want the found 0770 kept", m)
			}
			file := sub
			if file == "" {
				file = "private_dir"
			}
			return want{file: reachOf(target)}, err
		}})
	}
	cases = append(cases, struct {
		name string
		run  func(t *testing.T, l *slog.Logger) (want, error)
	}{"a private directory whose mode the filesystem did not store, at Create", func(t *testing.T, l *slog.Logger) (want, error) {
		t.Cleanup(bolttable.SetEnsurePrivateDir(func(root *os.Root, name string, opts ...gofilesafe.PrivateDirOption) (gofilesafe.PrivateDirResult, error) {
			res, err := gofilesafe.EnsurePrivateDirInRoot(root, name, opts...)
			if err == nil && name == "work" {
				res.Reach = &gofilesafe.Reach{Kind: gofilesafe.ReachUnproven}
			}
			return res, err
		}))
		o := storeOptions()
		o.Logger = l
		db, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), storeSchema(t), o, nil)
		if err == nil {
			closeDB(t, db)
		}
		return want{"work": unproven}, err
	}})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			strayRec, stray := newRecorder()
			setDefaultLogger(t, stray)
			rec, logger := newRecorder()
			w, err := c.run(t, logger)
			if err != nil {
				t.Fatalf("= %v, want nil: who else can reach a file is reported, never refused", err)
			}
			if s := reachLines(t, strayRec, filepath.Dir(t.TempDir())); len(s) != 0 {
				t.Errorf("bolttable.file.reachable lines %v on slog.Default, want each on the call's logger", s)
			}
			got := reachLines(t, rec, filepath.Dir(t.TempDir()))
			if len(got) != len(w) {
				t.Errorf("bolttable.file.reachable lines %v, want one for each of %v", got, w)
			}
			for file, reach := range w {
				if g := got[file]; len(g) != 1 || g[0] != reach {
					t.Errorf("file %s: reach %q, want exactly one %q", file, g, reach)
				}
			}
		})
	}
}

// TestNewFileModeFailureOtherThanEPERMRefuses keeps a mode request's other
// failures refusals: only a mode not stored and chmod's EPERM are reported.
func TestNewFileModeFailureOtherThanEPERMRefuses(t *testing.T) {
	t.Cleanup(bolttable.SetEnforceMode(func(*os.File, os.FileMode) (os.FileMode, error) { return 0, syscall.EACCES }))
	opened, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), storeSchema(t), storeOptions(), nil)
	closeIfOpen(t, opened)
	if !errors.Is(err, syscall.EACCES) {
		t.Errorf("Create = %v, want it refused with EACCES", err)
	}
}

func TestPathReachGrantIsWidest(t *testing.T) {
	const (
		user, group, owning, everyone = gofilesafe.PrincipalNamedUser, gofilesafe.PrincipalNamedGroup, gofilesafe.PrincipalOwningGroup, gofilesafe.PrincipalEveryone
		groupBits, otherBits          = gofilesafe.PrincipalGroupBits, gofilesafe.PrincipalOtherBits
	)
	for _, c := range []struct {
		name  string
		reach gofilesafe.Reach
		want  string
	}{
		{"the mode's group bits", gofilesafe.Reach{Kind: gofilesafe.ReachFile, Principals: groupBits}, "group"},
		{"the mode's other bits over its group bits", gofilesafe.Reach{Kind: gofilesafe.ReachDir, Principals: groupBits | otherBits}, "other"},
		{"a named user's entry", gofilesafe.Reach{Kind: gofilesafe.ReachFile, Principals: user}, "acl_user"},
		{"a named group's entry over a named user's", gofilesafe.Reach{Kind: gofilesafe.ReachFile, Principals: user | group}, "acl_group"},
		{"the owning group's entry", gofilesafe.Reach{Kind: gofilesafe.ReachDir, Principals: owning}, "acl_group"},
		{"everyone's entry over a group's and a user's", gofilesafe.Reach{Kind: gofilesafe.ReachFile, Principals: user | owning | everyone}, "acl_everyone"},
		{"unproven whatever its classes", gofilesafe.Reach{Kind: gofilesafe.ReachUnproven, Principals: groupBits | everyone}, "unproven"},
		{"unproven with no class", gofilesafe.Reach{Kind: gofilesafe.ReachUnproven}, "unproven"},
		{"unproven naming only the other bits", gofilesafe.Reach{Kind: gofilesafe.ReachUnproven, Principals: otherBits}, "unproven"},
		{"the mode's bits beside a list's entry, which filesafe never answers", gofilesafe.Reach{Kind: gofilesafe.ReachFile, Principals: otherBits | user}, "unproven"},
		{"the group bits beside everyone's entry", gofilesafe.Reach{Kind: gofilesafe.ReachDir, Principals: groupBits | everyone}, "unproven"},
		{"no class at all", gofilesafe.Reach{Kind: gofilesafe.ReachFile}, "unproven"},
		{"a class filesafe does not define", gofilesafe.Reach{Kind: gofilesafe.ReachFile, Principals: 1 << 7}, "unproven"},
	} {
		if got := bolttable.GrantOf(&c.reach); got != c.want {
			t.Errorf("%s: grant %q, want %q", c.name, got, c.want)
		}
	}
}

func reachAt(t *testing.T, kind, path string) *bolttable.PathReach {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	r, err := gofilesafe.ReachOf(f)
	if err != nil {
		t.Fatal(err)
	}
	if r == nil {
		return nil
	}
	return &bolttable.PathReach{PathKind: kind, Grant: bolttable.GrantOf(r)}
}

func wantReach(t *testing.T, path string) []bolttable.PathReach {
	t.Helper()
	var want []bolttable.PathReach
	for _, e := range []*bolttable.PathReach{reachAt(t, "lock", path+".lock"), reachAt(t, "directory", privateOf(path)), reachAt(t, "data", path)} {
		if e != nil {
			want = append(want, *e)
		}
	}
	return want
}

func grantIn(reach []bolttable.PathReach, kind string) string {
	for _, r := range reach {
		if r.PathKind == kind {
			return r.Grant
		}
	}
	return ""
}

type reporter interface {
	Report(ctx context.Context) (bolttable.Report, error)
}

func report(t *testing.T, db reporter) []bolttable.PathReach {
	t.Helper()
	r, err := db.Report(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return r.Reach
}

func TestOpenReportsTheReachOfItsPaths(t *testing.T) {
	t.Run("an owner-only store", func(t *testing.T) {
		path := newStore(t)
		if got, want := report(t, openStore(t, path)), wantReach(t, path); !slices.Equal(got, want) {
			t.Errorf("Report.Reach = %v, want %v", got, want)
		}
	})
	t.Run("a lock file, private directory and data file others can read", func(t *testing.T) {
		path := newStore(t)
		chmodPath(t, path+".lock", 0o644)
		for dir, m := range map[string]os.FileMode{privateOf(path): 0o750, filepath.Join(privateOf(path), "work"): 0o705, filepath.Join(privateOf(path), "copies"): 0o755} {
			chmodPath(t, dir, m)
		}
		chmodPath(t, path, 0o640)
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		private := privateOf(path)
		wantLines := map[string][]string{"lock": {reachOf(path + ".lock")}, "private_dir": {reachOf(private)}, "work": {reachOf(filepath.Join(private, "work"))}, "copies": {reachOf(filepath.Join(private, "copies"))}, "data": {reachOf(path)}}
		for a, x := range wantLines {
			for b, y := range wantLines {
				if a < b && slices.Equal(x, y) {
					t.Fatalf("the fixture gives %s and %s the same reach %q; the case needs each its own", a, b, x)
				}
			}
		}
		want := wantReach(t, path)
		if len(want) != 3 {
			t.Fatalf("the fixture's reach is %v, want the three paths reachable", want)
		}
		rec, l := newRecorder()
		o := storeOptions()
		o.Logger = l
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
		if err != nil {
			t.Fatal(err)
		}
		closeAtEnd(t, db)
		if got := report(t, db); len(got) != 0 {
			got[0].Grant = "changed by the caller"
		}
		again := report(t, db)
		closeDB(t, db)
		if !slices.Equal(again, want) {
			t.Errorf("Report.Reach = %v, want %v, each report its own copy", again, want)
		}
		if lines := reachLines(t, rec, filepath.Dir(path)); !maps.EqualFunc(lines, wantLines, slices.Equal) {
			t.Errorf("warnings %q, want exactly %q", lines, wantLines)
		}
		after, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0o640 || !slices.Equal(after, before) {
			t.Errorf("the data file after the open: %v, %v, same bytes %v; want 0640 and its bytes", fi, err, slices.Equal(after, before))
		}
	})
	t.Run("a new data file whose chmod the filesystem refused", func(t *testing.T) {
		t.Cleanup(bolttable.SetEnforceMode(chmodRefused))
		db, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), storeSchema(t), storeOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		closeAtEnd(t, db)
		got := report(t, db)
		closeDB(t, db)
		if !slices.Contains(got, bolttable.PathReach{PathKind: "data", Grant: "unproven"}) {
			t.Errorf("Report.Reach = %v, want the data file unproven", got)
		}
	})
	t.Run("a Live's report", func(t *testing.T) {
		path, s, _ := liveStore(t)
		chmodPath(t, path, 0o644)
		l := newLive(t, path, s, storeOptions())
		if err := l.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		first, want := report(t, l), wantReach(t, path)
		if !slices.Equal(first, want) {
			t.Errorf("Live.Report's Reach = %v, want %v", first, want)
		}
		before := want
		chmodPath(t, path+".lock", 0o644)
		chmodPath(t, path, 0o640)
		want = wantReach(t, path)
		for _, kind := range []string{"lock", "data"} {
			if grantIn(before, kind) == grantIn(want, kind) {
				t.Fatalf("the fixture's %s grant stayed %q; the case needs both grants to change", kind, grantIn(want, kind))
			}
		}
		if err := l.Reopen(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		if got := report(t, l); !slices.Equal(got, want) {
			t.Errorf("Live.Report's Reach after a reopen = %v, want %v, read afresh", got, want)
		}
	})
	t.Run("an open that adopts a Lock", func(t *testing.T) {
		path := newStore(t)
		chmodPath(t, path+".lock", 0o644)
		o := storeOptions()
		o.Lock = holdLock(t, path, nil)
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
		if err != nil {
			t.Fatal(err)
		}
		closeAtEnd(t, db)
		got := report(t, db)
		closeDB(t, db)
		if want := wantReach(t, path); !slices.Equal(got, want) || !slices.ContainsFunc(got, func(r bolttable.PathReach) bool { return r.PathKind == "lock" }) {
			t.Errorf("Report.Reach = %v, want %v with the adopted lease's lock file", got, want)
		}
	})
}

func createWithEnsure(t *testing.T, fake *gofilesafe.Reach, mode os.FileMode) (private string, warned []string, listed []bolttable.PathReach) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.db")
	private = privateOf(path)
	t.Cleanup(bolttable.SetEnsurePrivateDir(func(root *os.Root, name string, opts ...gofilesafe.PrivateDirOption) (gofilesafe.PrivateDirResult, error) {
		res, err := gofilesafe.EnsurePrivateDirInRoot(root, name, opts...)
		if err != nil || name != filepath.Base(private) {
			return res, err
		}
		if mode != 0 {
			if err := root.Chmod(name, mode); err != nil {
				return res, err
			}
		}
		res.Reach = fake
		return res, nil
	}))
	rec, l := newRecorder()
	o := storeOptions()
	o.Logger = l
	db, err := bolttable.Create(t.Context(), path, storeSchema(t), o, nil)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	listed = slices.DeleteFunc(report(t, db), func(r bolttable.PathReach) bool { return r.PathKind != "directory" })
	closeDB(t, db)
	return private, reachLines(t, rec, filepath.Dir(path))["private_dir"], listed
}

func ownerOnlyFixture(t *testing.T, private string) {
	t.Helper()
	if r := reachAt(t, "directory", private); r != nil {
		t.Fatalf("a new private directory reads %v on this filesystem; the case needs it owner-only", r)
	}
}

func TestOpenedProofDecidesThePrivateDirectoryReach(t *testing.T) {
	t.Run("a wider reach the ensure saw and the opened directory does not show", func(t *testing.T) {
		private, warned, listed := createWithEnsure(t, &gofilesafe.Reach{Kind: gofilesafe.ReachDir, Principals: gofilesafe.PrincipalOtherBits}, 0)
		ownerOnlyFixture(t, private)
		if len(warned) != 0 || len(listed) != 0 {
			t.Errorf("warnings %q and Report.Reach %v, want none: the opened directory's proof wins", warned, listed)
		}
	})
	t.Run("an unproven create the opened directory cannot contradict", func(t *testing.T) {
		private, warned, listed := createWithEnsure(t, &gofilesafe.Reach{Kind: gofilesafe.ReachUnproven}, 0)
		ownerOnlyFixture(t, private)
		if want := []bolttable.PathReach{{PathKind: "directory", Grant: "unproven"}}; !slices.Equal(warned, []string{unproven}) || !slices.Equal(listed, want) {
			t.Errorf("warnings %q and Report.Reach %v, want one unproven warning and %v", warned, listed, want)
		}
	})
	t.Run("a reach the opened directory shows over an unproven create", func(t *testing.T) {
		private, warned, listed := createWithEnsure(t, &gofilesafe.Reach{Kind: gofilesafe.ReachUnproven}, 0o750)
		want := reachAt(t, "directory", private)
		if want == nil || want.Grant == "unproven" {
			t.Fatalf("the fixture's 0750 directory reads %v, want a proven reach", want)
		}
		if !slices.Equal(warned, []string{reachOf(private)}) || !slices.Equal(listed, []bolttable.PathReach{*want}) {
			t.Errorf("warnings %q and Report.Reach %v, want the proof's %q and %v", warned, listed, reachOf(private), *want)
		}
	})
}

func TestAReachProbeThatFailsReadsUnproven(t *testing.T) {
	probe := errors.New("the test's probe failed")
	path := newStore(t)
	t.Cleanup(bolttable.SetReachOf(func(*os.File) (*gofilesafe.Reach, error) { return nil, probe }))
	t.Cleanup(bolttable.SetLeaseReach(func(*gofilesafe.Lease) (*gofilesafe.Reach, error) { return nil, probe }))
	rec, l := newRecorder()
	o := storeOptions()
	o.Logger = l
	db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	got := report(t, db)
	closeDB(t, db)
	lines := reachLines(t, rec, filepath.Dir(path))
	for _, file := range []string{"lock", "data"} {
		if !slices.Contains(got, bolttable.PathReach{PathKind: file, Grant: "unproven"}) {
			t.Errorf("Report.Reach = %v, want the %s file unproven", got, file)
		}
		if !slices.Equal(lines[file], []string{unproven}) {
			t.Errorf("%s warnings %q, want one unproven", file, lines[file])
		}
	}
}
