package bolttable_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

func rowsOf(tx *bbolt.Tx, ns, id string) *bbolt.Bucket {
	return tx.Bucket([]byte(ns)).Bucket([]byte(id)).Bucket([]byte("r"))
}

// holdLock holds path's lease until the test ends.
func holdLock(t *testing.T, path string) *bolttable.Lock {
	t.Helper()
	l, err := bolttable.TryLockPath(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noErr(t, l.Release()) })
	return l
}

func copiesOf(path string) string { return filepath.Join(privateOf(path), "copies") }

func workOf(path string) string { return filepath.Join(privateOf(path), "work") }

// plant writes name in dir at 0600 with its own name as its bytes.
func plant(t *testing.T, dir, name string) {
	t.Helper()
	noErr(t, os.MkdirAll(dir, 0o700))
	noErr(t, os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600))
}

func names(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

// numbered is names without the times at which files were put aside.
func numbered(t *testing.T, dir string) []string {
	t.Helper()
	out := names(t, dir)
	for i, n := range out {
		out[i] = asideTime.ReplaceAllString(n, "$1")
	}
	slices.Sort(out)
	return out
}

var asideTime = regexp.MustCompile(`^((?:old|replaced)-\d+)-\d{8}T\d{6}Z$`)

// aside is the path of the file that the store at path put aside under name,
// such as "old-1", its time left out.
func aside(t *testing.T, path, name string) string {
	t.Helper()
	for _, n := range names(t, copiesOf(path)) {
		if asideTime.ReplaceAllString(n, "$1") == name {
			return filepath.Join(copiesOf(path), n)
		}
	}
	t.Fatalf("copies/ holds %v, want %s", names(t, copiesOf(path)), name)
	return ""
}

func fileBytes(t testing.TB, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// wantNoUpdate requires the store at path to hold before and the refused
// update to have left nothing in work/ and no copy.
func wantNoUpdate(t *testing.T, path string, before []byte) {
	t.Helper()
	if !bytes.Equal(fileBytes(t, path), before) {
		t.Error("the refused update changed the live file")
	}
	if w, c := names(t, workOf(path)), names(t, copiesOf(path)); len(w) != 0 || len(c) != 0 {
		t.Errorf("the refused update left %v in work/ and %v in copies/", w, c)
	}
}

func TestCopyNamesAreNumbered(t *testing.T) {
	t.Run("names that do not parse are skipped and kept", func(t *testing.T) {
		path := newStore(t)
		others := []string{"replaced-007", "replaced-1x", "old-3-XYZ", "old-x", "old-3-20261225", "old-3-20261225T140000Z-1"}
		for _, n := range others {
			plant(t, copiesOf(path), n)
		}
		before := fileBytes(t, path)
		noErr(t, rewrite(t, path, nil))
		if m := mode(t, aside(t, path, "replaced-1")); m != 0o600 {
			t.Errorf("the copy is %v, want a 0600 file", m)
		}
		if !bytes.Equal(fileBytes(t, aside(t, path, "replaced-1")), before) {
			t.Error("the copy is not the file from before the update")
		}
		noErr(t, rewrite(t, path, nil))
		want := append([]string{"replaced-1", "replaced-2"}, others...)
		slices.Sort(want)
		if got := numbered(t, copiesOf(path)); !slices.Equal(got, want) {
			t.Errorf("copies/ holds %v, want %v", got, want)
		}
		for _, n := range others {
			if string(fileBytes(t, filepath.Join(copiesOf(path), n))) != n {
				t.Errorf("%s changed", n)
			}
		}
	})
	t.Run("a name planted at the next number is kept and refuses the update", func(t *testing.T) {
		path := newStore(t)
		before := fileBytes(t, path)
		t.Cleanup(bolttable.SetPublishHook(func(to string) { plant(t, copiesOf(path), filepath.Base(to)) }))
		err := rewrite(t, path, nil)
		planted := aside(t, path, "replaced-1")
		fileErr(t, err, bolttable.FileData, filepath.Join(".x.db.bolttable", "copies", filepath.Base(planted)))
		if !errors.Is(err, fs.ErrExist) || !errors.Is(err, bolttable.ErrUpgrade) {
			t.Errorf("err = %v, want fs.ErrExist under ErrUpgrade", err)
		}
		if got := string(fileBytes(t, planted)); got != filepath.Base(planted) {
			t.Errorf("the planted name holds %q, want it unchanged", got)
		}
		if !bytes.Equal(fileBytes(t, path), before) {
			t.Error("the refused update changed the live file")
		}
	})
}

// TestOldFilesStay: of the files from before an update the newest always
// stays, two more for seven days, and nothing that is not one is touched.
func TestOldFilesStay(t *testing.T) {
	path := createContract(t, storedPair())
	dir := filepath.Dir(path)
	plant(t, dir, "x.db.old-1")
	plant(t, filepath.Join(dir, ".y.db.bolttable", "copies"), "old-1")
	plant(t, copiesOf(path), "notes")
	for _, n := range []string{"old-1", "old-2", "old-3"} {
		plant(t, copiesOf(path), n)
	}
	build := storedPair()
	build.tables = append(build.tables, ctable{ns: "app", id: "app.new"})
	db, _ := openUnder(t, path, build, storeOptions())
	closeDB(t, db)
	if got, want := numbered(t, copiesOf(path)), []string{"notes", "old-2", "old-3", "old-4"}; !slices.Equal(got, want) {
		t.Errorf("copies/ holds %v, want %v", got, want)
	}
	if a, b := names(t, filepath.Join(dir, ".y.db.bolttable", "copies")), names(t, dir); len(a) != 1 || !slices.Contains(b, "x.db.old-1") {
		t.Errorf("another store's copies are %v and the directory holds %v, want both files kept", a, b)
	}
	noErr(t, bolttable.PruneAt(copiesOf(path), time.Now().Add(8*24*time.Hour)))
	if got, want := numbered(t, copiesOf(path)), []string{"notes", "old-4"}; !slices.Equal(got, want) {
		t.Errorf("eight days later copies/ holds %v, want %v", got, want)
	}
}

func TestCopiesListsNewestFirst(t *testing.T) {
	path := newStore(t)
	copies := copiesOf(path)
	at := map[string]time.Time{}
	for i, n := range []string{"old-1", "old-3-20261130T091500Z", "old-20", "old-01", "old-2.tmp", "old-3-XYZ", "old-4-20261399T000000Z"} {
		plant(t, copies, n)
		mt := time.Date(2026, 12, 1, 10, i, 0, 0, time.FixedZone("CET", 3600))
		noErr(t, os.Chtimes(filepath.Join(copies, n), mt, mt))
		at[n] = mt.UTC()
	}
	got, err := bolttable.Copies(path)
	if err != nil {
		t.Fatal(err)
	}
	want := []bolttable.Copy{
		{Path: filepath.Join(copies, "old-20"), N: 20, Taken: at["old-20"]},
		{Path: filepath.Join(copies, "old-3-20261130T091500Z"), N: 3, Taken: at["old-3-20261130T091500Z"], Kept: time.Date(2026, 11, 30, 9, 15, 0, 0, time.UTC)},
		{Path: filepath.Join(copies, "old-1"), N: 1, Taken: at["old-1"]},
	}
	if !slices.Equal(got, want) {
		t.Errorf("Copies = %+v, want %+v", got, want)
	}
	t.Run("a path with no private directory", func(t *testing.T) {
		dir := t.TempDir()
		got, err := bolttable.Copies(filepath.Join(dir, "x.db"))
		if err != nil || len(got) != 0 {
			t.Errorf("Copies = %v, %v, want none", got, err)
		}
		if n := names(t, dir); len(n) != 0 {
			t.Errorf("Copies created %v", n)
		}
	})
}

// wantSpaceError answers err's *SpaceError, requiring one of an update.
func wantSpaceError(t *testing.T, err error) *bolttable.SpaceError {
	t.Helper()
	se, ok := errors.AsType[*bolttable.SpaceError](err)
	if !ok || !errors.Is(err, bolttable.ErrNoSpace) || !errors.Is(err, bolttable.ErrUpgrade) {
		t.Fatalf("the open = %v, want ErrUpgrade over a *SpaceError", err)
	}
	return se
}

func TestUpdateNeedsSpace(t *testing.T) {
	path := newStore(t)
	before := fileBytes(t, path)
	var free int64 = 1
	var dirs []string
	t.Cleanup(bolttable.SetFreeSpace(func(dir string) (int64, error) {
		dirs = append(dirs, dir)
		return free, nil
	}))
	se := wantSpaceError(t, rewrite(t, path, nil))
	if se.Op != "upgrade" || se.Free != 1 || se.Need <= 1 || se.Err != nil {
		t.Errorf("SpaceError %+v, want Op upgrade, Free 1 and no Err", se)
	}
	if !slices.Equal(dirs, []string{workOf(path)}) {
		t.Errorf("free space read for %v, want work/ once", dirs)
	}
	wantNoUpdate(t, path, before)
	need := se.Need
	free = need - 1
	if se := wantSpaceError(t, rewrite(t, path, nil)); se.Need != need || se.Free != free {
		t.Errorf("one byte short: %+v, want Need %d", se, need)
	}
	free = need
	if err := rewrite(t, path, nil); err != nil {
		t.Errorf("with the bytes it needs: %v", err)
	}
}

// TestUpdateRunsOutOfSpace: a write that runs out after the check passed
// answers the same *SpaceError fields, the free space read again.
func TestUpdateRunsOutOfSpace(t *testing.T) {
	for _, errno := range []error{syscall.ENOSPC, syscall.EDQUOT} {
		t.Run(errno.Error(), func(t *testing.T) {
			path := newStore(t)
			before := fileBytes(t, path)
			reads := 0
			t.Cleanup(bolttable.SetFreeSpace(func(string) (int64, error) {
				if reads++; reads == 1 {
					return 1 << 40, nil
				}
				return 7, nil
			}))
			t.Cleanup(bolttable.SetCopyCommitHook(func(int) error { return errno }))
			err := rewrite(t, path, nil)
			se := wantSpaceError(t, err)
			if !errors.Is(err, errno) {
				t.Errorf("the open = %v, want %v kept", err, errno)
			}
			if se.Op != "upgrade" || se.Need <= 0 || se.Free != 7 {
				t.Errorf("SpaceError Op %q, Need %d, Free %d; want upgrade, the bytes needed and the free space read again", se.Op, se.Need, se.Free)
			}
			wantNoUpdate(t, path, before)
		})
	}
}

// TestUpdateWhoseRollbackPanics: the engine of a second file whose rollback
// panicked still holds its writer lock, and the open answers all the same. It
// runs in a child process, since an open that waits for that lock never ends.
func TestUpdateWhoseRollbackPanics(t *testing.T) {
	path := newStore(t)
	before := fileBytes(t, path)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"=update-rollback-panic", childEnv+"_PATH="+path)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatal("the open never answered after its second file's rollback panicked")
	}
	if err != nil {
		t.Fatalf("child: %v: %s", err, out)
	}
	wantNoUpdate(t, path, before)
	closeDB(t, openStore(t, path))
}

func init() {
	childActions["update-rollback-panic"] = func(path string) error {
		s, err := newStoreSchema()
		if err != nil {
			return err
		}
		bolttable.SetCopyCommitHook(func(int) error { return syscall.EIO })
		bolttable.SetRollbackPanicFirst()
		o := storeOptions()
		o.DropDamaged = true
		_, err = bolttable.Open(context.Background(), path, s, o)
		if !errors.Is(err, syscall.EIO) || !errors.Is(err, bolttable.ErrUpgrade) || !slices.Equal(panicValues(err), []any{"engine rollback"}) {
			return fmt.Errorf("Open = %w, want ErrUpgrade over the commit's error joined with the rollback's panic", err)
		}
		return nil
	}
}

// endingContext is a context whose Done closes at end; Err then answers
// context.Canceled, or panics with the context when panics is set.
type endingContext struct {
	context.Context
	done   chan struct{}
	panics bool
}

func (c *endingContext) Done() <-chan struct{} { return c.done }

func (c *endingContext) Err() error {
	select {
	case <-c.done:
		if c.panics {
			panic(c)
		}
		return context.Canceled
	default:
		return nil
	}
}

func TestUpdateEndsWithItsContext(t *testing.T) {
	for _, c := range []struct {
		name   string
		panics bool
	}{{"an Err that answers context.Canceled", false}, {"an Err that panics", true}} {
		t.Run(c.name, func(t *testing.T) {
			p := newPeople(false)
			path := filepath.Join(t.TempDir(), "x.db")
			db, err := p.open(t, path)
			if err != nil {
				t.Fatal(err)
			}
			// Over one commit of the second file, so its walk begins another
			// transaction after the first commit.
			for range 20 {
				p.add(t, db, person{Name: strings.Repeat("x", 1<<20)})
			}
			closeDB(t, db)
			before := fileBytes(t, path)
			ctx := &endingContext{Context: context.Background(), done: make(chan struct{}), panics: c.panics}
			commits := 0
			t.Cleanup(bolttable.SetCopyCommitHook(func(n int) error {
				if commits = n; n == 1 {
					close(ctx.done)
				}
				return nil
			}))
			v := panicValue(func() {
				_, err = bolttable.Open(ctx, path, p.schema, bolttable.Options{Name: "app", DropDamaged: true})
			})
			wantPanic, wantErr := any(nil), context.Canceled
			if c.panics {
				wantPanic, wantErr = ctx, nil
			}
			if v != wantPanic || !errors.Is(err, wantErr) || errors.Is(err, bolttable.ErrUpgrade) {
				t.Errorf("Open = %v, panic %v; want %v, panic %v", err, v, wantErr, wantPanic)
			}
			if commits != 1 {
				t.Errorf("the update made %d commits, want none after the one that ended its context", commits)
			}
			wantNoUpdate(t, path, before)
			holdLock(t, path)
		})
	}
}

// plantShapes writes buckets nested to depth 6, an empty bucket, a bucket
// just over the engine's inline limit and a five-page value.
func plantShapes(rows *bbolt.Bucket) error {
	b := rows
	for depth := 1; depth <= 6; depth++ {
		var err error
		if b, err = b.CreateBucket(fmt.Appendf(nil, "depth-%d", depth)); err != nil {
			return err
		}
		if err := errors.Join(b.SetSequence(uint64(depth*10)), b.Put([]byte("k"), fmt.Appendf(nil, "v%d", depth))); err != nil {
			return err
		}
	}
	if _, err := rows.CreateBucket([]byte("empty")); err != nil {
		return err
	}
	wide, err := rows.CreateBucket([]byte("wide"))
	if err != nil {
		return err
	}
	for i := range 9 {
		if err := wide.Put(fmt.Appendf(nil, "w%02d", i), bytes.Repeat([]byte{byte('a' + i)}, 120)); err != nil {
			return err
		}
	}
	return rows.Put([]byte("big"), bytes.Repeat([]byte("five-page"), 5*4096/9+1))
}

// tree lists every key, value, bucket and bucket sequence below b.
func tree(b *bbolt.Bucket) map[string]string {
	out := map[string]string{}
	var walk func(at string, b *bbolt.Bucket)
	walk = func(at string, b *bbolt.Bucket) {
		out[at] = fmt.Sprintf("bucket seq %d", b.Sequence())
		_ = b.ForEach(func(k, v []byte) error {
			if v == nil {
				walk(at+"/"+string(k), b.Bucket(k))
			} else {
				out[at+"/"+string(k)] = string(v)
			}
			return nil
		})
	}
	walk("", b)
	return out
}

// lacksU is a build over storedPair's store that does not know app.u.
func lacksU() contract {
	c := storedPair()
	c.tables[1].id = "app.v"
	return c
}

// TestUpdateCopiesReachableBytesAlone: an update copies a table the build
// does not know whole, whatever its shape, and no byte of a deleted record.
func TestUpdateCopiesReachableBytesAlone(t *testing.T) {
	path := createContract(t, storedPair())
	freed := []byte("MARKER-FREED-91c2")
	var before map[string]string
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		return errors.Join(plantShapes(rowsOf(tx, "app", "app.u")), rowsOf(tx, "app", "app.u").Put([]byte("gone"), bytes.Repeat(freed, 3*4096/len(freed))))
	})
	writeEngine(t, path, func(tx *bbolt.Tx) error { return rowsOf(tx, "app", "app.u").Delete([]byte("gone")) })
	readEngine(t, path, func(tx *bbolt.Tx) error {
		before = tree(tx.Bucket([]byte("app")).Bucket([]byte("app.u")))
		return nil
	})
	if !bytes.Contains(fileBytes(t, path), freed) {
		t.Fatal("the source's freed pages lost the marker; the test proves nothing")
	}
	db, _ := openUnder(t, path, lacksU(), storeOptions())
	closeDB(t, db)
	readEngine(t, path, func(tx *bbolt.Tx) error {
		after := tree(tx.Bucket([]byte("app")).Bucket([]byte("app.u")))
		for k, v := range before {
			if after[k] != v {
				t.Errorf("the new file holds %s = %.40q, want %.40q", k, after[k], v)
			}
		}
		if len(after) != len(before) {
			t.Errorf("the new file holds %d keys of the table, want %d", len(after), len(before))
		}
		return nil
	})
	wantNoStrandedPage(t, path)
	if bytes.Contains(fileBytes(t, path), freed) {
		t.Error("the new file holds the deleted record's marker")
	}
}

// patchOnce replaces the one occurrence of from in the file at path with
// to, a same-length key, so the page it sits in holds keys out of order.
func patchOnce(t *testing.T, path, from, to string) {
	t.Helper()
	b := fileBytes(t, path)
	if n := bytes.Count(b, []byte(from)); n != 1 {
		t.Fatalf("%q occurs %d times in the file, want once", from, n)
	}
	noErr(t, os.WriteFile(path, bytes.Replace(b, []byte(from), []byte(to), 1), 0o600))
}

// TestKeysOutOfOrderAreRefused: an open writes a file with keys out of order
// anew, and refuses it when a record is damaged or stands in a wrong place, so
// none is lost to it.
func TestKeysOutOfOrderAreRefused(t *testing.T) {
	refused := func(t *testing.T, path string, build contract, want error, text string) {
		t.Helper()
		before := fileBytes(t, path)
		db, err := bolttable.Open(t.Context(), path, build.schema(t), storeOptions())
		closeIfOpen(t, db)
		if !errors.Is(err, want) || !strings.Contains(err.Error(), text) {
			t.Errorf("Open = %v, want %v naming %q", err, want, text)
		}
		wantNoUpdate(t, path, before)
	}
	for _, c := range []struct{ name, to string }{{"a duplicate key", "dupkey-a"}, {"two keys out of order", "dupkey-0"}} {
		t.Run("an inline bucket with "+c.name, func(t *testing.T) {
			path := createContract(t, storedPair())
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				inl, err := rowsOf(tx, "app", "app.u").CreateBucket([]byte("inline"))
				if err != nil {
					return err
				}
				return errors.Join(inl.Put([]byte("dupkey-a"), []byte("1")), inl.Put([]byte("dupkey-b"), []byte("2")))
			})
			patchOnce(t, path, "dupkey-b", c.to)
			refused(t, path, storedPair(), bolttable.ErrUpgradeBlocked, "damaged record")
		})
	}
	for name, id := range map[string]string{"a table the build knows": "app.t", "a table it does not": "app.u"} {
		t.Run("a page of "+name, func(t *testing.T) {
			path := createContract(t, storedPair())
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				for _, k := range []string{"order--a", "order--b", "order--c", "order--d"} {
					if err := rowsOf(tx, "app", id).Put([]byte(k), bolttable.SealRecord(id, []byte(k), []byte(`{"n":1}`+strings.Repeat(" ", 400)))); err != nil {
						return err
					}
				}
				return nil
			})
			patchOnce(t, path, "order--b", "order--0")
			if id == "app.t" {
				refused(t, path, lacksU(), bolttable.ErrUpgradeBlocked, "damaged record")
			} else {
				refused(t, path, lacksU(), bolttable.ErrInvalidFile, "keys out of order")
			}
		})
	}
}

// TestKeptTellsWhichStoresAnUpdateChanged: an app with two stores goes back with
// the one its last update changed; the other one's older file is of an older
// update, which its time says, whatever the disk's own times are.
func TestKeptTellsWhichStoresAnUpdateChanged(t *testing.T) {
	kept := func(path string) time.Time {
		t.Helper()
		all, err := bolttable.Copies(path)
		if err != nil || len(all) == 0 {
			t.Fatalf("Copies = %v, %v", all, err)
		}
		return all[0].Kept
	}
	dir := t.TempDir()
	data, accounts := filepath.Join(dir, "app.db"), filepath.Join(dir, "accounts.db")
	from := time.Now().UTC().Truncate(time.Second)
	for _, path := range []string{data, accounts} {
		a := declareNotes[note1](t, path, "1", 1)
		a.open()
		a.close()
		a = withStep(t, path)
		a.open()
		a.close()
		if k := kept(path); k.Before(from) || k.After(time.Now()) {
			t.Errorf("%s was put aside at %v, want between %v and now", filepath.Base(path), k, from)
		}
	}
	// The accounts' update was half a year ago. A restored folder has new times.
	then := time.Now().UTC().AddDate(0, -6, 0).Truncate(time.Second)
	noErr(t, os.Rename(aside(t, accounts, "old-1"), filepath.Join(copiesOf(accounts), "old-1-"+then.Format("20060102T150405Z"))))
	now := time.Now()
	noErr(t, os.Chtimes(aside(t, accounts, "old-1"), now, now))
	if k := kept(accounts); !k.Equal(then) || kept(data).Sub(k) < 24*time.Hour {
		t.Errorf("the accounts were put aside at %v and the data at %v, want half a year between them", k, kept(data))
	}
	c, err := bolttable.GoBack(t.Context(), data, nil)
	if err != nil || c.Kept.Before(from) {
		t.Errorf("GoBack = %+v, %v; want the time of the file it took", c, err)
	}
}
