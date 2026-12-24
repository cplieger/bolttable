package bolttable_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
	"golang.org/x/sys/unix"
)

func rowsOf(tx *bbolt.Tx, ns, id string) *bbolt.Bucket {
	return tx.Bucket([]byte(ns)).Bucket([]byte(id)).Bucket([]byte("r"))
}

func holdLock(t *testing.T, path string, logger *slog.Logger) *bolttable.Lock {
	t.Helper()
	l, err := bolttable.TryLockPath(path, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Release() })
	return l
}

func copiesOf(path string) string { return filepath.Join(privateOf(path), "copies") }
func workOf(path string) string   { return filepath.Join(privateOf(path), "work") }

// plant writes name in dir at 0600 with its own name as its bytes.
func plant(t *testing.T, dir, name string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600); err != nil {
		t.Fatal(err)
	}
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

func fileBytes(t *testing.T, path string) []byte {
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
		others := []string{"old-007", "old-1x", "old-3-XYZ", "old-x"}
		for _, n := range others {
			plant(t, copiesOf(path), n)
		}
		before := fileBytes(t, path)
		if err := rewrite(t, path, nil); err != nil {
			t.Fatal(err)
		}
		if m := mode(t, filepath.Join(copiesOf(path), "old-1")); m != 0o600 {
			t.Errorf("the copy is %v, want a 0600 file", m)
		}
		if !bytes.Equal(fileBytes(t, filepath.Join(copiesOf(path), "old-1")), before) {
			t.Error("the copy is not the file from before the update")
		}
		if err := rewrite(t, path, nil); err != nil {
			t.Fatal(err)
		}
		want := append([]string{"old-2"}, others...)
		slices.Sort(want)
		if got := names(t, copiesOf(path)); !slices.Equal(got, want) {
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
		fileErr(t, err, bolttable.FileData, filepath.Join(".x.db.bolttable", "copies", "old-1"))
		if !errors.Is(err, fs.ErrExist) || !errors.Is(err, bolttable.ErrUpgrade) {
			t.Errorf("err = %v, want fs.ErrExist under ErrUpgrade", err)
		}
		if got := string(fileBytes(t, filepath.Join(copiesOf(path), "old-1"))); got != "old-1" {
			t.Errorf("the planted name holds %q, want it unchanged", got)
		}
		if !bytes.Equal(fileBytes(t, path), before) {
			t.Error("the refused update changed the live file")
		}
	})
}

func TestPruneKeepsTheHighestNumbers(t *testing.T) {
	for _, c := range []struct {
		keep int
		want []string
	}{{0, []string{"old-4"}}, {2, []string{"old-3", "old-4"}}} {
		t.Run(fmt.Sprintf("Keep %d", c.keep), func(t *testing.T) {
			path := newStore(t)
			dir := filepath.Dir(path)
			plant(t, dir, "x.db.old-1")
			plant(t, filepath.Join(dir, ".y.db.bolttable", "copies"), "old-1")
			plant(t, copiesOf(path), "notes")
			ahead := time.Now().Add(24 * time.Hour) // the newest copy is told by its number, never by a clock
			for _, n := range []string{"old-1", "old-2", "old-3"} {
				plant(t, copiesOf(path), n)
				if err := os.Chtimes(filepath.Join(copiesOf(path), n), ahead, ahead); err != nil {
					t.Fatal(err)
				}
			}
			o := storeOptions()
			o.DropDamaged, o.Reset.Keep = true, c.keep
			db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
			if err != nil {
				t.Fatal(err)
			}
			closeDB(t, db)
			if got, want := names(t, copiesOf(path)), append([]string{"notes"}, c.want...); !slices.Equal(got, want) {
				t.Errorf("copies/ holds %v, want %v", got, want)
			}
			if a, b := names(t, filepath.Join(dir, ".y.db.bolttable", "copies")), names(t, dir); len(a) != 1 || !slices.Contains(b, "x.db.old-1") {
				t.Errorf("another store's copies are %v and the directory holds %v, want both files kept", a, b)
			}
		})
	}
}

func TestCopiesListsNewestFirst(t *testing.T) {
	path := newStore(t)
	copies := copiesOf(path)
	at := map[string]time.Time{}
	for i, n := range []string{"old-1", "old-3", "old-20", "old-01", "old-2.tmp", "old-3-XYZ"} {
		plant(t, copies, n)
		mt := time.Date(2026, 12, 1, 10, i, 0, 0, time.FixedZone("CET", 3600))
		if err := os.Chtimes(filepath.Join(copies, n), mt, mt); err != nil {
			t.Fatal(err)
		}
		at[n] = mt.UTC()
	}
	got, err := bolttable.Copies(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []bolttable.Copy{
		{Path: filepath.Join(copies, "old-20"), N: 20, Taken: at["old-20"]},
		{Path: filepath.Join(copies, "old-3"), N: 3, Taken: at["old-3"]},
		{Path: filepath.Join(copies, "old-1"), N: 1, Taken: at["old-1"]},
	}
	if !slices.Equal(got, want) {
		t.Errorf("Copies = %+v, want %+v", got, want)
	}
	t.Run("a path with no private directory", func(t *testing.T) {
		dir := t.TempDir()
		got, err := bolttable.Copies(filepath.Join(dir, "x.db"), nil)
		if err != nil || len(got) != 0 {
			t.Errorf("Copies = %v, %v, want none", got, err)
		}
		if n := names(t, dir); len(n) != 0 {
			t.Errorf("Copies created %v", n)
		}
	})
	t.Run("a copies directory gone after its check", func(t *testing.T) {
		path := newStore(t)
		plant(t, copiesOf(path), "old-1")
		gone := filepath.Join(bolttable.PrivateDirName(filepath.Base(path)), "copies")
		t.Cleanup(bolttable.SetDirOpenHook(func(rel string) {
			if rel == gone {
				if err := os.RemoveAll(copiesOf(path)); err != nil {
					t.Error(err)
				}
			}
		}))
		got, err := bolttable.Copies(path, nil)
		if fe, ok := errors.AsType[*bolttable.FileError](err); !ok || fe.Check != bolttable.FilePrivateDir || len(got) != 0 {
			t.Errorf("Copies = %v, %v, want no copy and a *FileError for the private directory", got, err)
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
			tryLock(t, path)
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
	b := fileBytes(t, path)
	if bytes.Contains(b, freed) {
		t.Error("the new file holds the deleted record's marker")
	}
	for _, fault := range pagesZeroPastElements(b) {
		t.Error(fault)
	}
}

// pagesZeroPastElements walks every page reachable from the newer meta of
// the file b and names each one holding a non-zero byte past its elements
// and their keys and values.
func pagesZeroPastElements(b []byte) []string {
	le := binary.LittleEndian
	ps := uint64(le.Uint32(b[16+8:]))
	meta := func(i uint64) []byte { return b[i*ps+16:] }
	m := meta(0)
	if le.Uint64(meta(1)[48:]) > le.Uint64(m[48:]) {
		m = meta(1)
	}
	var faults []string
	var walk func(id uint64)
	walk = func(id uint64) {
		p := b[id*ps:]
		count, overflow := uint64(le.Uint16(p[10:])), uint64(le.Uint32(p[12:]))
		page := p[:(overflow+1)*ps]
		end := 16 + count*16
		for i := range count {
			at := 16 + i*16
			switch le.Uint16(p[8:]) {
			case 0x01:
				pos, ksize := uint64(le.Uint32(page[at:])), uint64(le.Uint32(page[at+4:]))
				end = max(end, at+pos+ksize)
				walk(le.Uint64(page[at+8:]))
			case 0x02:
				flags, pos := le.Uint32(page[at:]), uint64(le.Uint32(page[at+4:]))
				ksize, vsize := uint64(le.Uint32(page[at+8:])), uint64(le.Uint32(page[at+12:]))
				end = max(end, at+pos+ksize+vsize)
				if v := page[at+pos+ksize:]; flags&1 != 0 && le.Uint64(v) != 0 {
					walk(le.Uint64(v))
				}
			}
		}
		if i := bytes.IndexFunc(page[end:], func(r rune) bool { return r != 0 }); i >= 0 {
			faults = append(faults, fmt.Sprintf("page %d holds a non-zero byte %d bytes past its elements", id, i))
		}
	}
	walk(le.Uint64(m[16:]))
	return faults
}

// patchOnce replaces the one occurrence of from in the file at path with
// to, a same-length key, so the page it sits in holds keys out of order.
func patchOnce(t *testing.T, path, from, to string) {
	t.Helper()
	b := fileBytes(t, path)
	if n := bytes.Count(b, []byte(from)); n != 1 {
		t.Fatalf("%q occurs %d times in the file, want once", from, n)
	}
	if err := os.WriteFile(path, bytes.Replace(b, []byte(from), []byte(to), 1), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestKeysOutOfOrderAreInvalid: an open refuses an inline bucket whose keys
// are out of order, and an update a page of them, so no record is lost to it.
func TestKeysOutOfOrderAreInvalid(t *testing.T) {
	refused := func(t *testing.T, path string, build contract) {
		t.Helper()
		before := fileBytes(t, path)
		db, err := bolttable.Open(t.Context(), path, build.schema(t), storeOptions())
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrInvalidFile) || !strings.Contains(err.Error(), "key order") {
			t.Errorf("Open = %v, want ErrInvalidFile naming the key order", err)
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
			refused(t, path, storedPair())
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
			refused(t, path, lacksU())
		})
	}
}

// TestEngineDescriptorsCloseOnExec checks FD_CLOEXEC at each handoff of a
// descriptor to the engine, so a child process another goroutine starts
// never inherits a store file or its engine lock.
func TestEngineDescriptorsCloseOnExec(t *testing.T) {
	for _, c := range []struct {
		name    string
		handoff int
		setup   func(t *testing.T) string
		act     func(t *testing.T, path string)
	}{
		{"Open of a missing store", 1, func(t *testing.T) string { return filepath.Join(t.TempDir(), "x.db") }, func(t *testing.T, path string) { closeDB(t, openStore(t, path)) }},
		{"Open", 1, newStore, func(t *testing.T, path string) { closeDB(t, openStore(t, path)) }},
		{"OpenReadOnly", 1, newStore, func(t *testing.T, path string) {
			db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Close(closeContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{"an update", 2, newStore, func(t *testing.T, path string) {
			if err := rewrite(t, path, nil); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := c.setup(t)
			var last os.FileInfo
			handed := 0
			t.Cleanup(bolttable.SetDescriptorHook(func(event string, f *os.File) {
				if event != "handed" {
					return
				}
				handed++
				if flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFD, 0); err != nil || flags&unix.FD_CLOEXEC == 0 {
					t.Errorf("handoff %d has no close-on-exec (flags %#x, %v)", handed, flags, err)
				}
				var err error
				if last, err = f.Stat(); err != nil {
					t.Error(err)
				}
			}))
			c.act(t, path)
			if handed != c.handoff {
				t.Fatalf("%d handoffs, want %d", handed, c.handoff)
			}
			if fi, err := os.Stat(path); err != nil || !os.SameFile(last, fi) {
				t.Errorf("the last handoff is not the file at the data path (%v)", err)
			}
		})
	}
}
