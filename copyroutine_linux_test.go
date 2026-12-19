package bolttable_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
	"golang.org/x/sys/unix"
)

// sanitisedAway are the library bucket's keys no copy holds.
var sanitisedAway = []string{"staging", "retired", "attempt"}

// plantLibrary writes the upgrade's and the clear's library records the
// copy routine must leave out, and the records it must keep.
func plantLibrary(tx *bbolt.Tx) error {
	lib := tx.Bucket(bolttable.LibraryBucket)
	staging, err := lib.CreateBucket([]byte("staging"))
	if err != nil {
		return err
	}
	st, err := staging.CreateBucket([]byte("app.users"))
	if err != nil {
		return err
	}
	if err := st.Put([]byte("staged-row"), []byte("STAGED-BYTES")); err != nil {
		return err
	}
	retired, err := lib.CreateBucket([]byte("retired"))
	if err != nil {
		return err
	}
	rt, err := retired.CreateBucket([]byte("1"))
	if err != nil {
		return err
	}
	if err := rt.Put([]byte("cleared-row"), []byte("RETIRED-BYTES")); err != nil {
		return err
	}
	if err := lib.Put([]byte("attempt"), binary.BigEndian.AppendUint64(nil, 7)); err != nil {
		return err
	}
	if err := lib.Put([]byte("highwater"), binary.BigEndian.AppendUint64(nil, 9)); err != nil {
		return err
	}
	for _, name := range []string{"retired-ids", "journal", "log"} {
		b, err := lib.CreateBucket([]byte(name))
		if err != nil {
			return err
		}
		if err := b.Put([]byte("k-"+name), []byte("v-"+name)); err != nil {
			return err
		}
	}
	return nil
}

// plantShapes writes buckets nested to depth 6, an empty bucket, a bucket
// just over the engine's inline limit and a five-page value.
func plantShapes(tx *bbolt.Tx) error {
	rows := usersRows(tx)
	b := rows
	for depth := 1; depth <= 6; depth++ {
		var err error
		if b, err = b.CreateBucket(fmt.Appendf(nil, "depth-%d", depth)); err != nil {
			return err
		}
		if err := b.SetSequence(uint64(depth * 10)); err != nil {
			return err
		}
		if err := b.Put([]byte("k"), fmt.Appendf(nil, "v%d", depth)); err != nil {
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

// tree lists every key, value, bucket and bucket sequence the engine
// reaches in tx, skipping the library keys in skip.
func tree(tx *bbolt.Tx, skip []string) map[string]string {
	out := map[string]string{}
	var walk func(prefix string, b *bbolt.Bucket)
	walk = func(prefix string, b *bbolt.Bucket) {
		_ = b.ForEach(func(k, v []byte) error {
			p := prefix + "/" + string(k)
			if v != nil {
				out[p] = string(v)
				return nil
			}
			sub := b.Bucket(k)
			out[p] = fmt.Sprintf("bucket seq %d", sub.Sequence())
			walk(p, sub)
			return nil
		})
	}
	_ = tx.ForEach(func(name []byte, b *bbolt.Bucket) error {
		p := string(name)
		out[p] = fmt.Sprintf("bucket seq %d", b.Sequence())
		walk(p, b)
		return nil
	})
	for k := range out {
		for _, s := range skip {
			if lib := string(bolttable.LibraryBucket) + "/" + s; k == lib || strings.HasPrefix(k, lib+"/") {
				delete(out, k)
			}
		}
	}
	return out
}

func engineTree(t *testing.T, path string, skip []string) map[string]string {
	t.Helper()
	var out map[string]string
	readEngine(t, path, func(tx *bbolt.Tx) error {
		out = tree(tx, skip)
		return nil
	})
	return out
}

func TestBackupIsSanitised(t *testing.T) {
	path := newStore(t)
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		if err := plantShapes(tx); err != nil {
			return err
		}
		return plantLibrary(tx)
	})
	want := engineTree(t, path, sanitisedAway)
	c := takeCopy(t, holdLock(t, path, nil), gen)

	got := engineTree(t, c.Path, nil)
	for k, v := range want {
		if got[k] != v {
			t.Errorf("the copy holds %s = %.40q, want %.40q", k, got[k], v)
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("the copy holds %s, which it must leave out", k)
		}
	}
	lib := string(bolttable.LibraryBucket)
	for _, k := range []string{lib + "/highwater", lib + "/retired-ids", lib + "/journal", lib + "/log"} {
		if _, ok := got[k]; !ok {
			t.Errorf("the copy lacks %s", k)
		}
	}
	b, err := os.ReadFile(c.Path)
	if err != nil {
		t.Fatal(err)
	}
	for _, marker := range []string{"STAGED-BYTES", "RETIRED-BYTES"} {
		if bytes.Contains(b, []byte(marker)) {
			t.Errorf("the copy file holds %s", marker)
		}
	}
	readEngine(t, c.Path, func(tx *bbolt.Tx) error {
		for err := range tx.Check() {
			t.Errorf("the copy's Tx.Check: %v", err)
		}
		return nil
	})
	writeEngine(t, c.Path, func(tx *bbolt.Tx) error { return usersRows(tx).Put([]byte("after"), []byte("commits")) })
}

func TestOldCopyLeavesOutStaging(t *testing.T) {
	path := newStore(t)
	writeEngine(t, path, plantLibrary)
	c := takeCopy(t, holdLock(t, path, nil), gen)
	readEngine(t, c.Path, func(tx *bbolt.Tx) error {
		lib := tx.Bucket(bolttable.LibraryBucket)
		if lib.Bucket([]byte("staging")) != nil {
			t.Error("the copy holds staging/")
		}
		return nil
	})
}

func TestBackupKeepsReachableBytes(t *testing.T) {
	path := newStore(t)
	kept, freed := []byte("MARKER-KEPT-7f3a"), []byte("MARKER-FREED-91c2")
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		rows := usersRows(tx)
		if err := rows.Put([]byte("record"), kept); err != nil {
			return err
		}
		return rows.Put([]byte("gone"), bytes.Repeat(freed, 3*4096/len(freed)))
	})
	writeEngine(t, path, func(tx *bbolt.Tx) error { return usersRows(tx).Delete([]byte("gone")) })
	src, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(src, freed) {
		t.Fatal("the source's freed pages lost the marker; the test proves nothing")
	}
	c := takeCopy(t, holdLock(t, path, nil), gen)
	b, err := os.ReadFile(c.Path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, kept) {
		t.Error("the copy lacks the kept record's marker")
	}
	if bytes.Contains(b, freed) {
		t.Error("the copy holds the deleted row's marker")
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
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if n := bytes.Count(b, []byte(from)); n != 1 {
		t.Fatalf("%q occurs %d times in the file, want once", from, n)
	}
	if err := os.WriteFile(path, bytes.Replace(b, []byte(from), []byte(to), 1), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestInlineRowsCheckedBeforeCopy(t *testing.T) {
	for _, c := range []struct{ name, to string }{
		{"a duplicate key", "dupkey-a"},
		{"two keys out of order", "dupkey-0"},
	} {
		t.Run("an inline bucket with "+c.name, func(t *testing.T) {
			path := newStore(t)
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				inl, err := usersRows(tx).CreateBucket([]byte("inline"))
				if err != nil {
					return err
				}
				if err := inl.Put([]byte("dupkey-a"), []byte("1")); err != nil {
					return err
				}
				return inl.Put([]byte("dupkey-b"), []byte("2"))
			})
			patchOnce(t, path, "dupkey-b", c.to)
			before := snapshot(t, path)
			db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
			closeIfOpen(t, db)
			if !errors.Is(err, bolttable.ErrInvalidFile) || !strings.Contains(err.Error(), "key order") {
				t.Errorf("Open = %v, want ErrInvalidFile naming the key order", err)
			}
			sameTree(t, path, before)
		})
	}
	t.Run("the copy refuses a page whose keys are out of order", func(t *testing.T) {
		path := newStore(t)
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			wide, err := usersRows(tx).CreateBucket([]byte("paged"))
			if err != nil {
				return err
			}
			for _, k := range []string{"order-a", "order-b", "order-c", "order-d"} {
				if err := wide.Put([]byte(k), bytes.Repeat([]byte("v"), 400)); err != nil {
					return err
				}
			}
			return nil
		})
		patchOnce(t, path, "order-b", "order-0")
		db := openStore(t, path)
		closeDB(t, db)
		l := holdLock(t, path, nil)
		if _, err := l.TakeCopy(t.Context(), gen); !errors.Is(err, bolttable.ErrInvalidFile) || !strings.Contains(err.Error(), "key order") {
			t.Errorf("TakeCopy = %v, want ErrInvalidFile naming the key order", err)
		}
		if n := names(t, copiesOf(path)); len(n) != 0 {
			t.Errorf("copies/ holds %v", n)
		}
		wantEmptyWork(t, path)
	})
}

// TestEngineDescriptorsCloseOnExec checks FD_CLOEXEC at each handoff of a
// descriptor to the engine, so a child process another goroutine starts
// never inherits a store file or its engine lock.
func TestEngineDescriptorsCloseOnExec(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup func(t *testing.T) string
		act   func(t *testing.T, path string) []string // the files handed, in order
	}{
		{"Create", func(t *testing.T) string { return filepath.Join(t.TempDir(), "x.db") }, func(t *testing.T, path string) []string {
			db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
			if err != nil {
				t.Fatal(err)
			}
			closeDB(t, db)
			return []string{path}
		}},
		{"Open", newStore, func(t *testing.T, path string) []string {
			closeDB(t, openStore(t, path))
			return []string{path}
		}},
		{"OpenReadOnly", newStore, func(t *testing.T, path string) []string {
			db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Close(closeContext(t)); err != nil {
				t.Fatal(err)
			}
			return []string{path}
		}},
		{"TakeCopy", newStore, func(t *testing.T, path string) []string {
			return []string{path, takeCopy(t, holdLock(t, path, nil), gen).Path}
		}},
		{"RewriteLayout", newStore, func(t *testing.T, path string) []string {
			if err := seam.RewriteLayout(holdLock(t, path, nil), 0); err != nil {
				t.Fatal(err)
			}
			return []string{path}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := c.setup(t)
			var handed []os.FileInfo
			t.Cleanup(bolttable.SetDescriptorHook(func(event string, f *os.File) {
				if event != "handed" {
					return
				}
				if flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFD, 0); err != nil || flags&unix.FD_CLOEXEC == 0 {
					t.Errorf("handoff %d has no close-on-exec (flags %#x, %v)", len(handed), flags, err)
				}
				fi, err := f.Stat()
				if err != nil {
					t.Error(err)
				}
				handed = append(handed, fi)
			}))
			want := c.act(t, path)
			if len(handed) != len(want) {
				t.Fatalf("%d handoffs, want %d", len(handed), len(want))
			}
			for i, p := range want {
				if fi, err := os.Stat(p); err != nil || handed[i] == nil || !os.SameFile(handed[i], fi) {
					t.Errorf("handoff %d is not the file at %s (%v)", i, filepath.Base(p), err)
				}
			}
		})
	}
}
