package bolttable_test

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	"github.com/cplieger/bolttable/v2/ordkey"
	"go.etcd.io/bbolt"
)

func init() {
	writePaths = append(writePaths,
		writePath{name: "Delete cascading to its notes", run: func(t *testing.T, f *fixture) {
			putNotes(t, f, noteKey(1, "x"), noteKey(1, "y"), noteKey(2, "x"))
			if deleted := mustDelete(t, f, 1); !deleted {
				t.Error("Delete of a stored row answered false")
			}
			if _, ok := storedRow(t, f.db, f.notes, noteKey(2, "x")); !ok {
				t.Error("another row's note went with the cascade")
			}
		}},
		writePath{name: "Put changing a counter's weight", run: func(t *testing.T, f *fixture) {
			mustPut(t, f, 2, user{Email: "b@x", Name: "b", Tags: []string{"t2", "t4", "t5"}})
		}},
	)
	callbackErrorCases = append(callbackErrorCases,
		callbackErrorCase{name: "counter returns an error", run: func(t *testing.T) (callbackWant, error) {
			appErr := errors.New("app refuses")
			fp, err := putThroughCounter(t, func(uint64, *user) (int64, error) { return 0, fmt.Errorf("wrapped: %w", appErr) })
			return callbackWant{cause: appErr, kind: bolttable.CallbackCounter, name: "app.users.weight", key: fp}, err
		}},
		callbackErrorCase{name: "counter panics", run: func(t *testing.T) (callbackWant, error) {
			fp, err := putThroughCounter(t, panickingWeight)
			return callbackWant{value: "weight panic", firstLine: pkgPath + ".panickingWeight", kind: bolttable.CallbackCounter, name: "app.users.weight", key: fp}, err
		}},
		callbackErrorCase{name: "counter dereferences nil", run: func(t *testing.T) (callbackWant, error) {
			fp, err := putThroughCounter(t, nilWeight)
			return callbackWant{firstLine: pkgPath + ".nilWeight", kind: bolttable.CallbackCounter, name: "app.users.weight", key: fp}, err
		}},
		callbackErrorCase{name: "prefix cascade's prefix panics", run: func(t *testing.T) (callbackWant, error) {
			fp, err := deleteThroughPrefix(t, false)
			return callbackWant{value: "prefix panic", firstLine: pkgPath + ".panickingPrefix", kind: bolttable.CallbackPrefix, name: "app.items", key: fp}, err
		}},
		callbackErrorCase{name: "index cascade's prefix panics", run: func(t *testing.T) (callbackWant, error) {
			fp, err := deleteThroughPrefix(t, true)
			return callbackWant{value: "prefix panic", firstLine: pkgPath + ".panickingPrefix", kind: bolttable.CallbackPrefix, name: "app.items", key: fp}, err
		}},
	)
	storedBytesCases = append(storedBytesCases,
		storedBytesCase{name: "Delete cascading into an undecodable marked child", run: cascadeIntoMarkedChild},
	)
}

func noteKey(owner uint64, name string) []byte { return append(u64(owner), name...) }

func putNotes(t *testing.T, f *fixture, keys ...[]byte) {
	t.Helper()
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		for _, k := range keys {
			if err := f.notes.Put(tx, k, &user{Name: string(k[8:])}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func defineCounter[K, V any](t *testing.T, tb *bolttable.Table[K, V], name string, fn func(K, *V) (int64, error)) *bolttable.Counter[K, V] {
	t.Helper()
	c, err := bolttable.DefineCounter(tb, name, bolttable.CounterOptions{Revision: "1"}, fn)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// total answers c's Total in a View of db.
func total[K, V any](t *testing.T, db *bolttable.DB, c *bolttable.Counter[K, V]) int64 {
	t.Helper()
	var n int64
	var err error
	view(t, db, func(r *bolttable.ReadTx) { n, err = c.Total(r) })
	if err != nil {
		t.Fatalf("Total: %v", err)
	}
	return n
}

func wantTotal[K, V any](t *testing.T, what string, db *bolttable.DB, c *bolttable.Counter[K, V], want int64) {
	t.Helper()
	if got := total(t, db, c); got != want {
		t.Errorf("%s: total %d, want %d", what, got, want)
	}
}

// weighted is a row whose weight is W.
type weighted struct {
	W int64 `json:"w"`
}

func weightOf[K any](_ K, v *weighted) (int64, error) { return v.W, nil }

func weightedTable[K any](t *testing.T, ns *bolttable.Namespace, prefix byte, name string, kc bolttable.KeyCodec[K]) *bolttable.Table[K, weighted] {
	t.Helper()
	tb, err := bolttable.DefineTable(ns, prefix, name, kc, bolttable.JSON[weighted](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app." + name})
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func TestCounterMinInt64Weight(t *testing.T) {
	var tb *bolttable.Table[uint64, weighted]
	var sum *bolttable.Counter[uint64, weighted]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = weightedTable(t, ns, 'w', "weights", bolttable.Uint64Key{})
		sum = defineCounter(t, tb, "sum", weightOf[uint64])
	})
	put := func(k uint64, w int64) error {
		return update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, k, &weighted{W: w}) })
	}
	if err := put(1, math.MinInt64); err != nil {
		t.Fatal(err)
	}
	wantTotal(t, "a MinInt64 row", db, sum, math.MinInt64)
	if err := update(t, db, func(tx *bolttable.Tx) error { _, err := tb.Delete(tx, 1); return err }); err != nil {
		t.Fatalf("Delete of the only MinInt64 row: %v", err)
	}
	wantTotal(t, "the MinInt64 row deleted", db, sum, 0)
	if err := put(1, math.MinInt64); err != nil {
		t.Fatal(err)
	}
	if err := put(2, math.MaxInt64); err != nil {
		t.Fatalf("a MaxInt64 row over a MinInt64 total: %v", err)
	}
	wantTotal(t, "MinInt64 and MaxInt64 rows", db, sum, -1)
	err := put(2, math.MinInt64)
	if !errors.Is(err, bolttable.ErrCounterRange) || !strings.Contains(err.Error(), "app.weights.sum") {
		t.Errorf("a total below MinInt64: %v, want ErrCounterRange naming app.weights.sum", err)
	}
	wantTotal(t, "after the refused Put", db, sum, -1)
	if err := put(1, 0); err != nil {
		t.Errorf("a change of 2^63 whose final total fits: %v", err)
	}
	wantTotal(t, "row 1 from MinInt64 to 0", db, sum, math.MaxInt64)
	err = put(3, 1)
	if !errors.Is(err, bolttable.ErrCounterRange) {
		t.Errorf("a total above MaxInt64: %v, want ErrCounterRange", err)
	}
	if _, ok := storedRow(t, db, tb, u64(3)); ok {
		t.Error("the row of a refused total is stored")
	}
	wantClean(t, db)
}

func TestCascadeSiblingsShareOneTotal(t *testing.T) {
	var owners *bolttable.Table[uint64, weighted]
	var items *bolttable.Table[[]byte, weighted]
	var sum *bolttable.Counter[[]byte, weighted]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		owners = weightedTable(t, ns, 'o', "owners", bolttable.Uint64Key{})
		items = weightedTable(t, ns, 'i', "items", bolttable.BytesKey{})
		sum = defineCounter(t, items, "sum", weightOf[[]byte])
		_, err := bolttable.DefineCascadePrefix(owners, items, "items", u64, cascadeOptions[uint64, []byte, weighted]())
		mustCascade(t, err)
	})
	seed := func(owner uint64, weights ...int64) {
		t.Helper()
		if err := update(t, db, func(tx *bolttable.Tx) error { return owners.Put(tx, owner, &weighted{}) }); err != nil {
			t.Fatal(err)
		}
		for i, w := range weights {
			if err := update(t, db, func(tx *bolttable.Tx) error {
				return items.Put(tx, noteKey(owner, fmt.Sprint(i)), &weighted{W: w})
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	deleteOwner := func(owner uint64) {
		t.Helper()
		if err := update(t, db, func(tx *bolttable.Tx) error { _, err := owners.Delete(tx, owner); return err }); err != nil {
			t.Fatalf("Delete of owner %d: %v", owner, err)
		}
	}
	seed(1, 3, 4)
	seed(2, 10)
	deleteOwner(1)
	wantTotal(t, "two siblings of weight 3 and 4 deleted", db, sum, 10)
	deleteOwner(2)
	seed(3, math.MaxInt64, math.MinInt64, math.MaxInt64)
	wantTotal(t, "MaxInt64, MinInt64 and MaxInt64", db, sum, math.MaxInt64-1)
	deleteOwner(3)
	wantTotal(t, "one closure whose running sum leaves int64", db, sum, 0)
	wantClean(t, db)
}

type post struct {
	Tag string `json:"tag,omitempty"`
	W   int64  `json:"w"`
}

type comment struct {
	Post []byte `json:"post"`
	User uint64 `json:"user"`
	W    int64  `json:"w"`
}

// blog is a store of users, their posts (keyed by the user's key and a
// number, a prefix cascade from users) and comments (index cascades from
// posts through by_post and from users through by_user), each with a
// counter.
type blog struct {
	db       *bolttable.DB
	users    *bolttable.Table[uint64, user]
	posts    *bolttable.Table[[]byte, post]
	comments *bolttable.Table[uint64, comment]
	userN    *bolttable.Counter[uint64, user]
	postW    *bolttable.Counter[[]byte, post]
	commentW *bolttable.Counter[uint64, comment]
	byPost   *bolttable.Index[uint64, comment]
	byUser   *bolttable.Index[uint64, comment]
}

func postKey(owner, n uint64) []byte { return append(u64(owner), u64(n)...) }

func newBlog(t *testing.T) *blog {
	t.Helper()
	b := &blog{}
	b.db, _ = createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		b.users = usersTable(t, ns)
		var err error
		if b.posts, err = bolttable.DefineTable(ns, 'p', "posts", bolttable.BytesKey{}, bolttable.JSON[post](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.posts"}); err != nil {
			t.Fatal(err)
		}
		if b.comments, err = bolttable.DefineTable(ns, 'c', "comments", bolttable.Uint64Key{}, bolttable.JSON[comment](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.comments"}); err != nil {
			t.Fatal(err)
		}
		b.userN = defineCounter(t, b.users, "count", func(uint64, *user) (int64, error) { return 1, nil })
		b.postW = defineCounter(t, b.posts, "weight", func(_ []byte, v *post) (int64, error) { return v.W, nil })
		b.commentW = defineCounter(t, b.comments, "weight", func(_ uint64, v *comment) (int64, error) { return v.W, nil })
		defineIndex(t, b.posts, "by_tag", false, func(_ []byte, v *post) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte(v.Tag)}}, nil
		})
		b.byPost = defineIndex(t, b.comments, "by_post", false, func(_ uint64, v *comment) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: v.Post}}, nil
		})
		b.byUser = defineIndex(t, b.comments, "by_user", false, func(_ uint64, v *comment) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: u64(v.User)}}, nil
		})
		_, err = bolttable.DefineCascadePrefix(b.users, b.posts, "posts", u64, cascadeOptions[uint64, []byte, post]())
		mustCascade(t, err)
		_, err = bolttable.DefineCascadeIndex(b.posts, b.byPost, "comments", func(k []byte) []byte { return k }, cascadeOptions[[]byte, uint64, comment]())
		mustCascade(t, err)
		_, err = bolttable.DefineCascadeIndex(b.users, b.byUser, "user_comments", u64, cascadeOptions[uint64, uint64, comment]())
		mustCascade(t, err)
	})
	if err := update(t, b.db, func(tx *bolttable.Tx) error {
		for _, k := range []uint64{1, 2} {
			if err := b.users.Put(tx, k, &user{Name: fmt.Sprint(k)}); err != nil {
				return err
			}
		}
		for k, v := range map[string]post{string(postKey(1, 1)): {Tag: "x", W: 5}, string(postKey(1, 2)): {W: 6}, string(postKey(2, 1)): {Tag: "x", W: 7}} {
			if err := b.posts.Put(tx, []byte(k), &v); err != nil {
				return err
			}
		}
		for k, v := range map[uint64]comment{
			10: {Post: postKey(1, 1), User: 1, W: 1}, 11: {Post: postKey(2, 1), User: 1, W: 2},
			12: {Post: postKey(1, 2), User: 2, W: 4}, 13: {Post: postKey(2, 1), User: 2, W: 8},
		} {
			if err := b.comments.Put(tx, k, &v); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	wantClean(t, b.db)
	return b
}

func (b *blog) deleteUser(t *testing.T, k uint64) error {
	t.Helper()
	return update(t, b.db, func(tx *bolttable.Tx) error {
		deleted, err := b.users.Delete(tx, k)
		if err == nil && !deleted {
			err = errors.New("the user was not stored")
		}
		return err
	})
}

func count(writes []string, bucket string) int {
	n := 0
	for _, w := range writes {
		if w == bucket {
			n++
		}
	}
	return n
}

func TestCascadeDiamondDeletesOnce(t *testing.T) {
	t.Run("a comment reached through its post and its user", func(t *testing.T) {
		b := newBlog(t)
		writes := bucketWrites(t)
		if err := b.deleteUser(t, 1); err != nil {
			t.Fatal(err)
		}
		for _, k := range []uint64{10, 11, 12} {
			if _, ok := storedRow(t, b.db, b.comments, u64(k)); ok {
				t.Errorf("comment %d is stored after its closure's delete", k)
			}
		}
		if _, ok := storedRow(t, b.db, b.comments, u64(13)); !ok {
			t.Error("comment 13, outside the closure, was deleted")
		}
		if _, ok := storedRow(t, b.db, b.posts, postKey(2, 1)); !ok {
			t.Error("post (2, 1), outside the closure, was deleted")
		}
		wantTotal(t, "users", b.db, b.userN, 1)
		wantTotal(t, "posts", b.db, b.postW, 7)
		wantTotal(t, "comments, comment 10 counted once", b.db, b.commentW, 8)
		if r, c := count(*writes, "r"), count(*writes, bolttable.CounterBucketName); r != 6 || c != 3 {
			t.Errorf("the closure wrote %d rows and %d totals (%q), want 6 row deletes and one total per counter", r, c, *writes)
		}
		wantClean(t, b.db)
	})
	t.Run("a deep chain", func(t *testing.T) {
		var tables []*bolttable.Table[uint64, weighted]
		db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
			for i := range 6 {
				tables = append(tables, weightedTable(t, ns, byte('a'+i), fmt.Sprintf("level%d", i), bolttable.Uint64Key{}))
			}
			for i := 1; i < len(tables); i++ {
				_, err := bolttable.DefineCascadePrefix(tables[i-1], tables[i], fmt.Sprintf("down%d", i), u64, cascadeOptions[uint64, uint64, weighted]())
				mustCascade(t, err)
			}
		})
		if err := update(t, db, func(tx *bolttable.Tx) error {
			for _, tb := range tables {
				for _, k := range []uint64{1, 2} {
					if err := tb.Put(tx, k, &weighted{}); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := update(t, db, func(tx *bolttable.Tx) error { _, err := tables[0].Delete(tx, 1); return err }); err != nil {
			t.Fatal(err)
		}
		for i, tb := range tables {
			_, one := storedRow(t, db, tb, u64(1))
			_, two := storedRow(t, db, tb, u64(2))
			if one || !two {
				t.Errorf("level %d: row 1 stored %v, row 2 stored %v; want only row 2", i, one, two)
			}
		}
	})
	t.Run("a parent a against a child of ab", func(t *testing.T) {
		type fileKey struct {
			Dir string
			N   uint64
		}
		files := bolttable.OrderedKey(bolttable.OrderedKeyOptions{Format: "dev.app.file"},
			func(dst []byte, k fileKey) []byte { return ordkey.AppendUint64(ordkey.AppendString(dst, k.Dir), k.N) },
			func(r *ordkey.Reader) (fileKey, error) {
				d, err := r.ReadString()
				if err != nil {
					return fileKey{}, err
				}
				n, err := r.ReadUint64()
				return fileKey{d, n}, err
			})
		var dirs *bolttable.Table[string, weighted]
		var children *bolttable.Table[fileKey, weighted]
		db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
			dirs = weightedTable(t, ns, 'd', "dirs", bolttable.StringKey{})
			children = weightedTable(t, ns, 'f', "files", files)
			_, err := bolttable.DefineCascadePrefix(dirs, children, "files", func(d string) []byte { return ordkey.AppendString(nil, d) }, cascadeOptions[string, fileKey, weighted]())
			mustCascade(t, err)
		})
		if err := update(t, db, func(tx *bolttable.Tx) error {
			for _, d := range []string{"a", "ab"} {
				if err := dirs.Put(tx, d, &weighted{}); err != nil {
					return err
				}
				if err := children.Put(tx, fileKey{d, 1}, &weighted{}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := update(t, db, func(tx *bolttable.Tx) error { _, err := dirs.Delete(tx, "a"); return err }); err != nil {
			t.Fatal(err)
		}
		if _, ok := storedRow(t, db, children, files.AppendKey(nil, fileKey{"a", 1})); ok {
			t.Error("a's file is stored after a's delete")
		}
		if _, ok := storedRow(t, db, children, files.AppendKey(nil, fileKey{"ab", 1})); !ok {
			t.Error("ab's file went with a's delete")
		}
	})
}

func TestCascadeDamageFoundBeforeAnyWrite(t *testing.T) {
	t.Run("a prefix child", func(t *testing.T) {
		b := newBlog(t)
		plantRow(t, b.db, b.posts, postKey(1, 3), []byte("{"))
		writes := bucketWrites(t)
		err := b.deleteUser(t, 1)
		wantCorruptIn(t, "Delete of the damaged child's parent", err, "posts", bolttable.CorruptRowValue, "", fingerprintIn(t, b.db, postKey(1, 3)))
		if len(*writes) != 0 {
			t.Errorf("the refused delete wrote buckets %q", *writes)
		}
		if _, ok := storedRow(t, b.db, b.users, u64(1)); !ok {
			t.Error("the refused delete's parent is gone")
		}
	})
	t.Run("an index child", func(t *testing.T) {
		b := newBlog(t)
		plantRow(t, b.db, b.comments, u64(14), []byte("{"))
		if err := update(t, b.db, func(tx *bolttable.Tx) error {
			return bolttable.PutIndexEntry(tx, b.byUser, bolttable.NonUniqueEntryKey(u64(2), u64(14)), []byte{})
		}); err != nil {
			t.Fatal(err)
		}
		writes := bucketWrites(t)
		err := b.deleteUser(t, 2)
		wantCorruptIn(t, "Delete of the damaged child's parent", err, "comments", bolttable.CorruptRowValue, "", fingerprintIn(t, b.db, u64(14)))
		if len(*writes) != 0 {
			t.Errorf("the refused delete wrote buckets %q", *writes)
		}
	})
}

// TestCascadeDeleteNeedsEveryChildBucket: a delete's walk refuses before
// any write when the child lacks a bucket it records that the walk itself
// does not read, since the delete writes it.
func TestCascadeDeleteNeedsEveryChildBucket(t *testing.T) {
	c := storedPair().declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		declareCascade(t, tables["app.t"], tables["app.u"], "owns", "c1")
		declareIndex(t, tables["app.u"], "by_m", "i1", false)
	})
	path := createContract(t, c)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	putRows(t, path, "app", "app.u", map[uint64]string{1: `{"n":1}`})
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte("app")).Bucket([]byte("app.u")).DeleteBucket([]byte("i:by_m"))
	})
	db, tables := openUnder(t, path, c)
	err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		_, err := tables["app.t"].Delete(tx, 1)
		return err
	})
	if ce, ok := errors.AsType[*bolttable.CorruptError](err); !ok || ce.What != bolttable.CorruptMissing || ce.Table != "app.u" || ce.Index != "by_m" {
		t.Errorf("the delete = %v, want a CorruptMissing naming app.u's by_m", err)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		for _, id := range []string{"app.t", "app.u"} {
			if _, found, err := tables[id].Get(r, 1); err != nil || !found {
				t.Errorf("%s's row after the refused delete: found %v, %v, want it kept", id, found, err)
			}
		}
	})
}

func TestCascadeStaleHitPreservesOtherParentsChild(t *testing.T) {
	for _, c := range []struct {
		name  string
		row   uint64
		what  bolttable.CorruptWhat
		post  bool
		label string
	}{
		{"a via entry naming another post's comment, deleting the post", 13, bolttable.CorruptIndexStale, true, "stale"},
		{"a via entry naming another post's comment, deleting its user", 13, bolttable.CorruptIndexStale, false, "stale"},
		{"a via entry naming no stored comment", 99, bolttable.CorruptIndexDangling, true, "dangling"},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := newBlog(t)
			if err := update(t, b.db, func(tx *bolttable.Tx) error {
				return bolttable.PutIndexEntry(tx, b.byPost, bolttable.NonUniqueEntryKey(postKey(1, 2), u64(c.row)), []byte{})
			}); err != nil {
				t.Fatal(err)
			}
			var err error
			if c.post {
				err = update(t, b.db, func(tx *bolttable.Tx) error { _, err := b.posts.Delete(tx, postKey(1, 2)); return err })
			} else {
				err = b.deleteUser(t, 1)
			}
			wantCorruptIn(t, c.label+" hit", err, "comments", c.what, "by_post", fingerprintIn(t, b.db, u64(c.row)))
			if _, ok := storedRow(t, b.db, b.comments, u64(13)); !ok {
				t.Error("the other post's comment was deleted")
			}
			if _, ok := storedRow(t, b.db, b.posts, postKey(1, 2)); !ok {
				t.Error("the refused delete's post is gone")
			}
		})
	}
	// Comment 14 has a valid via entry and a stale one under the deleted
	// post's prefix. The post's own key sorts before any longer key it
	// starts, so each arm puts the valid entry on one side of the stale one.
	p := postKey(1, 2)
	longer := append(bytes.Clone(p), 5)
	for _, c := range []struct {
		name        string
		post, stale []byte
	}{
		{"a comment's valid via entry before its stale one", p, longer},
		{"a comment's stale via entry before its valid one", longer, p},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := newBlog(t)
			if err := update(t, b.db, func(tx *bolttable.Tx) error {
				if err := b.comments.Put(tx, 14, &comment{Post: c.post, User: 2, W: 16}); err != nil {
					return err
				}
				return bolttable.PutIndexEntry(tx, b.byPost, bolttable.NonUniqueEntryKey(c.stale, u64(14)), []byte{})
			}); err != nil {
				t.Fatal(err)
			}
			err := update(t, b.db, func(tx *bolttable.Tx) error { _, err := b.posts.Delete(tx, p); return err })
			wantCorruptIn(t, "the stale entry", err, "comments", bolttable.CorruptIndexStale, "by_post", fingerprintIn(t, b.db, u64(14)))
			if _, ok := storedRow(t, b.db, b.comments, u64(14)); !ok {
				t.Error("the refused delete's comment is gone")
			}
			if _, ok := storedRow(t, b.db, b.posts, p); !ok {
				t.Error("the refused delete's post is gone")
			}
		})
	}
}

// boomCodec is emptyCodec whose Decode panics over the stored bytes "boom".
type boomCodec struct{ emptyCodec }

func (boomCodec) Decode(b []byte, v *user) error {
	if string(b) == "boom" {
		panic("decode panic")
	}
	return emptyCodec{}.Decode(b, v)
}

// TestFlaggedTotalReraisesACodecPanic sums a flagged counter over a row
// whose decode panics: the panic reaches Total's caller as the app's, never
// as damage to the file.
func TestFlaggedTotalReraisesACodecPanic(t *testing.T) {
	var tb *bolttable.Table[uint64, user]
	var c *bolttable.Counter[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = bolttable.Must(bolttable.DefineTable(ns, 'b', "booms", bolttable.Uint64Key{}, boomCodec{}, bolttable.TableOptions{ID: "app.booms"}))
		c = defineCounter(t, tb, "rows", func(uint64, *user) (int64, error) { return 1, nil })
	})
	if err := update(t, db, func(tx *bolttable.Tx) error { return bolttable.SetDriftFlag(tx, c) }); err != nil {
		t.Fatal(err)
	}
	plantRow(t, db, tb, u64(1), []byte("boom"))
	defer func() {
		if p := recover(); p != "decode panic" {
			t.Errorf("recovered %v, want the codec's panic", p)
		}
	}()
	_, err := totalErr(t, db, c)
	t.Errorf("Total = %v, want the codec's panic", err)
}

func TestTotalAnswersDamage(t *testing.T) {
	setup := func(t *testing.T) (*bolttable.DB, *bolttable.Table[uint64, weighted], *bolttable.Counter[uint64, weighted]) {
		var tb *bolttable.Table[uint64, weighted]
		var sum *bolttable.Counter[uint64, weighted]
		db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
			tb = weightedTable(t, ns, 'w', "weights", bolttable.Uint64Key{})
			sum = defineCounter(t, tb, "sum", weightOf[uint64])
		})
		if err := update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, 1, &weighted{W: 3}) }); err != nil {
			t.Fatal(err)
		}
		return db, tb, sum
	}
	for _, c := range []struct {
		damage func(tx *bolttable.Tx, sum *bolttable.Counter[uint64, weighted]) error
		name   string
		what   bolttable.CorruptWhat
	}{
		{func(tx *bolttable.Tx, sum *bolttable.Counter[uint64, weighted]) error {
			return bolttable.PutStoredTotal(tx, sum, []byte{0, 0, 0, 0, 0, 0, 3})
		}, "a total of seven bytes", bolttable.CorruptTotal},
		{func(tx *bolttable.Tx, sum *bolttable.Counter[uint64, weighted]) error {
			return bolttable.DeleteStoredTotal(tx, sum)
		}, "no stored total", bolttable.CorruptTotal},
		{func(tx *bolttable.Tx, sum *bolttable.Counter[uint64, weighted]) error {
			return bolttable.DeleteCounterBucket(tx, sum)
		}, "no counters bucket", bolttable.CorruptMissing},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, tb, sum := setup(t)
			if err := update(t, db, func(tx *bolttable.Tx) error { return c.damage(tx, sum) }); err != nil {
				t.Fatal(err)
			}
			var err error
			view(t, db, func(r *bolttable.ReadTx) { _, err = sum.Total(r) })
			wantCorruptIn(t, "Total", err, "weights", c.what, "sum", "")
			err = update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, 2, &weighted{W: 1}) })
			wantCorruptIn(t, "a Put", err, "weights", c.what, "sum", "")
			if _, ok := storedRow(t, db, tb, u64(2)); ok {
				t.Error("the refused Put's row is stored")
			}
		})
	}
	t.Run("a ReadTx after its View or of another schema", func(t *testing.T) {
		db, _, sum := setup(t)
		var done *bolttable.ReadTx
		view(t, db, func(r *bolttable.ReadTx) { done = r })
		if _, err := sum.Total(done); !errors.Is(err, bolttable.ErrTxDone) {
			t.Errorf("Total after the View: %v, want ErrTxDone", err)
		}
		other, _, _ := setup(t)
		var err error
		view(t, other, func(r *bolttable.ReadTx) { _, err = sum.Total(r) })
		wantMisuse(t, "Total in another schema's open", err, "app.weights.sum")
	})
}

func putThroughCounter(t *testing.T, fn func(uint64, *user) (int64, error)) (fp string, err error) {
	t.Helper()
	var users *bolttable.Table[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		users = usersTable(t, ns)
		defineCounter(t, users, "weight", fn)
	})
	err = update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 7, &user{Name: "n"}) })
	return fingerprintIn(t, db, u64(7)), err
}

func panickingWeight(uint64, *user) (int64, error) { panic("weight panic") }

// deleteThroughPrefix deletes user 7 inside Update through a cascade
// "items" whose prefix function panics, declared by prefix or, with via,
// through an index of items, and answers user 7's fingerprint with the
// Delete's error.
func deleteThroughPrefix(t *testing.T, via bool) (fp string, err error) {
	t.Helper()
	var users *bolttable.Table[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		users = usersTable(t, ns)
		items := weightedTable(t, ns, 'i', "items", bolttable.BytesKey{})
		if via {
			byOwner := defineIndex(t, items, "by_owner", false, func(k []byte, _ *weighted) ([]bolttable.Entry, error) {
				return []bolttable.Entry{{Key: k[:8]}}, nil
			})
			_, err := bolttable.DefineCascadeIndex(users, byOwner, "items", panickingPrefix, cascadeOptions[uint64, []byte, weighted]())
			mustCascade(t, err)
			return
		}
		_, err := bolttable.DefineCascadePrefix(users, items, "items", panickingPrefix, cascadeOptions[uint64, []byte, weighted]())
		mustCascade(t, err)
	})
	if err := update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 7, &user{Name: "n"}) }); err != nil {
		t.Fatal(err)
	}
	err = update(t, db, func(tx *bolttable.Tx) error { _, err := users.Delete(tx, 7); return err })
	if _, ok := storedRow(t, db, users, u64(7)); !ok {
		t.Error("the user is gone after its cascade's prefix panicked")
	}
	return fingerprintIn(t, db, u64(7)), err
}

func panickingPrefix(uint64) []byte { panic("prefix panic") }

func nilWeight(_ uint64, v *user) (int64, error) {
	var m *user
	return int64(len(m.Name) + len(v.Name)), nil
}

func cascadeIntoMarkedChild(t *testing.T, marker string, logger *slog.Logger) error {
	o := storeOptions()
	o.Logger = logger
	f := markedStore(t, o)
	plantRow(t, f.db, f.notes, noteKey(1, "m"), []byte(`{"name":`+marker))
	return update(t, f.db, func(tx *bolttable.Tx) error { _, err := f.users.Delete(tx, 1); return err })
}

// failures is a testing.TB that records failures instead of failing the
// test; Fatal and FailNow end the helper's goroutine.
type failures struct {
	testing.TB
	mu   sync.Mutex
	text []string
}

func (*failures) Helper()                     {}
func (*failures) Log(...any)                  {}
func (*failures) Logf(string, ...any)         {}
func (f *failures) Error(a ...any)            { f.note(fmt.Sprint(a...)) }
func (f *failures) Errorf(s string, a ...any) { f.note(fmt.Sprintf(s, a...)) }
func (f *failures) Fatal(a ...any)            { f.note(fmt.Sprint(a...)); runtime.Goexit() }
func (f *failures) Fatalf(s string, a ...any) { f.note(fmt.Sprintf(s, a...)); runtime.Goexit() }
func (f *failures) FailNow()                  { f.note("FailNow"); runtime.Goexit() }
func (f *failures) note(s string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.text = append(f.text, s)
}

// recordFailures runs fn against a failures on its own goroutine.
func recordFailures(t *testing.T, fn func(tb testing.TB)) []string {
	t.Helper()
	f := &failures{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn(f)
	}()
	<-done
	return f.text
}

func TestGoldenCounterFindsAWrongTotal(t *testing.T) {
	var tb *bolttable.Table[uint64, weighted]
	var sum *bolttable.Counter[uint64, weighted]
	createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = weightedTable(t, ns, 'w', "weights", bolttable.Uint64Key{})
		sum = defineCounter(t, tb, "sum", weightOf[uint64])
	})
	path := filepath.Join(t.TempDir(), "counter.json")
	cases := []bolttabletest.IndexCase[uint64, weighted]{{Name: "a", Key: 1, Value: weighted{W: 3}}, {Name: "b", Key: 2, Value: weighted{W: 5}}}
	t.Setenv("UPDATE_GOLDEN", "1")
	if got := recordFailures(t, func(tb testing.TB) { bolttabletest.GoldenCounter(tb, sum, path, cases) }); len(got) != 0 {
		t.Fatalf("the first write failed: %q", got)
	}
	t.Setenv("UPDATE_GOLDEN", "")
	restore := bolttable.SkipDeleteTotals(1)
	t.Cleanup(restore)
	got := recordFailures(t, func(tb testing.TB) { bolttabletest.GoldenCounter(tb, sum, path, cases) })
	restore()
	if !slices.ContainsFunc(got, func(s string) bool {
		return strings.Contains(s, `case "a"`) && strings.Contains(s, "lowered the total by 0")
	}) {
		t.Errorf("a delete that left the stored total wrong gave %q, want a failure naming case a's total", got)
	}
}
