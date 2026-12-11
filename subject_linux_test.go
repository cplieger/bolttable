package bolttable_test

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/ordkey"
)

// subjectRuleCase is one arm of TestSubjectRules: run answers an error
// for a refused subject and nil for an accepted one. A unit that adds a
// call checking subjects appends its arm from its own test file's init
// function.
type subjectRuleCase struct {
	run  func(t *testing.T) error
	want error // nil for a subject the call accepts
	name string
}

var subjectRuleCases []subjectRuleCase

func init() {
	subjectRuleCases = append(subjectRuleCases,
		subjectRuleCase{name: "Key of another table's subject", want: bolttable.ErrMisuse, run: func(t *testing.T) error {
			f := newFixture(t)
			s, err := f.notes.Subject([]byte("n1"))
			if err != nil {
				t.Fatal(err)
			}
			_, err = f.users.Key(s)
			return err
		}},
		subjectRuleCase{name: "Key of an empty subject", want: bolttable.ErrMisuse, run: func(t *testing.T) error {
			_, err := newFixture(t).users.Key(nil)
			return err
		}},
		subjectRuleCase{name: "Key of a prefix with no remainder", want: bolttable.ErrMisuse, run: func(t *testing.T) error {
			_, err := newFixture(t).notes.Key(bolttable.Subject("n"))
			return err
		}},
		subjectRuleCase{name: "Key of a remainder over the engine's key limit", want: bolttable.ErrMisuse, run: func(t *testing.T) error {
			_, err := newFixture(t).notes.Key(append(bolttable.Subject("n"), bytes.Repeat([]byte{1}, 32769)...))
			return err
		}},
		subjectRuleCase{name: "Key of a remainder at the engine's key limit", run: func(t *testing.T) error {
			_, err := newFixture(t).notes.Key(append(bolttable.Subject("n"), bytes.Repeat([]byte{1}, 32768)...))
			return err
		}},
		subjectRuleCase{name: "Subject of an empty key", want: bolttable.ErrEmptyKey, run: func(t *testing.T) error {
			_, err := newFixture(t).notes.Subject(nil)
			return err
		}},
		subjectRuleCase{name: "Subject of a key over the engine's key limit", want: bolttable.ErrTooLarge, run: func(t *testing.T) error {
			_, err := newFixture(t).notes.Subject(bytes.Repeat([]byte{1}, 32769))
			return err
		}},
	)
}

func TestSubjectRules(t *testing.T) {
	for _, c := range subjectRuleCases {
		t.Run(c.name, func(t *testing.T) {
			err := c.run(t)
			if c.want == nil {
				if err != nil {
					t.Errorf("%v, want the subject accepted", err)
				}
				return
			}
			if !errors.Is(err, c.want) {
				t.Errorf("%v, want %v", err, c.want)
			}
		})
	}
	t.Run("Subject is the prefix then the stored key bytes", func(t *testing.T) {
		f := newFixture(t)
		s, err := f.users.Subject(7)
		if err != nil || !bytes.Equal(s, append([]byte{'u'}, u64(7)...)) {
			t.Errorf("Subject(7) = %x, %v, want 75 then 7's eight bytes", s, err)
		}
		k, err := f.users.Key(s)
		if err != nil || k != 7 {
			t.Errorf("Key(Subject(7)) = %d, %v, want 7", k, err)
		}
	})
}

// keyCase round-trips random keys of one key codec through Subject, Key
// and KeyIn on a store of its own.
type keyCase interface {
	name() string
	roundTrip(t *testing.T, rnd *rand.Rand)
}

type codecCase[K any] struct {
	codec bolttable.KeyCodec[K]
	gen   func(rnd *rand.Rand) K
	equal func(a, b K) bool
	label string
}

func (c codecCase[K]) name() string { return c.label }

func (c codecCase[K]) roundTrip(t *testing.T, rnd *rand.Rand) {
	var tb *bolttable.Table[K, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		if tb, err = bolttable.DefineTable(ns, 'k', "keys", c.codec, bolttable.JSON[user](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.keys"}); err != nil {
			t.Fatal(err)
		}
	})
	for range 50 {
		k := c.gen(rnd)
		s, err := tb.Subject(k)
		if err != nil {
			t.Fatalf("Subject(%v): %v", k, err)
		}
		if want := append([]byte{'k'}, c.codec.AppendKey(nil, k)...); !bytes.Equal(s, want) {
			t.Errorf("Subject(%v) = %x, want %x", k, s, want)
		}
		got, err := tb.Key(s)
		if err != nil || !c.equal(got, k) {
			t.Errorf("Key(Subject(%v)) = %v, %v", k, got, err)
		}
		view(t, db, func(r *bolttable.ReadTx) {
			got, err := tb.KeyIn(r, s)
			if err != nil || !c.equal(got, k) {
				t.Errorf("KeyIn(Subject(%v)) = %v, %v", k, got, err)
			}
		})
	}
}

func TestTableKeyRoundTrip(t *testing.T) {
	rnd := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // reproducible test keys
	randBytes := func(rnd *rand.Rand) []byte {
		b := make([]byte, 1+rnd.IntN(40))
		for i := range b {
			b[i] = byte(rnd.IntN(256))
		}
		return b
	}
	randString := func(rnd *rand.Rand) string { return string(randBytes(rnd)) }
	type pair struct {
		a string
		b int64
	}
	ordered := bolttable.OrderedKey(bolttable.OrderedKeyOptions{Format: "dev.app.pair"},
		func(dst []byte, k pair) []byte { return ordkey.AppendInt64(ordkey.AppendString(dst, k.a), k.b) },
		func(r *ordkey.Reader) (pair, error) {
			a, err := r.ReadString()
			if err != nil {
				return pair{}, err
			}
			b, err := r.ReadInt64()
			return pair{a, b}, err
		})
	for _, c := range []keyCase{
		codecCase[uint64]{label: "Uint64Key", codec: bolttable.Uint64Key{}, gen: func(r *rand.Rand) uint64 { return r.Uint64() }, equal: eq[uint64]},
		codecCase[[]byte]{label: "BytesKey", codec: bolttable.BytesKey{}, gen: randBytes, equal: bytes.Equal},
		codecCase[string]{label: "StringKey", codec: bolttable.StringKey{}, gen: randString, equal: eq[string]},
		codecCase[int64]{label: "Int64Key", codec: bolttable.Int64Key{}, gen: func(r *rand.Rand) int64 { return r.Int64() - r.Int64() }, equal: eq[int64]},
		codecCase[time.Time]{label: "TimeKey", codec: bolttable.TimeKey{}, gen: func(r *rand.Rand) time.Time {
			return time.Unix(0, r.Int64N(1<<62)).UTC()
		}, equal: func(a, b time.Time) bool { return a.Equal(b) }},
		codecCase[pair]{label: "OrderedKey", codec: ordered, gen: func(r *rand.Rand) pair { return pair{randString(r), r.Int64() - r.Int64()} }, equal: eq[pair]},
	} {
		t.Run(c.name(), func(t *testing.T) { c.roundTrip(t, rnd) })
	}
	t.Run("a refused remainder", func(t *testing.T) {
		s := append(bolttable.Subject("u"), 1, 2, 3)
		var fps []string
		for range 2 {
			f := newFixture(t)
			_, err := f.users.Key(s)
			wantCorrupt(t, "Key", err, bolttable.CorruptRowKey, "", "")
			var inErr error
			view(t, f.db, func(r *bolttable.ReadTx) { _, inErr = f.users.KeyIn(r, s) })
			fp := fingerprintIn(t, f.db, []byte{1, 2, 3})
			wantCorrupt(t, "KeyIn", inErr, bolttable.CorruptRowKey, "", fp)
			fps = append(fps, fp)
		}
		if fps[0] == "" || fps[0] == fps[1] {
			t.Errorf("KeyIn's fingerprints over two files = %q, want two distinct ones", fps)
		}
	})
	t.Run("a changed remainder parses to another key", func(t *testing.T) {
		f := newFixture(t)
		mustPutIn(t, f.db, f.notes, []byte("abc"), user{})
		s, err := f.notes.Subject([]byte("abc"))
		if err != nil {
			t.Fatal(err)
		}
		s[2] = 'x'
		k, err := f.notes.Key(s)
		if err != nil || string(k) != "axc" {
			t.Fatalf("Key of a changed subject = %q, %v, want axc", k, err)
		}
		var found bool
		view(t, f.db, func(r *bolttable.ReadTx) { _, found, err = f.notes.Get(r, k) })
		if found || err != nil {
			t.Errorf("Get of the changed key = %v, %v, want not found", found, err)
		}
	})
	t.Run("Key reads no file", func(t *testing.T) {
		s := mustSchema(t, "app")
		users := usersTable(t, mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}))
		k, err := users.Key(append(bolttable.Subject("u"), u64(5)...))
		if err != nil || k != 5 {
			t.Errorf("Key on a schema with no open = %d, %v, want 5", k, err)
		}
	})
}

func eq[T comparable](a, b T) bool { return a == b }
