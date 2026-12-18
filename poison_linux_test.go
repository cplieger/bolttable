package bolttable_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
	bolterrors "go.etcd.io/bbolt/errors"
)

func init() {
	corruptProducerCases = append(corruptProducerCases,
		corruptProducerCase{name: "Put colliding with a unique holder that does not decode", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantEntry(t, f, "k@x", 9)
			plantRow(t, f.db, f.users, u64(9), []byte("{"))
			err := update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Email: "k@x"}) })
			return undecodable(t, f, 9), err
		}},
		corruptProducerCase{name: "Put colliding with a unique holder at a nested bucket", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantEntry(t, f, "k@x", 9)
			if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.PutNestedBucket(tx, f.users, u64(9)) }); err != nil {
				t.Fatal(err)
			}
			err := update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Email: "k@x"}) })
			return undecodable(t, f, 9), err
		}},
		corruptProducerCase{name: "Put over a nested bucket under a codec that decodes any bytes", run: func(t *testing.T) (bolttable.CorruptError, error) {
			var tb *bolttable.Table[uint64, user]
			db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
				tb = bolttable.Must(bolttable.DefineTable(ns, 'e', "empties", bolttable.Uint64Key{}, emptyCodec{}, bolttable.TableOptions{ID: "app.empties"}))
			})
			if err := update(t, db, func(tx *bolttable.Tx) error { return bolttable.PutNestedBucket(tx, tb, u64(1)) }); err != nil {
				t.Fatal(err)
			}
			err := update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, 1, &user{Name: "x"}) })
			return bolttable.CorruptError{
				Namespace: "app", Table: "empties", Key: fingerprintIn(t, db, u64(1)), What: bolttable.CorruptRowValue,
				Subject: append(bolttable.Subject("e"), u64(1)...),
			}, err
		}},
	)
}

// faultCodec is JSON that refuses to encode a user named "codec-error".
type faultCodec struct{}

var errCodecRefuses = errors.New("codec refuses")

func (faultCodec) Format() string   { return "dev.app.fault" }
func (faultCodec) Revision() string { return "1" }
func (faultCodec) Append(dst []byte, v *user) ([]byte, error) {
	if v.Name == "codec-error" {
		return nil, errCodecRefuses
	}
	b, err := json.Marshal(v)
	return append(dst, b...), err
}
func (faultCodec) Decode(b []byte, v *user) error { return json.Unmarshal(b, v) }
func (faultCodec) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("dev.app.fault"))
}

var errIndexRefuses = errors.New("index refuses")

// faultEntries indexes a user's email, and fails for the names
// "index-error" and "index-panic".
func faultEntries(_ uint64, v *user) ([]bolttable.Entry, error) {
	switch v.Name {
	case "index-error":
		return nil, errIndexRefuses
	case "index-panic":
		panic("index panic")
	}
	if v.Email == "" {
		return nil, nil
	}
	return []bolttable.Entry{{Key: []byte(v.Email)}}, nil
}

var errWeightRefuses = errors.New("weight refuses")

// faultWeight is 1 a row, math.MaxInt64 for a user named "huge", and
// fails for "counter-error" and "counter-panic".
func faultWeight(_ uint64, v *user) (int64, error) {
	switch v.Name {
	case "counter-error":
		return 0, errWeightRefuses
	case "counter-panic":
		panic("weight panic")
	case "huge":
		return math.MaxInt64, nil
	}
	return 1, nil
}

// poisonStore is a store whose table app.users (faultCodec) has the
// unique index by_email over faultEntries and the counter weight over
// faultWeight, with app.notes (BytesKey) under a prefix cascade, and a
// table of another schema.
type poisonStore struct {
	db      *bolttable.DB
	users   *bolttable.Table[uint64, user]
	notes   *bolttable.Table[[]byte, user]
	foreign *bolttable.Table[uint64, user]
	byEmail *bolttable.Index[uint64, user]
}

func newPoisonStore(t *testing.T) *poisonStore {
	t.Helper()
	s := &poisonStore{}
	s.db, _ = createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		if s.users, err = bolttable.DefineTable(ns, 'u', "users", bolttable.Uint64Key{}, bolttable.Codec[user](faultCodec{}), bolttable.TableOptions{ID: "app.users"}); err != nil {
			t.Fatal(err)
		}
		s.byEmail = defineIndex(t, s.users, "by_email", true, faultEntries)
		defineCounter(t, s.users, "weight", faultWeight)
		if s.notes, err = bolttable.DefineTable(ns, 'n', "notes", bolttable.BytesKey{}, bolttable.JSON[user](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.notes"}); err != nil {
			t.Fatal(err)
		}
		_, err = bolttable.DefineCascadePrefix(s.users, s.notes, "notes", u64, cascadeOptions[uint64, []byte, user]())
		mustCascade(t, err)
	})
	other := mustSchema(t, "other")
	s.foreign = usersTable(t, mustNamespace(t, other, "app", bolttable.NamespaceOptions{ID: "app"}))
	if err := update(t, s.db, func(tx *bolttable.Tx) error {
		return s.users.Put(tx, 1, &user{Email: "a@x", Name: "a"})
	}); err != nil {
		t.Fatal(err)
	}
	return s
}

// poisonCase is one arm of TestPoisoningMatrix: setup prepares the store
// in a committed write of its own, and fault makes the mutation that
// faults inside the function under test. A unit that adds a fault
// appends its arm from its own test file's init function.
type poisonCase struct {
	setup func(t *testing.T, s *poisonStore)
	fault func(t *testing.T, s *poisonStore, tx *bolttable.Tx) error
	want  func(t *testing.T, err error)
	name  string
}

func wantIs(target error) func(t *testing.T, err error) {
	return func(t *testing.T, err error) {
		t.Helper()
		if !errors.Is(err, target) {
			t.Errorf("fault = %v, want %v", err, target)
		}
	}
}

func wantCallback(kind bolttable.CallbackKind) func(t *testing.T, err error) {
	return func(t *testing.T, err error) {
		t.Helper()
		if ce, ok := errors.AsType[*bolttable.CallbackError](err); !ok || ce.Kind != kind {
			t.Errorf("fault = %v, want a *CallbackError of kind %s", err, kind)
		}
	}
}

func wantCorruptWhat(what bolttable.CorruptWhat) func(t *testing.T, err error) {
	return func(t *testing.T, err error) {
		t.Helper()
		if ce, ok := errors.AsType[*bolttable.CorruptError](err); !ok || ce.What != what {
			t.Errorf("fault = %v, want a *CorruptError %q", err, what)
		}
	}
}

func rawUser(t *testing.T, s *poisonStore, key []byte, ref bolttable.TableRef) {
	t.Helper()
	if err := update(t, s.db, func(tx *bolttable.Tx) error { return bolttable.PutRawRow(tx, ref, key, []byte("{not json")) }); err != nil {
		t.Fatal(err)
	}
}

var poisonCases = []poisonCase{
	{name: "ErrMisuse from a nil value", want: wantIs(bolttable.ErrMisuse), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		return s.users.Put(tx, 2, nil)
	}},
	{name: "ErrMisuse from a table of another schema", want: wantIs(bolttable.ErrMisuse), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		return s.foreign.Put(tx, 2, &user{Name: "b"})
	}},
	{name: "a codec error", fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		return s.users.Put(tx, 2, &user{Name: "codec-error"})
	}, want: func(t *testing.T, err error) {
		if !errors.Is(err, bolttable.ErrMisuse) || !errors.Is(err, errCodecRefuses) {
			t.Errorf("fault = %v, want ErrMisuse wrapping the codec's error", err)
		}
	}},
	{name: "an index error", want: wantCallback(bolttable.CallbackIndex), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		return s.users.Put(tx, 2, &user{Name: "index-error"})
	}},
	{name: "an index panic", want: wantCallback(bolttable.CallbackIndex), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		return s.users.Put(tx, 2, &user{Name: "index-panic"})
	}},
	{name: "a counter error", want: wantCallback(bolttable.CallbackCounter), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		return s.users.Put(tx, 2, &user{Name: "counter-error"})
	}},
	{name: "a counter panic", want: wantCallback(bolttable.CallbackCounter), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		return s.users.Put(tx, 2, &user{Name: "counter-panic"})
	}},
	{
		name: "a corrupt old row", want: wantCorruptWhat(bolttable.CorruptRowValue),
		setup: func(t *testing.T, s *poisonStore) { rawUser(t, s, u64(7), s.users) },
		fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
			return s.users.Put(tx, 7, &user{Name: "g"})
		},
	},
	{
		name: "a nested bucket at the row's key", want: wantCorruptWhat(bolttable.CorruptRowValue),
		setup: func(t *testing.T, s *poisonStore) {
			if err := update(t, s.db, func(tx *bolttable.Tx) error { return bolttable.PutNestedBucket(tx, s.users, u64(7)) }); err != nil {
				t.Fatal(err)
			}
		},
		fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
			return s.users.Put(tx, 7, &user{Name: "g"})
		},
	},
	{
		name: "a corrupt cascade child", want: wantCorruptWhat(bolttable.CorruptRowValue),
		setup: func(t *testing.T, s *poisonStore) { rawUser(t, s, append(u64(1), 'x'), s.notes) },
		fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
			_, err := s.users.Delete(tx, 1)
			return err
		},
	},
	{name: "ErrEmptyKey", want: wantIs(bolttable.ErrEmptyKey), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		return s.notes.Put(tx, nil, &user{Name: "n"})
	}},
	{name: "ErrTooLarge", want: wantIs(bolttable.ErrTooLarge), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		return s.notes.Put(tx, bytes.Repeat([]byte{'k'}, 32769), &user{Name: "n"})
	}},
	{name: "ErrCounterRange", want: wantIs(bolttable.ErrCounterRange), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		return s.users.Put(tx, 9, &user{Name: "huge"})
	}},
	{name: "ErrInternal from a prevented engine error", want: wantIs(bolttable.ErrInternal), fault: func(t *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		defer bolttable.SetBucketWriteFault(1, bolterrors.ErrBucketExists)()
		return s.users.Put(tx, 2, &user{Name: "b"})
	}},
	{name: "ErrInternal from a row write the engine refuses as a nested bucket", want: wantIs(bolttable.ErrInternal), fault: func(t *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		defer bolttable.SetBucketWriteFault(1, bolterrors.ErrIncompatibleValue)()
		return s.users.Put(tx, 2, &user{Name: "b"})
	}},
	{name: "ErrInvalidFile from a memory fault in a cursor", want: wantIs(bolttable.ErrInvalidFile), fault: func(t *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		defer bolttable.SetCursorHook(memoryFault)()
		return s.users.Put(tx, 2, &user{Name: "b"})
	}},
	{name: "an engine error at stage 8 after the row's write", want: wantIs(bolttable.ErrInternal), fault: func(t *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		defer bolttable.SetBucketWriteFault(2, bolterrors.ErrTxNotWritable)()
		return s.users.Put(tx, 2, &user{Email: "b@x", Name: "b"})
	}},
	{name: "a damaged structure at stage 8", want: wantCorruptWhat(bolttable.CorruptIndexEntry), fault: func(t *testing.T, s *poisonStore, tx *bolttable.Tx) error {
		defer bolttable.SetBucketWriteFault(2, bolterrors.ErrIncompatibleValue)()
		return s.users.Put(tx, 2, &user{Email: "b@x", Name: "b"})
	}},
}

func TestPoisoningMatrix(t *testing.T) {
	errOwn := errors.New("the function's own error")
	for _, c := range poisonCases {
		for _, w := range writers {
			for _, own := range []error{nil, errOwn} {
				name := c.name + " under " + w.name
				if own != nil {
					name += " returning its own error"
				}
				t.Run(name, func(t *testing.T) {
					s := newPoisonStore(t)
					if c.setup != nil {
						c.setup(t, s)
					}
					before := servedID(t, s.db)
					var fault, held error
					answer := w.w(t.Context(), s.db, func(tx *bolttable.Tx) error {
						if err := s.users.Put(tx, 5, &user{Name: "e"}); err != nil {
							t.Errorf("the write before the fault = %v", err)
						}
						fault = c.fault(t, s, tx)
						held = tx.Err()
						return own
					})
					if fault == nil {
						t.Fatal("the mutation answered nil, want its fault")
					}
					c.want(t, fault)
					if held != fault { //nolint:errorlint // Tx.Err is the identical fault value
						t.Errorf("Tx.Err = %v, want the fault %v", held, fault)
					}
					if !errors.Is(answer, fault) {
						t.Errorf("answer = %v, want it to match the fault %v", answer, fault)
					}
					if own == nil && answer != fault { //nolint:errorlint // a function that returned nil gets the fault itself
						t.Errorf("answer = %v, want the fault itself", answer)
					}
					if own != nil && !errors.Is(answer, own) {
						t.Errorf("answer = %v, want it to match the function's own error", answer)
					}
					if after := servedID(t, s.db); after != before {
						t.Errorf("the served transaction ID moved from %d to %d, want nothing committed", before, after)
					}
					if _, ok := storedRow(t, s.db, s.users, u64(5)); ok {
						t.Error("the function's write before the fault committed")
					}
				})
			}
		}
	}
}

// laterMutation is one arm of TestLaterMutationsAnswerThePoison: a
// mutation called on a poisoned transaction. A unit that adds a mutation
// appends its arm from its own test file's init function.
type laterMutation struct {
	call func(s *poisonStore, tx *bolttable.Tx) error
	name string
}

var laterMutations = []laterMutation{
	{name: "Put", call: func(s *poisonStore, tx *bolttable.Tx) error { return s.users.Put(tx, 3, &user{Name: "c"}) }},
	{name: "Insert", call: func(s *poisonStore, tx *bolttable.Tx) error { return s.users.Insert(tx, 3, &user{Name: "c"}) }},
	{name: "UpdateExisting", call: func(s *poisonStore, tx *bolttable.Tx) error {
		return s.users.UpdateExisting(tx, 1, &user{Name: "c"})
	}},
	{name: "Delete", call: func(s *poisonStore, tx *bolttable.Tx) error {
		_, err := s.users.Delete(tx, 1)
		return err
	}},
}

func TestLaterMutationsAnswerThePoison(t *testing.T) {
	for _, m := range laterMutations {
		t.Run(m.name, func(t *testing.T) {
			s := newPoisonStore(t)
			_ = update(t, s.db, func(tx *bolttable.Tx) error {
				fault := s.users.Put(tx, 2, nil)
				var writes []string
				restore := bolttable.SetBucketWriteRecorder(func(b string) { writes = append(writes, b) })
				t.Cleanup(restore)
				err := m.call(s, tx)
				restore()
				if err != fault { //nolint:errorlint // the identical error value
					t.Errorf("%s = %v, want the identical fault %v", m.name, err, fault)
				}
				if len(writes) != 0 {
					t.Errorf("%s wrote buckets %q on a poisoned transaction", m.name, writes)
				}
				return nil
			})
		})
	}
}

func TestReadsWorkWhenPoisoned(t *testing.T) {
	s := newPoisonStore(t)
	_ = update(t, s.db, func(tx *bolttable.Tx) error {
		if err := s.users.Put(tx, 2, &user{Email: "b@x", Name: "b"}); err != nil {
			t.Fatal(err)
		}
		before := bolttable.IndexStored(tx.Read(), s.byEmail)
		err := s.users.Put(tx, 8, &user{Email: "h@x", Name: "huge"})
		if !errors.Is(err, bolttable.ErrCounterRange) || tx.Err() != err { //nolint:errorlint // Tx.Err is the identical fault
			t.Fatalf("Put = %v, Tx.Err = %v; want the stage-7 ErrCounterRange fault", err, tx.Err())
		}
		if v, found, err := s.users.Get(tx.Read(), 2); err != nil || !found || v.Name != "b" {
			t.Errorf("Get of the earlier write = %+v, %v, %v, want {Name:b}", v, found, err)
		}
		if _, found, err := s.users.Get(tx.Read(), 8); err != nil || found {
			t.Errorf("Get of the failed mutation's row = %v, %v, want (false, nil)", found, err)
		}
		var keys []uint64
		if err := s.users.Scan(tx.Read(), bolttable.Range{}, func(k uint64, _ *user) (bool, error) {
			keys = append(keys, k)
			return true, nil
		}); err != nil || !slices.Equal(keys, []uint64{1, 2}) {
			t.Errorf("Scan = %v, %v, want rows [1 2]", keys, err)
		}
		if after := bolttable.IndexStored(tx.Read(), s.byEmail); len(after) != len(before) {
			t.Errorf("by_email holds %d entries after the fault, %d before", len(after), len(before))
		}
		if _, err := tx.Read().Declarations(); err != nil {
			t.Errorf("Declarations on a poisoned transaction = %v, want an answer", err)
		}
		return nil
	})
}

// cleanRefusal is one arm of TestCleanRefusalsLeaveNoTrace: refuse makes
// a call that answers a clean refusal, which match checks. A unit that
// adds a clean refusal appends its arm from its own test file's init
// function.
type cleanRefusal struct {
	refuse func(s *poisonStore, tx *bolttable.Tx) error
	match  func(err error) bool
	name   string
}

var cleanRefusals = []cleanRefusal{
	{name: "*ConflictError", refuse: func(s *poisonStore, tx *bolttable.Tx) error {
		return s.users.Put(tx, 4, &user{Email: "a@x", Name: "d"})
	}, match: func(err error) bool {
		_, ok := errors.AsType[*bolttable.ConflictError](err)
		return ok && errors.Is(err, bolttable.ErrConflict)
	}},
	{name: "ErrExists", refuse: func(s *poisonStore, tx *bolttable.Tx) error {
		return s.users.Insert(tx, 1, &user{Email: "z@x", Name: "z"})
	}, match: func(err error) bool { return errors.Is(err, bolttable.ErrExists) }},
	{name: "ErrNotFound", refuse: func(s *poisonStore, tx *bolttable.Tx) error {
		return s.users.UpdateExisting(tx, 4, &user{Email: "z@x", Name: "z"})
	}, match: func(err error) bool { return errors.Is(err, bolttable.ErrNotFound) }},
}

func TestCleanRefusalsLeaveNoTrace(t *testing.T) {
	for _, c := range cleanRefusals {
		t.Run(c.name, func(t *testing.T) {
			s := newPoisonStore(t)
			var refusal error
			err := update(t, s.db, func(tx *bolttable.Tx) error {
				var writes []string
				restore := bolttable.SetBucketWriteRecorder(func(b string) { writes = append(writes, b) })
				t.Cleanup(restore)
				refusal = c.refuse(s, tx)
				restore()
				if len(writes) != 0 {
					t.Errorf("the refused call wrote buckets %q", writes)
				}
				if tx.Err() != nil {
					t.Errorf("Tx.Err = %v after a clean refusal, want nil", tx.Err())
				}
				return s.users.Put(tx, 5, &user{Email: "e@x", Name: "e"})
			})
			if !c.match(refusal) {
				t.Fatalf("the call answered %v, want its clean refusal", refusal)
			}
			if err != nil {
				t.Fatalf("the transaction = %v, want its other write to commit", err)
			}
			if _, ok := storedRow(t, s.db, s.users, u64(5)); !ok {
				t.Error("the transaction's other write did not commit")
			}
			wantClean(t, s.db)
		})
	}
}

func TestCleanRefusalNeverFollowsAWrite(t *testing.T) {
	if !bolttable.RefusalCheckOn() {
		t.Fatal("the test build runs without the clean-refusal check")
	}
	s := newPoisonStore(t)
	_ = update(t, s.db, func(tx *bolttable.Tx) error {
		if !bolttable.RefusalAfterWritePanics(tx) {
			t.Error("a clean refusal after a write did not panic")
		}
		if bolttable.RefusalBeforeWritePanics(tx) {
			t.Error("a clean refusal before any write panicked")
		}
		return nil
	})
}

func TestPoisonJoinNeverDuplicates(t *testing.T) {
	s := newPoisonStore(t)
	var fault error
	answer := update(t, s.db, func(tx *bolttable.Tx) error {
		fault = s.users.Put(tx, 2, nil)
		return fault
	})
	if answer != fault { //nolint:errorlint // the mutation's own error comes back unchanged
		t.Errorf("returning the mutation's error answered %v, want it unchanged", answer)
	}
	var wrapped error
	answer = update(t, s.db, func(tx *bolttable.Tx) error {
		wrapped = fmt.Errorf("saving b: %w", s.users.Put(tx, 2, nil))
		return wrapped
	})
	if answer != wrapped { //nolint:errorlint // an error matching the fault comes back as is
		t.Errorf("returning an error wrapping the fault answered %v, want it as is", answer)
	}
	own := errors.New("own")
	answer = update(t, s.db, func(tx *bolttable.Tx) error {
		fault = s.users.Put(tx, 2, nil)
		return own
	})
	j, ok := answer.(interface{ Unwrap() []error })
	if !ok || len(j.Unwrap()) != 2 || j.Unwrap()[0] != own || j.Unwrap()[1] != fault { //nolint:errorlint // the join holds the identical values
		t.Errorf("returning its own error answered %v, want a join of exactly the own error and the fault", answer)
	}
}

func TestPoisonOutranksContextEnd(t *testing.T) {
	for _, w := range writers {
		t.Run(w.name, func(t *testing.T) {
			s := newPoisonStore(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			runs := 0
			var fault error
			answer := w.w(ctx, s.db, func(tx *bolttable.Tx) error {
				runs++
				fault = s.users.Put(tx, 2, nil)
				cancel()
				return nil
			})
			if answer != fault || errors.Is(answer, context.Canceled) { //nolint:errorlint // the poisoning answer is the fault itself
				t.Errorf("answer = %v, want the poisoning answer %v", answer, fault)
			}
			if runs != 1 {
				t.Errorf("fn ran %d times, want once with no solo run", runs)
			}
		})
	}
}

// TestNilTxAnswersTxDone makes each mutation on a nil *Tx, an app's
// programming error, which answers ErrTxDone as a read on a nil *ReadTx
// does.
func TestNilTxAnswersTxDone(t *testing.T) {
	f := newFixture(t)
	var tx *bolttable.Tx
	for _, c := range []struct {
		call func() error
		name string
	}{
		{name: "Put", call: func() error { return f.users.Put(tx, 1, &user{Name: "a"}) }},
		{name: "Insert", call: func() error { return f.users.Insert(tx, 1, &user{Name: "a"}) }},
		{name: "UpdateExisting", call: func() error { return f.users.UpdateExisting(tx, 1, &user{Name: "a"}) }},
		{name: "Delete", call: func() error { _, err := f.users.Delete(tx, 1); return err }},
		{name: "DeleteDamaged", call: func() error { _, err := f.users.DeleteDamaged(tx, 1); return err }},
		{name: "NextID", call: func() error { _, err := f.users.NextID(tx); return err }},
		{name: "RaiseSequence", call: func() error { return f.users.RaiseSequence(tx, 9) }},
		{name: "Tx.SetOp", call: func() error { return tx.SetOp(bolttable.Op{Now: stampBase}) }},
		{name: "Tx.Stamp", call: func() error { _, err := tx.Stamp(); return err }},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := c.call(); !errors.Is(err, bolttable.ErrTxDone) {
				t.Errorf("%s on a nil Tx = %v, want ErrTxDone", c.name, err)
			}
		})
	}
}

func TestCreateInitAnswersItsPoison(t *testing.T) {
	for _, c := range []struct {
		fault func(tx *bolttable.Tx, users *bolttable.Table[uint64, user]) error
		want  error
		name  string
	}{
		{name: "a nil-value Put", want: bolttable.ErrMisuse, fault: func(tx *bolttable.Tx, users *bolttable.Table[uint64, user]) error {
			return users.Put(tx, 1, nil)
		}},
		{name: "a Stamp with no Op", want: bolttable.ErrNoOp, fault: func(tx *bolttable.Tx, _ *bolttable.Table[uint64, user]) error {
			_, err := tx.Stamp()
			return err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := mustSchema(t, "app")
			users := usersTable(t, mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}))
			path := filepath.Join(t.TempDir(), "x.db")
			db, err := bolttable.Create(t.Context(), path, s, storeOptions(), func(tx *bolttable.Tx) error {
				if err := users.Put(tx, 2, &user{Name: "kept"}); err != nil {
					t.Fatal(err)
				}
				_ = c.fault(tx, users)
				return nil
			})
			closeIfOpen(t, db)
			if !errors.Is(err, c.want) {
				t.Errorf("Create = %v, want the init's fault %v", err, c.want)
			}
			if _, serr := os.Stat(path); !errors.Is(serr, fs.ErrNotExist) {
				t.Errorf("the data file exists after a poisoned init (%v)", serr)
			}
		})
	}
}
