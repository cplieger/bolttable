package bolttable_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	writePaths = append(writePaths,
		writePath{name: "Insert of a new row", run: func(t *testing.T, f *fixture) {
			if err := update(t, f.db, func(tx *bolttable.Tx) error {
				return f.users.Insert(tx, 6, &user{Email: "f@x", Name: "f", Tags: []string{"t1"}})
			}); err != nil {
				t.Fatal(err)
			}
		}},
		writePath{name: "UpdateExisting changing every entry", run: func(t *testing.T, f *fixture) {
			if err := update(t, f.db, func(tx *bolttable.Tx) error {
				return f.users.UpdateExisting(tx, 1, &user{Email: "a3@x", Name: "a3", Tags: []string{"t3"}})
			}); err != nil {
				t.Fatal(err)
			}
		}},
	)
}

// seeded is a fixture holding seedRows.
func seeded(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t)
	for k, v := range seedRows {
		mustPut(t, f, k, v)
	}
	return f
}

// storedUser answers the row stored at k in f's users table, decoded.
func storedUser(t *testing.T, f *fixture, k uint64) (user, bool) {
	t.Helper()
	b, ok := storedRow(t, f.db, f.users, u64(k))
	if !ok {
		return user{}, false
	}
	var v user
	if err := bolttable.JSON[user](bolttable.JSONOptions{}).Decode(b, &v); err != nil {
		t.Fatalf("row %d does not decode: %v", k, err)
	}
	return v, true
}

func TestInsertAbsentAndPresent(t *testing.T) {
	f := seeded(t)
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		return f.users.Insert(tx, 4, &user{Email: "d@x", Name: "d"})
	}); err != nil {
		t.Fatalf("Insert of an absent key = %v, want nil", err)
	}
	if v, ok := storedUser(t, f, 4); !ok || v.Name != "d" {
		t.Errorf("row 4 = %+v, %v; want the inserted row", v, ok)
	}
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		return f.users.Insert(tx, 1, &user{Email: "z@x", Name: "z"})
	})
	if !errors.Is(err, bolttable.ErrExists) {
		t.Fatalf("Insert of a present key = %v, want ErrExists", err)
	}
	if v, _ := storedUser(t, f, 1); v.Name != seedRows[1].Name {
		t.Errorf("row 1 = %+v after a refused Insert, want it unchanged", v)
	}
	wantClean(t, f.db)
}

func TestUpdateExistingPresentAndAbsent(t *testing.T) {
	f := seeded(t)
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		return f.users.UpdateExisting(tx, 2, &user{Email: "b2@x", Name: "b2"})
	}); err != nil {
		t.Fatalf("UpdateExisting of a present key = %v, want nil", err)
	}
	if v, _ := storedUser(t, f, 2); v.Name != "b2" {
		t.Errorf("row 2 = %+v, want the updated row", v)
	}
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		return f.users.UpdateExisting(tx, 9, &user{Name: "i"})
	})
	if !errors.Is(err, bolttable.ErrNotFound) {
		t.Fatalf("UpdateExisting of an absent key = %v, want ErrNotFound", err)
	}
	if _, ok := storedUser(t, f, 9); ok {
		t.Error("UpdateExisting created row 9")
	}
	for _, key := range [][]byte{nil, bytes.Repeat([]byte{'k'}, 32769)} {
		err := update(t, f.db, func(tx *bolttable.Tx) error {
			if err := f.notes.UpdateExisting(tx, key, &user{Name: "n"}); !errors.Is(err, bolttable.ErrNotFound) {
				t.Errorf("UpdateExisting of a %d-byte key = %v, want ErrNotFound", len(key), err)
			}
			if tx.Err() != nil {
				t.Errorf("after a key that can hold no row, Tx.Err = %v, want nil", tx.Err())
			}
			return nil
		})
		if err != nil {
			t.Errorf("the transaction = %v, want nil", err)
		}
	}
	wantClean(t, f.db)
}

// conditionalRefusal is one clean refusal of a conditional write.
type conditionalRefusal struct {
	call     func(f *fixture, tx *bolttable.Tx) error
	sentinel error
	name     string
	key      uint64
}

var conditionalRefusals = []conditionalRefusal{
	{name: "Insert over a stored row", key: 1, sentinel: bolttable.ErrExists, call: func(f *fixture, tx *bolttable.Tx) error {
		return f.users.Insert(tx, 1, &user{Email: "new@x", Name: "n", Tags: []string{"t9"}})
	}},
	{name: "UpdateExisting of an absent row", key: 9, sentinel: bolttable.ErrNotFound, call: func(f *fixture, tx *bolttable.Tx) error {
		return f.users.UpdateExisting(tx, 9, &user{Email: "new@x", Name: "n", Tags: []string{"t9"}})
	}},
}

func TestConditionalConflictLeavesNoTrace(t *testing.T) {
	for _, c := range conditionalRefusals {
		t.Run(c.name, func(t *testing.T) {
			f := seeded(t)
			var writes []string
			var answer error
			var fp string
			err := update(t, f.db, func(tx *bolttable.Tx) error {
				fp = bolttable.Fingerprint(tx.Read(), u64(c.key))
				restore := bolttable.SetBucketWriteRecorder(func(b string) { writes = append(writes, b) })
				answer = c.call(f, tx)
				restore()
				if tx.Err() != nil {
					t.Errorf("Tx.Err = %v after a clean refusal, want nil", tx.Err())
				}
				return f.users.Put(tx, 5, &user{Email: "e@x", Name: "e"})
			})
			if err != nil {
				t.Fatalf("the transaction = %v, want its other write to commit", err)
			}
			if !errors.Is(answer, c.sentinel) {
				t.Fatalf("answer = %v, want %v", answer, c.sentinel)
			}
			if _, ok := errors.AsType[*bolttable.ConflictError](answer); ok {
				t.Errorf("answer %v is a *ConflictError, want no typed error", answer)
			}
			if _, ok := errors.AsType[*bolttable.CorruptError](answer); ok {
				t.Errorf("answer %v is a *CorruptError, want no typed error", answer)
			}
			if msg := answer.Error(); fp == "" || !strings.Contains(msg, "app.users") || !strings.Contains(msg, fp) {
				t.Errorf("answer %q names no qualified table and fingerprint %q", msg, fp)
			}
			if len(writes) != 0 {
				t.Errorf("the refused call wrote buckets %q, want none", writes)
			}
			if _, ok := storedUser(t, f, 5); !ok {
				t.Error("the transaction's other write did not commit")
			}
			wantTotal(t, "count", f.db, f.count, 4)
			wantTotal(t, "tags", f.db, f.tags, 3)
			wantClean(t, f.db)
		})
	}
}

func TestInsertOverUndecodableRow(t *testing.T) {
	f := seeded(t)
	if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.PutRawRow(tx, f.users, u64(7), []byte("{not json")) }); err != nil {
		t.Fatal(err)
	}
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		if err := f.users.Insert(tx, 7, &user{Name: "g"}); !errors.Is(err, bolttable.ErrExists) {
			t.Errorf("Insert over an undecodable row = %v, want ErrExists", err)
		}
		if tx.Err() != nil {
			t.Errorf("Tx.Err = %v, want nil", tx.Err())
		}
		return nil
	})
	if err != nil {
		t.Fatalf("the transaction = %v, want nil", err)
	}
}

func TestUpdateExistingOverUndecodableRow(t *testing.T) {
	f := seeded(t)
	if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.PutRawRow(tx, f.users, u64(7), []byte("{not json")) }); err != nil {
		t.Fatal(err)
	}
	var answer error
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		answer = f.users.UpdateExisting(tx, 7, &user{Name: "g"})
		if tx.Err() != answer { //nolint:errorlint // the poisoning fault is the identical value
			t.Errorf("Tx.Err = %v, want the identical fault %v", tx.Err(), answer)
		}
		return nil
	})
	ce, ok := errors.AsType[*bolttable.CorruptError](answer)
	if !ok || ce.What != bolttable.CorruptRowValue {
		t.Fatalf("UpdateExisting over an undecodable row = %v, want its *CorruptError", answer)
	}
	if err != answer { //nolint:errorlint // the poisoning answer is the fault itself
		t.Errorf("Update = %v, want the fault %v", err, answer)
	}
}

func TestInsertUniqueCollision(t *testing.T) {
	f := seeded(t)
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		return f.users.Insert(tx, 5, &user{Email: "a@x", Name: "e"})
	})
	ce, ok := errors.AsType[*bolttable.ConflictError](err)
	if !ok || ce.Index != "app.users.by_email" {
		t.Fatalf("Insert colliding on by_email = %v, want its *ConflictError", err)
	}
	if _, ok := storedUser(t, f, 5); ok {
		t.Error("the colliding Insert stored row 5")
	}
	wantClean(t, f.db)
}

func TestInsertPrecedence(t *testing.T) {
	f := seeded(t)
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		return f.users.Insert(tx, 2, &user{Email: "a@x", Name: "b"})
	})
	if !errors.Is(err, bolttable.ErrExists) {
		t.Fatalf("Insert of a present key that would also collide = %v, want ErrExists", err)
	}
	if _, ok := errors.AsType[*bolttable.ConflictError](err); ok {
		t.Errorf("answer %v carries the collision, want ErrExists alone", err)
	}
}

func TestUpdateExistingByteIdenticalIsSkipped(t *testing.T) {
	f := seeded(t)
	var writes []string
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		defer bolttable.SetBucketWriteRecorder(func(b string) { writes = append(writes, b) })()
		v := seedRows[2]
		return f.users.UpdateExisting(tx, 2, &v)
	})
	if err != nil {
		t.Fatalf("UpdateExisting of a byte-identical row = %v, want nil", err)
	}
	if len(writes) != 0 {
		t.Errorf("a byte-identical UpdateExisting wrote %q, want nothing", writes)
	}
}
