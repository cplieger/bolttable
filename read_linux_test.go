package bolttable_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/ordkey"
	"go.etcd.io/bbolt"
)

func init() {
	txDoneCases = append(txDoneCases,
		txDoneCase{name: "Get", call: func(f *fixture, _ *bolttable.Tx, r *bolttable.ReadTx) error {
			_, _, err := f.users.Get(r, 1)
			return err
		}},
		txDoneCase{name: "Get through Tx.Read", call: func(f *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
			_, _, err := f.users.Get(tx.Read(), 1)
			return err
		}},
		txDoneCase{name: "Table.Scan", call: func(f *fixture, _ *bolttable.Tx, r *bolttable.ReadTx) error {
			return f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { return true, nil })
		}},
		txDoneCase{name: "Index.Scan", call: func(f *fixture, _ *bolttable.Tx, r *bolttable.ReadTx) error {
			return f.byTag.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { return true, nil })
		}},
		txDoneCase{name: "Lookup", call: func(f *fixture, _ *bolttable.Tx, r *bolttable.ReadTx) error {
			_, _, err := f.byEmail.Lookup(r, []byte("a@x"))
			return err
		}},
		txDoneCase{name: "Index.Row", call: func(f *fixture, _ *bolttable.Tx, r *bolttable.ReadTx) error {
			_, _, err := f.byEmail.Row(r, bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1})
			return err
		}},
		txDoneCase{name: "KeyIn", call: func(f *fixture, _ *bolttable.Tx, r *bolttable.ReadTx) error {
			s, err := f.users.Subject(1)
			if err != nil {
				return err
			}
			_, err = f.users.KeyIn(r, s)
			return err
		}},
	)
	corruptProducerCases = append(corruptProducerCases,
		corruptProducerCase{name: "Get over an undecodable row", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantRow(t, f.db, f.users, u64(1), []byte("{"))
			_, _, err := getUser(t, f, 1)
			return undecodable(t, f, 1), err
		}},
		corruptProducerCase{name: "Scan over an undecodable row", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantRow(t, f.db, f.users, u64(1), []byte("{"))
			_, err := scanUsers(t, f, bolttable.Range{})
			return undecodable(t, f, 1), err
		}},
		corruptProducerCase{name: "Scan over an unparsable row key", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantRow(t, f.db, f.users, []byte{1, 2, 3}, []byte("{}"))
			_, err := scanUsers(t, f, bolttable.Range{})
			return bolttable.CorruptError{Namespace: "app", Table: "users", Key: fingerprintIn(t, f.db, []byte{1, 2, 3}), What: bolttable.CorruptRowKey}, err
		}},
		corruptProducerCase{name: "Lookup over an entry that does not split", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantRawEntry(t, f, f.byEmail, []byte("x@x"), []byte{0x80})
			_, _, err := lookup(t, f, []byte("x@x"))
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_email", What: bolttable.CorruptIndexEntry}, err
		}},
		corruptProducerCase{name: "Lookup over an entry whose row key does not parse", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantRawEntry(t, f, f.byEmail, []byte("x@x"), bolttable.UniqueEntryValue([]byte{1, 2, 3}, nil))
			_, _, err := lookup(t, f, []byte("x@x"))
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_email", Key: fingerprintIn(t, f.db, []byte{1, 2, 3}), What: bolttable.CorruptIndexRowKey}, err
		}},
		corruptProducerCase{name: "Index.Scan over a unique entry that does not split", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantRawEntry(t, f, f.byEmail, []byte("x@x"), []byte{0x80})
			_, err := scanIndex(t, f, f.byEmail, bolttable.Range{})
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_email", What: bolttable.CorruptIndexEntry}, err
		}},
		corruptProducerCase{name: "Index.Scan over a non-unique entry that does not split", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantRawEntry(t, f, f.byTag, []byte("t1"), []byte{})
			_, err := scanIndex(t, f, f.byTag, bolttable.Range{})
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_tag", What: bolttable.CorruptIndexEntry}, err
		}},
		corruptProducerCase{name: "Index.Scan over a nested bucket at a non-unique entry key", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			if err := update(t, f.db, func(tx *bolttable.Tx) error {
				return bolttable.PutNestedIndexBucket(tx, f.byTag, bolttable.NonUniqueEntryKey([]byte("t1"), u64(1)))
			}); err != nil {
				t.Fatal(err)
			}
			_, err := scanIndex(t, f, f.byTag, bolttable.Range{})
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_tag", What: bolttable.CorruptIndexEntry}, err
		}},
		corruptProducerCase{name: "Index.Scan over an entry whose row key does not parse", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantRawEntry(t, f, f.byTag, bolttable.NonUniqueEntryKey([]byte("t1"), []byte{1, 2, 3}), []byte{})
			_, err := scanIndex(t, f, f.byTag, bolttable.Range{})
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_tag", Key: fingerprintIn(t, f.db, []byte{1, 2, 3}), What: bolttable.CorruptIndexRowKey}, err
		}},
		corruptProducerCase{name: "Index.Row over a dangling unique entry", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantEntry(t, f, "ghost@x", 9)
			_, _, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte("ghost@x"), RowKey: 9})
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_email", Key: fingerprintIn(t, f.db, u64(9)), What: bolttable.CorruptIndexDangling}, err
		}},
		corruptProducerCase{name: "Index.Row over a stale unique entry", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := seeded(t)
			plantEntry(t, f, "stale@x", 1)
			_, _, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte("stale@x"), RowKey: 1})
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_email", Key: fingerprintIn(t, f.db, u64(1)), What: bolttable.CorruptIndexStale}, err
		}},
		corruptProducerCase{name: "Index.Row over a nested bucket at a non-unique entry key", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := seeded(t)
			if err := update(t, f.db, func(tx *bolttable.Tx) error {
				return bolttable.PutNestedIndexBucket(tx, f.byTag, bolttable.NonUniqueEntryKey([]byte("t1"), u64(1)))
			}); err != nil {
				t.Fatal(err)
			}
			_, _, err := indexRow(t, f, f.byTag, bolttable.IndexHit[uint64]{IndexKey: []byte("t1"), RowKey: 1})
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_tag", What: bolttable.CorruptIndexEntry}, err
		}},
		corruptProducerCase{name: "Lookup over a nested bucket at a unique entry key", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := seeded(t)
			if err := update(t, f.db, func(tx *bolttable.Tx) error {
				return bolttable.PutNestedIndexBucket(tx, f.byEmail, []byte("a@x"))
			}); err != nil {
				t.Fatal(err)
			}
			_, _, err := lookup(t, f, []byte("a@x"))
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_email", What: bolttable.CorruptIndexEntry}, err
		}},
		corruptProducerCase{name: "Get over a nested bucket under a codec that decodes any bytes", run: func(t *testing.T) (bolttable.CorruptError, error) {
			db, tb := nestedEmptyRow(t)
			var err error
			view(t, db, func(r *bolttable.ReadTx) { _, _, err = tb.Get(r, 1) })
			return nestedEmptyCorrupt(t, db), err
		}},
		corruptProducerCase{name: "Scan over a nested bucket under a codec that decodes any bytes", run: func(t *testing.T) (bolttable.CorruptError, error) {
			db, tb := nestedEmptyRow(t)
			var err error
			view(t, db, func(r *bolttable.ReadTx) {
				err = tb.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { return true, nil })
			})
			return nestedEmptyCorrupt(t, db), err
		}},
		corruptProducerCase{name: "Index.Row over a unique entry that does not split", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantRawEntry(t, f, f.byEmail, []byte("x@x"), []byte{0x80})
			_, _, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte("x@x"), RowKey: 9})
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_email", What: bolttable.CorruptIndexEntry}, err
		}},
		corruptProducerCase{name: "Index.Row over a unique entry whose row key does not parse", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantRawEntry(t, f, f.byEmail, []byte("x@x"), bolttable.UniqueEntryValue([]byte{1, 2, 3}, nil))
			_, _, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte("x@x"), RowKey: 9})
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_email", Key: fingerprintIn(t, f.db, []byte{1, 2, 3}), What: bolttable.CorruptIndexRowKey}, err
		}},
		corruptProducerCase{name: "Index.Row over an undecodable row", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantEntry(t, f, "a@x", 1)
			plantRow(t, f.db, f.users, u64(1), []byte("{"))
			_, _, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1})
			return undecodable(t, f, 1), err
		}},
		corruptProducerCase{name: "Put over an undecodable row", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantRow(t, f.db, f.users, u64(1), []byte("{"))
			err := update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 1, &user{Name: "a"}) })
			return undecodable(t, f, 1), err
		}},
		corruptProducerCase{name: "Put over a nested bucket", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := seeded(t)
			if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.PutNestedBucket(tx, f.users, u64(2)) }); err != nil {
				t.Fatal(err)
			}
			err := update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Name: "b"}) })
			return undecodable(t, f, 2), err
		}},
		corruptProducerCase{name: "Delete of an undecodable row", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			plantRow(t, f.db, f.users, u64(1), []byte("{"))
			err := update(t, f.db, func(tx *bolttable.Tx) error { _, err := f.users.Delete(tx, 1); return err })
			return undecodable(t, f, 1), err
		}},
		corruptProducerCase{name: "Counter.Total over a corrupt total", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := newFixture(t)
			if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.PutStoredTotal(tx, f.count, []byte{1}) }); err != nil {
				t.Fatal(err)
			}
			_, err := totalErr(t, f.db, f.count)
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "count", What: bolttable.CorruptTotal}, err
		}},
	)
	for _, m := range missingReads {
		corruptProducerCases = append(corruptProducerCases, corruptProducerCase{name: m.name + " over a missing recorded bucket", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := seeded(t)
			removeBucket(t, f, m.bucket(f))
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: m.index, What: bolttable.CorruptMissing}, m.read(t, f)
		}})
	}
	readAbsenceCases = append(readAbsenceCases, readFaultArms()...)
	readAbsenceCases = append(readAbsenceCases,
		readAbsenceCase{name: "Get over an undecodable row", run: func(t *testing.T) readAnswer {
			f := newFixture(t)
			plantRow(t, f.db, f.users, u64(1), []byte("{"))
			_, found, err := getUser(t, f, 1)
			return readAnswer{found: found, err: err}
		}},
		readAbsenceCase{name: "Scan over an undecodable row", run: func(t *testing.T) readAnswer {
			f := newFixture(t)
			plantRow(t, f.db, f.users, u64(1), []byte("{"))
			keys, err := scanUsers(t, f, bolttable.Range{})
			return readAnswer{visited: len(keys), err: err}
		}},
		readAbsenceCase{name: "Lookup over an entry that does not split", run: func(t *testing.T) readAnswer {
			f := newFixture(t)
			plantRawEntry(t, f, f.byEmail, []byte("x@x"), []byte{0x80})
			_, found, err := lookup(t, f, []byte("x@x"))
			return readAnswer{found: found, err: err}
		}},
		readAbsenceCase{name: "Index.Scan over an entry that does not split", run: func(t *testing.T) readAnswer {
			f := newFixture(t)
			plantRawEntry(t, f, f.byTag, []byte("t1"), []byte{})
			hits, err := scanIndex(t, f, f.byTag, bolttable.Range{})
			return readAnswer{visited: len(hits), err: err}
		}},
		readAbsenceCase{name: "Index.Row over an undecodable row", run: func(t *testing.T) readAnswer {
			f := newFixture(t)
			plantEntry(t, f, "a@x", 1)
			plantRow(t, f.db, f.users, u64(1), []byte("{"))
			_, found, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1})
			return readAnswer{found: found, err: err}
		}},
		readAbsenceCase{name: "Counter.Total over a corrupt total", run: func(t *testing.T) readAnswer {
			f := newFixture(t)
			if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.PutStoredTotal(tx, f.count, []byte{1}) }); err != nil {
				t.Fatal(err)
			}
			n, err := totalErr(t, f.db, f.count)
			return readAnswer{total: n, err: err}
		}},
	)
	noEngineErrorCases = append(noEngineErrorCases, noEngineErrorCase{name: "Get over a missing recorded bucket", run: func(t *testing.T) error {
		f := seeded(t)
		removeBucket(t, f, "r")
		_, _, err := getUser(t, f, 1)
		return err
	}})
	storedBytesCases = append(storedBytesCases,
		storedBytesCase{name: "Get of an undecodable marked row", run: func(t *testing.T, marker string, _ *slog.Logger) error {
			f := newFixture(t)
			plantRow(t, f.db, f.users, u64(1), []byte(`{"name":`+marker))
			_, _, err := getUser(t, f, 1)
			return err
		}},
		storedBytesCase{name: "Scan of an undecodable marked row", run: func(t *testing.T, marker string, _ *slog.Logger) error {
			f := newFixture(t)
			plantRow(t, f.db, f.users, u64(1), []byte(`{"name":`+marker))
			_, err := scanUsers(t, f, bolttable.Range{})
			return err
		}},
		storedBytesCase{name: "Scan of a marked unparsable row key", run: func(t *testing.T, marker string, _ *slog.Logger) error {
			f := newFixture(t)
			plantRow(t, f.db, f.users, []byte(marker), []byte("{}"))
			_, err := scanUsers(t, f, bolttable.Range{})
			return err
		}},
		storedBytesCase{name: "Lookup of an entry naming a marked row key", run: func(t *testing.T, marker string, _ *slog.Logger) error {
			f := newFixture(t)
			plantRawEntry(t, f, f.byEmail, []byte("x@x"), bolttable.UniqueEntryValue([]byte(marker), nil))
			_, _, err := lookup(t, f, []byte("x@x"))
			return err
		}},
		storedBytesCase{name: "Index.Row of a marked stale entry", run: func(t *testing.T, marker string, _ *slog.Logger) error {
			f := seeded(t)
			plantEntry(t, f, marker, 1)
			_, _, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte(marker), RowKey: 1})
			return err
		}},
		storedBytesCase{name: "KeyIn of a marked remainder", run: func(t *testing.T, marker string, _ *slog.Logger) error {
			f := newFixture(t)
			var err error
			view(t, f.db, func(r *bolttable.ReadTx) { _, err = f.users.KeyIn(r, bolttable.Subject("u"+marker)) })
			return err
		}},
	)
	closedCases = append(closedCases,
		closedCase{name: "DB.View after Close", store: "app", class: bolttable.ClassUnreadable, run: func(t *testing.T) error {
			f := closedFixture(t)
			return f.db.View(t.Context(), func(*bolttable.ReadTx) error { return nil })
		}},
		closedCase{name: "Update after Close", store: "app", class: bolttable.ClassUnreadable, run: func(t *testing.T) error {
			f := closedFixture(t)
			return f.db.Update(t.Context(), func(*bolttable.Tx) error { return nil })
		}},
		closedCase{name: "Batch after Close", store: "app", class: bolttable.ClassUnreadable, run: func(t *testing.T) error {
			f := closedFixture(t)
			return f.db.Batch(t.Context(), func(*bolttable.Tx) error { return nil })
		}},
		closedCase{name: "ReadDB.View after Close", class: bolttable.ClassUnreadable, run: func(t *testing.T) error {
			f := newFixture(t)
			closeDB(t, f.db)
			db, err := bolttable.OpenReadOnly(t.Context(), f.path, fixtureSchema(t), bolttable.ReadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Close(closeContext(t)); err != nil {
				t.Fatal(err)
			}
			return db.View(t.Context(), func(*bolttable.ReadTx) error { return nil })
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

// closedFixture is a fixture whose DB is closed.
func closedFixture(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t)
	closeDB(t, f.db)
	return f
}

// fixtureSchema is a fresh schema declaring what newFixture declares.
func fixtureSchema(t *testing.T) *bolttable.Schema { return fixtureSchemaInto(t, &fixture{}).schema }

// schemaFixture is a fresh fixture schema with its declarations, no file.
type schemaFixture struct {
	*fixture
	schema *bolttable.Schema
}

// fixtureSchemaInto declares newFixture's declarations in a fresh schema,
// setting f's fields.
func fixtureSchemaInto(t *testing.T, f *fixture) schemaFixture {
	t.Helper()
	s := mustSchema(t, "app")
	declareFixture(t, f, mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}))
	return schemaFixture{fixture: f, schema: s}
}

// undecodable is the *CorruptError of users' row k, which does not decode.
func undecodable(t *testing.T, f *fixture, k uint64) bolttable.CorruptError {
	t.Helper()
	return bolttable.CorruptError{
		Namespace: "app", Table: "users", Key: fingerprintIn(t, f.db, u64(k)), What: bolttable.CorruptRowValue,
		Subject: append(bolttable.Subject("u"), u64(k)...),
	}
}

// nestedEmptyRow answers a store whose table empties, under emptyCodec,
// holds a nested bucket at key 1. emptyCodec decodes any bytes, so only the
// nested-bucket check can refuse the key.
func nestedEmptyRow(t *testing.T) (*bolttable.DB, *bolttable.Table[uint64, user]) {
	t.Helper()
	var tb *bolttable.Table[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = bolttable.Must(bolttable.DefineTable(ns, 'e', "empties", bolttable.Uint64Key{}, emptyCodec{}, bolttable.TableOptions{ID: "app.empties"}))
	})
	if err := update(t, db, func(tx *bolttable.Tx) error { return bolttable.PutNestedBucket(tx, tb, u64(1)) }); err != nil {
		t.Fatal(err)
	}
	return db, tb
}

// nestedEmptyCorrupt is the *CorruptError of nestedEmptyRow's key 1.
func nestedEmptyCorrupt(t *testing.T, db *bolttable.DB) bolttable.CorruptError {
	t.Helper()
	return bolttable.CorruptError{
		Namespace: "app", Table: "empties", Key: fingerprintIn(t, db, u64(1)), What: bolttable.CorruptRowValue,
		Subject: append(bolttable.Subject("e"), u64(1)...),
	}
}

func getUser(t *testing.T, f *fixture, k uint64) (v user, found bool, err error) {
	t.Helper()
	err = f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
		v, found, err = f.users.Get(r, k)
		return err
	})
	return v, found, err
}

// scanUsers answers the keys a Scan of users over rg visited.
func scanUsers(t *testing.T, f *fixture, rg bolttable.Range) ([]uint64, error) {
	t.Helper()
	var keys []uint64
	err := f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
		return f.users.Scan(r, rg, func(k uint64, _ *user) (bool, error) {
			keys = append(keys, k)
			return true, nil
		})
	})
	return keys, err
}

func lookup(t *testing.T, f *fixture, key []byte) (hit bolttable.IndexHit[uint64], found bool, err error) {
	t.Helper()
	err = f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
		hit, found, err = f.byEmail.Lookup(r, key)
		return err
	})
	return hit, found, err
}

func scanIndex(t *testing.T, f *fixture, ix *bolttable.Index[uint64, user], rg bolttable.Range) ([]bolttable.IndexHit[uint64], error) {
	t.Helper()
	var hits []bolttable.IndexHit[uint64]
	err := f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
		return ix.Scan(r, rg, func(h bolttable.IndexHit[uint64]) (bool, error) {
			hits = append(hits, h)
			return true, nil
		})
	})
	return hits, err
}

func indexRow(t *testing.T, f *fixture, ix *bolttable.Index[uint64, user], hit bolttable.IndexHit[uint64]) (v user, found bool, err error) {
	t.Helper()
	err = f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
		v, found, err = ix.Row(r, hit)
		return err
	})
	return v, found, err
}

func totalErr(t *testing.T, db *bolttable.DB, c *bolttable.Counter[uint64, user]) (n int64, err error) {
	t.Helper()
	err = db.View(t.Context(), func(r *bolttable.ReadTx) error {
		n, err = c.Total(r)
		return err
	})
	return n, err
}

// plantRawEntry writes value at the stored key in ix's bucket.
func plantRawEntry(t *testing.T, f *fixture, ix *bolttable.Index[uint64, user], key, value []byte) {
	t.Helper()
	if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.PutIndexEntry(tx, ix, key, value) }); err != nil {
		t.Fatal(err)
	}
}

// removeBucket deletes the bucket name from users' table bucket.
func removeBucket(t *testing.T, f *fixture, name string) {
	t.Helper()
	if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.DeleteTableBucket(tx, f.users, name) }); err != nil {
		t.Fatal(err)
	}
}

// missingRead is one read of TestReadOfMissingRecordedBucketIsCorrupt: the
// bucket it removes and the read, which names index ("" for the table).
type missingRead struct {
	bucket func(f *fixture) string
	read   func(t *testing.T, f *fixture) error
	name   string
	index  string
}

var missingReads = []missingRead{
	{name: "Get", bucket: rowsBucketOf, read: func(t *testing.T, f *fixture) error { _, _, err := getUser(t, f, 1); return err }},
	{name: "Scan", bucket: rowsBucketOf, read: func(t *testing.T, f *fixture) error { _, err := scanUsers(t, f, bolttable.Range{}); return err }},
	{name: "Lookup", index: "by_email", bucket: emailBucketOf, read: func(t *testing.T, f *fixture) error { _, _, err := lookup(t, f, []byte("a@x")); return err }},
	{name: "Index.Scan", index: "by_email", bucket: emailBucketOf, read: func(t *testing.T, f *fixture) error {
		_, err := scanIndex(t, f, f.byEmail, bolttable.Range{})
		return err
	}},
	{name: "Index.Row of a missing index", index: "by_email", bucket: emailBucketOf, read: func(t *testing.T, f *fixture) error {
		_, _, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1})
		return err
	}},
	{name: "Index.Row of a missing table", bucket: rowsBucketOf, read: func(t *testing.T, f *fixture) error {
		_, _, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1})
		return err
	}},
	{name: "Put", bucket: rowsBucketOf, read: func(t *testing.T, f *fixture) error {
		return update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 9, &user{}) })
	}},
	{name: "Delete", index: "by_email", bucket: emailBucketOf, read: func(t *testing.T, f *fixture) error {
		return update(t, f.db, func(tx *bolttable.Tx) error { _, err := f.users.Delete(tx, 1); return err })
	}},
}

func rowsBucketOf(*fixture) string    { return "r" }
func emailBucketOf(f *fixture) string { return bolttable.IndexBucketName(f.byEmail) }

func TestReadOfMissingRecordedBucketIsCorrupt(t *testing.T) {
	for _, m := range missingReads {
		t.Run(m.name, func(t *testing.T) {
			f := seeded(t)
			removeBucket(t, f, m.bucket(f))
			writes := bucketWrites(t)
			wantCorrupt(t, m.name, m.read(t, f), bolttable.CorruptMissing, m.index, "")
			if len(*writes) != 0 {
				t.Errorf("the call wrote %v", *writes)
			}
		})
	}
}

func TestNestedBucketInTableIsCorrupt(t *testing.T) {
	f := seeded(t)
	if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.PutNestedBucket(tx, f.users, u64(2)) }); err != nil {
		t.Fatal(err)
	}
	want := undecodable(t, f, 2)
	_, found, err := getUser(t, f, 2)
	wantCorrupt(t, "Get", err, bolttable.CorruptRowValue, "", want.Key)
	if found {
		t.Error("Get answered found beside its error")
	}
	keys, err := scanUsers(t, f, bolttable.Range{})
	wantCorrupt(t, "Scan", err, bolttable.CorruptRowValue, "", want.Key)
	if !slices.Equal(keys, []uint64{1}) {
		t.Errorf("Scan visited %v before the nested bucket, want [1]", keys)
	}
}

func TestUnstorableKeysReadAsAbsent(t *testing.T) {
	db, tb, ix := bytesFixture(t)
	big := bytes.Repeat([]byte{'k'}, 32769)
	err := update(t, db, func(tx *bolttable.Tx) error {
		r := tx.Read()
		for _, k := range [][]byte{{}, big} {
			if _, found, err := tb.Get(r, k); found || err != nil {
				t.Errorf("Get of a %d-byte key = (%v, %v), want (false, nil)", len(k), found, err)
			}
			if _, found, err := ix.Lookup(r, k); found || err != nil {
				t.Errorf("Lookup of a %d-byte index key = (%v, %v), want (false, nil)", len(k), found, err)
			}
			if deleted, err := tb.Delete(tx, k); deleted || err != nil {
				t.Errorf("Delete of a %d-byte key = (%v, %v), want (false, nil)", len(k), deleted, err)
			}
		}
		return tb.Put(tx, []byte("other"), &user{Name: "o"})
	})
	if err != nil {
		t.Fatalf("the transaction answered %v, want it to commit", err)
	}
	if _, ok := storedRow(t, db, tb, []byte("other")); !ok {
		t.Error("the write beside the reads did not commit")
	}
}

// bytesFixture is a table keyed by BytesKey with a unique index by_name
// whose key is the row's Name.
func bytesFixture(t *testing.T) (*bolttable.DB, *bolttable.Table[[]byte, user], *bolttable.Index[[]byte, user]) {
	t.Helper()
	var tb *bolttable.Table[[]byte, user]
	var ix *bolttable.Index[[]byte, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		if tb, err = bolttable.DefineTable(ns, 'b', "bykey", bolttable.BytesKey{}, bolttable.JSON[user](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.bykey"}); err != nil {
			t.Fatal(err)
		}
		ix = defineIndex(t, tb, "by_name", true, func(_ []byte, v *user) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte(v.Name)}}, nil
		})
	})
	return db, tb, ix
}

// rangeKeys are TestScanRanges' stored keys, in byte order.
var rangeKeys = [][]byte{
	[]byte("a"), []byte("ab"), []byte("abc"), []byte("b"), []byte("ba"), []byte("c"),
	{0xff},
	{0xff, 0xff},
	{0xff, 0xff, 0x00},
}

func TestScanRanges(t *testing.T) {
	db, tb, _ := bytesFixture(t)
	err := update(t, db, func(tx *bolttable.Tx) error {
		for i, k := range rangeKeys {
			if err := tb.Put(tx, k, &user{Name: fmt.Sprint(i)}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		rg   bolttable.Range
		name string
	}{
		{name: "the zero Range"},
		{name: "Prefix alone", rg: bolttable.Range{Prefix: []byte("a")}},
		{name: "From alone", rg: bolttable.Range{From: []byte("ab")}},
		{name: "To alone", rg: bolttable.Range{To: []byte("b")}},
		{name: "From and To", rg: bolttable.Range{From: []byte("ab"), To: []byte("ba")}},
		{name: "Prefix with a From below it", rg: bolttable.Range{Prefix: []byte("b"), From: []byte("a")}},
		{name: "Prefix with a From inside it", rg: bolttable.Range{Prefix: []byte("a"), From: []byte("abb")}},
		{name: "Prefix with a From above it", rg: bolttable.Range{Prefix: []byte("a"), From: []byte("b")}},
		{name: "From equal to To", rg: bolttable.Range{From: []byte("b"), To: []byte("b")}},
		{name: "From above To", rg: bolttable.Range{From: []byte("c"), To: []byte("a")}},
		{name: "a Prefix of all 0xff bytes", rg: bolttable.Range{Prefix: []byte{0xff, 0xff}}},
		{name: "Exact", rg: bolttable.Exact([]byte("ab"))},
		{name: "Exact of an absent key", rg: bolttable.Exact([]byte("aa"))},
	} {
		for _, reverse := range []bool{false, true} {
			rg := c.rg
			rg.Reverse = reverse
			want := selected(rangeKeys, c.rg)
			if reverse {
				slices.Reverse(want)
			}
			var got [][]byte
			err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
				return tb.Scan(r, rg, func(k []byte, _ *user) (bool, error) {
					got = append(got, k)
					return true, nil
				})
			})
			if err != nil || !slices.EqualFunc(got, want, bytes.Equal) {
				t.Errorf("%s (reverse %v) = %q, %v, want %q", c.name, reverse, got, err, want)
			}
		}
	}
}

// selected is the keys of sorted a Range selects, in order, from its doc:
// keys that start with Prefix, at or above From, below To.
func selected(sorted [][]byte, rg bolttable.Range) [][]byte {
	var out [][]byte
	for _, k := range sorted {
		if bytes.HasPrefix(k, rg.Prefix) && (rg.From == nil || bytes.Compare(k, rg.From) >= 0) && (rg.To == nil || bytes.Compare(k, rg.To) < 0) {
			out = append(out, k)
		}
	}
	return out
}

func TestExactCopiesItsKey(t *testing.T) {
	key := []byte("ab")
	rg := bolttable.Exact(key)
	key[0] = 'z'
	db, tb, _ := bytesFixture(t)
	mustPutIn(t, db, tb, []byte("ab"), user{Name: "x"})
	var got [][]byte
	view(t, db, func(r *bolttable.ReadTx) {
		if err := tb.Scan(r, rg, func(k []byte, _ *user) (bool, error) { got = append(got, k); return true, nil }); err != nil {
			t.Error(err)
		}
	})
	if len(got) != 1 || string(got[0]) != "ab" {
		t.Errorf("Exact's scan after its key changed = %q, want [ab]", got)
	}
}

func TestScanResumesExactly(t *testing.T) {
	f := newFixture(t)
	const n = 7
	for k := uint64(1); k <= n; k++ {
		mustPut(t, f, k, user{Email: fmt.Sprintf("e%d@x", k), Tags: []string{"t" + string(u64(k))}})
	}
	pageRows := func(rg bolttable.Range) (keys []uint64) {
		view(t, f.db, func(r *bolttable.ReadTx) {
			if err := f.users.Scan(r, rg, func(k uint64, _ *user) (bool, error) {
				keys = append(keys, k)
				return len(keys) < 2, nil
			}); err != nil {
				t.Error(err)
			}
		})
		return keys
	}
	pageHits := func(ix *bolttable.Index[uint64, user], rg bolttable.Range) (hits []bolttable.IndexHit[uint64]) {
		view(t, f.db, func(r *bolttable.ReadTx) {
			if err := ix.Scan(r, rg, func(h bolttable.IndexHit[uint64]) (bool, error) {
				hits = append(hits, h)
				return len(hits) < 2, nil
			}); err != nil {
				t.Error(err)
			}
		})
		return hits
	}
	for _, reverse := range []bool{false, true} {
		var seen []uint64
		rg := bolttable.Range{Reverse: reverse}
		for page := pageRows(rg); len(page) > 0; page = pageRows(rg) {
			seen = append(seen, page...)
			rg = resume(rg, u64(page[len(page)-1]))
		}
		wantEachOnce(t, fmt.Sprintf("the table (reverse %v)", reverse), seen, n)
		for _, ix := range []*bolttable.Index[uint64, user]{f.byEmail, f.byTag} {
			var rows []uint64
			rg := bolttable.Range{Reverse: reverse}
			for page := pageHits(ix, rg); len(page) > 0; page = pageHits(ix, rg) {
				for _, h := range page {
					rows = append(rows, h.RowKey)
				}
				rg = resume(rg, page[len(page)-1].IndexKey)
			}
			wantEachOnce(t, fmt.Sprintf("an index (reverse %v)", reverse), rows, n)
		}
	}
}

// resume is Range's resume rule after the key last visited.
func resume(rg bolttable.Range, last []byte) bolttable.Range {
	if rg.Reverse {
		rg.To = bytes.Clone(last)
	} else {
		rg.From = append(bytes.Clone(last), 0)
	}
	return rg
}

func wantEachOnce(t *testing.T, what string, got []uint64, n uint64) {
	t.Helper()
	sorted := slices.Sorted(slices.Values(got))
	want := make([]uint64, 0, n)
	for k := uint64(1); k <= n; k++ {
		want = append(want, k)
	}
	if !slices.Equal(sorted, want) {
		t.Errorf("paging %s visited %v, want each of 1..%d once", what, got, n)
	}
}

func TestNonUniqueIndexOrder(t *testing.T) {
	var tb *bolttable.Table[uint64, []string]
	var ix *bolttable.Index[uint64, []string]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		if tb, err = bolttable.DefineTable(ns, 'p', "pairs", bolttable.Uint64Key{}, bolttable.JSON[[]string](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.pairs"}); err != nil {
			t.Fatal(err)
		}
		ix = defineIndex(t, tb, "by_key", false, func(_ uint64, v *[]string) ([]bolttable.Entry, error) {
			out := make([]bolttable.Entry, 0, len(*v))
			for _, s := range *v {
				out = append(out, bolttable.Entry{Key: []byte(s)})
			}
			return out, nil
		})
	})
	rows := map[uint64][]string{1: {"a"}, 2: {"ab", "a\x00"}, 3: {"a"}, 4: {"b"}}
	err := update(t, db, func(tx *bolttable.Tx) error {
		for k, v := range rows {
			if err := tb.Put(tx, k, &v); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	scan := func(rg bolttable.Range) (got []string) {
		view(t, db, func(r *bolttable.ReadTx) {
			if err := ix.Scan(r, rg, func(h bolttable.IndexHit[uint64]) (bool, error) {
				got = append(got, fmt.Sprintf("%q/%d", h.IndexKey, h.RowKey))
				return true, nil
			}); err != nil {
				t.Error(err)
			}
		})
		return got
	}
	want := []string{`"a"/1`, `"a"/3`, `"a\x00"/2`, `"ab"/2`, `"b"/4`}
	if got := scan(bolttable.Range{}); !slices.Equal(got, want) {
		t.Errorf("forward = %v, want %v", got, want)
	}
	reversed := slices.Clone(want)
	slices.Reverse(reversed)
	if got := scan(bolttable.Range{Reverse: true}); !slices.Equal(got, reversed) {
		t.Errorf("reverse = %v, want %v", got, reversed)
	}
	for _, c := range []struct {
		rg   bolttable.Range
		want []string
		name string
	}{
		{name: "Exact of a", rg: bolttable.Exact([]byte("a")), want: []string{`"a"/1`, `"a"/3`}},
		{name: "Exact of a reversed", rg: bolttable.Range{From: []byte("a"), To: []byte("a\x00"), Reverse: true}, want: []string{`"a"/3`, `"a"/1`}},
		{name: "Prefix a", rg: bolttable.Range{Prefix: []byte("a")}, want: want[:4]},
		{name: "From a\\x00", rg: bolttable.Range{From: []byte("a\x00")}, want: want[2:]},
		{name: "To ab", rg: bolttable.Range{To: []byte("ab")}, want: want[:3]},
		{name: "Prefix a\\x00", rg: bolttable.Range{Prefix: []byte("a\x00")}, want: want[2:3]},
	} {
		if got := scan(c.rg); !slices.Equal(got, c.want) {
			t.Errorf("%s = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestScanInWriteSeesItsWrites(t *testing.T) {
	t.Run("forward", func(t *testing.T) {
		f := newFixture(t)
		for k := uint64(1); k <= 5; k++ {
			mustPut(t, f, k, user{Name: "n"})
		}
		got := scanWriting(t, f, false, func(tx *bolttable.Tx, k uint64) error {
			if k != 2 {
				return nil
			}
			if _, err := f.users.Delete(tx, 3); err != nil {
				return err
			}
			if err := f.users.Put(tx, 10, &user{Name: "new"}); err != nil {
				return err
			}
			return f.users.Put(tx, 2, &user{Name: "rewritten"})
		})
		if !slices.Equal(got, []uint64{1, 2, 4, 5, 10}) {
			t.Errorf("visited %v, want [1 2 4 5 10]", got)
		}
	})
	t.Run("reverse", func(t *testing.T) {
		f := newFixture(t)
		for k := uint64(1); k <= 5; k++ {
			mustPut(t, f, k, user{Name: "n"})
		}
		got := scanWriting(t, f, true, func(tx *bolttable.Tx, k uint64) error {
			if k != 4 {
				return nil
			}
			if _, err := f.users.Delete(tx, 3); err != nil {
				return err
			}
			if err := f.users.Put(tx, 0, &user{Name: "new"}); err != nil {
				return err
			}
			return f.users.Put(tx, 4, &user{Name: "rewritten"})
		})
		if !slices.Equal(got, []uint64{5, 4, 2, 1, 0}) {
			t.Errorf("visited %v, want [5 4 2 1 0]", got)
		}
	})
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprintf("a cascade parent deleted (reverse %v)", reverse), func(t *testing.T) {
			f := newFixture(t)
			for k := uint64(1); k <= 3; k++ {
				mustPut(t, f, k, user{})
				for _, n := range []string{"x", "y"} {
					mustPutIn(t, f.db, f.notes, append(u64(k), n...), user{})
				}
			}
			var got []string
			err := update(t, f.db, func(tx *bolttable.Tx) error {
				return f.notes.Scan(tx.Read(), bolttable.Range{Reverse: reverse}, func(k []byte, _ *user) (bool, error) {
					got = append(got, fmt.Sprintf("%d%s", k[7], k[8:]))
					_, err := f.users.Delete(tx, 2)
					return true, err
				})
			})
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"1x", "1y", "3x", "3y"}
			if reverse {
				want = []string{"3y", "3x", "1y", "1x"}
			}
			if !slices.Equal(got, want) {
				t.Errorf("visited %v, want %v", got, want)
			}
		})
	}
}

// scanWriting scans users inside one Update, calling write at each row,
// and answers the keys visited.
func scanWriting(t *testing.T, f *fixture, reverse bool, write func(tx *bolttable.Tx, k uint64) error) []uint64 {
	t.Helper()
	var got []uint64
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		return f.users.Scan(tx.Read(), bolttable.Range{Reverse: reverse}, func(k uint64, _ *user) (bool, error) {
			got = append(got, k)
			return true, write(tx, k)
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestIndexScanMeetsMovedEntryAgain(t *testing.T) {
	setup := func(t *testing.T) *fixture {
		f := newFixture(t)
		for k, e := range map[uint64]string{1: "a@x", 2: "b@x", 3: "c@x"} {
			mustPut(t, f, k, user{Email: e})
		}
		return f
	}
	t.Run("one pass", func(t *testing.T) {
		f := setup(t)
		visits := map[uint64]int{}
		err := update(t, f.db, func(tx *bolttable.Tx) error {
			return f.byEmail.Scan(tx.Read(), bolttable.Range{}, func(h bolttable.IndexHit[uint64]) (bool, error) {
				visits[h.RowKey]++
				if h.RowKey != 1 || visits[1] > 1 {
					return true, nil
				}
				return true, f.users.Put(tx, 1, &user{Email: "z@x"})
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		if visits[1] != 2 || visits[2] != 1 || visits[3] != 1 {
			t.Errorf("visits = %v, want row 1 twice and rows 2 and 3 once", visits)
		}
	})
	t.Run("two passes", func(t *testing.T) {
		f := setup(t)
		visits := map[uint64]int{}
		err := update(t, f.db, func(tx *bolttable.Tx) error {
			var hits []bolttable.IndexHit[uint64]
			if err := f.byEmail.Scan(tx.Read(), bolttable.Range{}, func(h bolttable.IndexHit[uint64]) (bool, error) {
				hits = append(hits, h)
				return true, nil
			}); err != nil {
				return err
			}
			for _, h := range hits {
				visits[h.RowKey]++
				if err := f.users.Put(tx, h.RowKey, &user{Email: "z" + string(h.IndexKey)}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if visits[1] != 1 || visits[2] != 1 || visits[3] != 1 {
			t.Errorf("visits = %v, want each row once", visits)
		}
	})
}

func TestScanValuesAreFresh(t *testing.T) {
	f := newFixture(t)
	mustPut(t, f, 1, user{Name: "a", Email: "a@x", Tags: []string{"t1"}, Meta: map[string]string{"k": "v"}})
	mustPut(t, f, 2, user{Email: "b@x"})
	var kept []*user
	view(t, f.db, func(r *bolttable.ReadTx) {
		if err := f.users.Scan(r, bolttable.Range{}, func(_ uint64, v *user) (bool, error) {
			kept = append(kept, v)
			return true, nil
		}); err != nil {
			t.Error(err)
		}
	})
	if len(kept) != 2 || kept[0] == kept[1] {
		t.Fatalf("Scan passed %v, want two distinct values", kept)
	}
	if kept[0].Name != "a" || len(kept[0].Tags) != 1 || kept[0].Meta["k"] != "v" {
		t.Errorf("row 1 kept %+v, want its own fields", *kept[0])
	}
	if kept[1].Name != "" || kept[1].Tags != nil || kept[1].Meta != nil {
		t.Errorf("row 2 kept %+v, want no field of row 1", *kept[1])
	}
	hits, err := scanIndex(t, f, f.byEmail, bolttable.Range{})
	if err != nil || len(hits) != 2 {
		t.Fatalf("Index.Scan = %v, %v", hits, err)
	}
	hits[0].IndexKey[0], hits[0].Proj[0] = 'z', 'z'
	hit, found, err := lookup(t, f, []byte("a@x"))
	if err != nil || !found || string(hit.IndexKey) != "a@x" || string(hit.Proj) != "a" {
		t.Errorf("after changing a hit, Lookup = %+v, %v, %v, want the stored entry", hit, found, err)
	}
	if hits[1].Proj != nil {
		t.Errorf("an empty projection reads %q, want nil", hits[1].Proj)
	}
}

func TestLookup(t *testing.T) {
	f := seeded(t)
	hit, found, err := lookup(t, f, []byte("a@x"))
	if err != nil || !found || hit.RowKey != 1 || string(hit.IndexKey) != "a@x" || string(hit.Proj) != "a" {
		t.Fatalf("Lookup = %+v, %v, %v, want row 1's entry", hit, found, err)
	}
	hit.IndexKey[0], hit.Proj[0] = 'z', 'z'
	if again, _, _ := lookup(t, f, []byte("a@x")); string(again.IndexKey) != "a@x" || string(again.Proj) != "a" {
		t.Errorf("after changing a hit, Lookup = %+v, want the stored entry", again)
	}
	if _, found, err := lookup(t, f, []byte("none@x")); found || err != nil {
		t.Errorf("Lookup of an absent key = %v, %v, want (false, nil)", found, err)
	}
	var lerr error
	view(t, f.db, func(r *bolttable.ReadTx) { _, _, lerr = f.byTag.Lookup(r, []byte("t1")) })
	wantMisuse(t, "Lookup on a non-unique index", lerr, "by_tag")
}

func TestIndexRow(t *testing.T) {
	t.Run("a hit whose row produces it", func(t *testing.T) {
		f := seeded(t)
		for _, c := range []struct {
			ix  *bolttable.Index[uint64, user]
			key string
		}{{f.byEmail, "a@x"}, {f.byTag, "t2"}} {
			v, found, err := indexRow(t, f, c.ix, bolttable.IndexHit[uint64]{IndexKey: []byte(c.key), RowKey: 1})
			if err != nil || !found || v.Email != "a@x" {
				t.Errorf("Row of %s = %+v, %v, %v, want row 1", c.key, v, found, err)
			}
		}
	})
	t.Run("damage", func(t *testing.T) {
		f := seeded(t)
		plantEntry(t, f, "ghost@x", 9)
		plantEntry(t, f, "stale@x", 1)
		plantRawEntry(t, f, f.byTag, bolttable.NonUniqueEntryKey([]byte("tz"), u64(9)), []byte{})
		plantRawEntry(t, f, f.byTag, bolttable.NonUniqueEntryKey([]byte("tz"), u64(1)), []byte{})
		for _, c := range []struct {
			ix    *bolttable.Index[uint64, user]
			what  bolttable.CorruptWhat
			key   string
			index string
			row   uint64
		}{
			{f.byEmail, bolttable.CorruptIndexDangling, "ghost@x", "by_email", 9},
			{f.byEmail, bolttable.CorruptIndexStale, "stale@x", "by_email", 1},
			{f.byTag, bolttable.CorruptIndexDangling, "tz", "by_tag", 9},
			{f.byTag, bolttable.CorruptIndexStale, "tz", "by_tag", 1},
		} {
			_, found, err := indexRow(t, f, c.ix, bolttable.IndexHit[uint64]{IndexKey: []byte(c.key), RowKey: c.row})
			wantCorrupt(t, fmt.Sprintf("Row of %s/%d", c.key, c.row), err, c.what, c.index, fingerprintIn(t, f.db, u64(c.row)))
			if found {
				t.Errorf("Row of %s/%d answered found beside its error", c.key, c.row)
			}
		}
	})
	t.Run("the transaction's own writes", func(t *testing.T) {
		f := seeded(t)
		err := update(t, f.db, func(tx *bolttable.Tx) error {
			r := tx.Read()
			wantGone := func(what string, ix *bolttable.Index[uint64, user], hit bolttable.IndexHit[uint64]) {
				if _, found, err := ix.Row(r, hit); found || err != nil {
					t.Errorf("Row after %s = %v, %v, want (false, nil)", what, found, err)
				}
			}
			deleted, _, _ := f.byEmail.Lookup(r, []byte("b@x"))
			if _, err := f.users.Delete(tx, 2); err != nil {
				return err
			}
			wantGone("the delete of its row", f.byEmail, deleted)
			moved, _, _ := f.byEmail.Lookup(r, []byte("a@x"))
			if err := f.users.Put(tx, 1, &user{Email: "a2@x", Tags: []string{"t9"}}); err != nil {
				return err
			}
			wantGone("its row moved the entry", f.byEmail, moved)
			wantGone("its row moved a non-unique entry", f.byTag, bolttable.IndexHit[uint64]{IndexKey: []byte("t1"), RowKey: 1})
			holder, _, _ := f.byEmail.Lookup(r, []byte("a2@x"))
			if _, err := f.users.Delete(tx, 1); err != nil {
				return err
			}
			if err := f.users.Put(tx, 3, &user{Email: "a2@x"}); err != nil {
				return err
			}
			wantGone("another row took its value", f.byEmail, holder)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestReadsNeverPoison(t *testing.T) {
	f := seeded(t)
	plantRow(t, f.db, f.users, u64(7), []byte("{"))
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		if _, _, err := f.users.Get(tx.Read(), 7); !errors.Is(err, bolttable.ErrCorrupt) {
			t.Errorf("Get of an undecodable row = %v, want ErrCorrupt", err)
		}
		if _, _, err := f.byTag.Lookup(tx.Read(), []byte("t1")); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("Lookup on a non-unique index = %v, want ErrMisuse", err)
		}
		if err := tx.Err(); err != nil {
			t.Errorf("Tx.Err = %v after the failed reads, want nil", err)
		}
		return f.users.Put(tx, 4, &user{Name: "d"})
	})
	if err != nil {
		t.Fatalf("Update = %v, want the commit", err)
	}
	if v, found, err := getUser(t, f, 4); !found || err != nil || v.Name != "d" {
		t.Errorf("the write beside the failed reads = %+v, %v, %v, want {Name:d} committed", v, found, err)
	}
}

func TestScanReturnsCallbackErrorAsIs(t *testing.T) {
	f := seeded(t)
	appErr := errors.New("app")
	var err error
	view(t, f.db, func(r *bolttable.ReadTx) {
		err = f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { return true, appErr })
	})
	if err != appErr { //nolint:errorlint // the error must come back with == identity
		t.Errorf("Scan = %v, want fn's error as is", err)
	}
	view(t, f.db, func(r *bolttable.ReadTx) {
		err = f.byTag.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { return true, appErr })
	})
	if err != appErr { //nolint:errorlint // the error must come back with == identity
		t.Errorf("Index.Scan = %v, want fn's error as is", err)
	}
	func() {
		defer func() {
			if p := recover(); p != "scan panic" {
				t.Errorf("recovered %v, want the scan function's panic", p)
			}
		}()
		_ = update(t, f.db, func(tx *bolttable.Tx) error {
			if err := f.users.Put(tx, 8, &user{}); err != nil {
				return err
			}
			return f.users.Scan(tx.Read(), bolttable.Range{}, func(uint64, *user) (bool, error) { panic("scan panic") })
		})
	}()
	if _, found, err := getUser(t, f, 8); found || err != nil {
		t.Errorf("the panicking Update's write = %v, %v, want rolled back", found, err)
	}
}

func TestScanStopsWhenContextEnds(t *testing.T) {
	f := newFixture(t)
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		for k := uint64(1); k <= 600; k++ {
			if err := f.users.Put(tx, k, &user{Tags: []string{"t"}}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, s := range []struct {
		scan func(r *bolttable.ReadTx, visit func()) error
		name string
	}{
		{name: "Table.Scan", scan: func(r *bolttable.ReadTx, visit func()) error {
			return f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) {
				visit()
				return true, nil
			})
		}},
		{name: "Index.Scan", scan: func(r *bolttable.ReadTx, visit func()) error {
			return f.byTag.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) {
				visit()
				return true, nil
			})
		}},
	} {
		t.Run(s.name+" cancelled during the scan", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var calls, atCancel int
			err := f.db.View(ctx, func(r *bolttable.ReadTx) error {
				return s.scan(r, func() {
					calls++
					if calls == 10 {
						cancel()
						atCancel = calls
					}
				})
			})
			if !errors.Is(err, context.Canceled) || calls-atCancel > 256 {
				t.Errorf("%s = %v after %d calls (cancelled at %d), want context.Canceled within 256 entries", s.name, err, calls, atCancel)
			}
		})
		t.Run(s.name+" ended before the first entry", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			var calls int
			err := f.db.View(ctx, func(r *bolttable.ReadTx) error {
				cancel()
				return s.scan(r, func() { calls++ })
			})
			if !errors.Is(err, context.Canceled) || calls != 0 {
				t.Errorf("%s = %v after %d calls, want context.Canceled before any entry", s.name, err, calls)
			}
		})
	}
}

func TestSignedCounterGoesBelowZero(t *testing.T) {
	var tb *bolttable.Table[uint64, user]
	var c *bolttable.Counter[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = usersTable(t, ns)
		c = defineCounter(t, tb, "debt", func(uint64, *user) (int64, error) { return -2, nil })
	})
	for k := uint64(1); k <= 3; k++ {
		mustPutIn(t, db, tb, k, user{})
	}
	if n := total(t, db, c); n != -6 {
		t.Errorf("Total = %d, want -6", n)
	}
}

func TestReadsRefuseAnotherSchemasDeclarations(t *testing.T) {
	f := seeded(t)
	other := fixtureSchemaInto(t, &fixture{})
	var errs []error
	view(t, f.db, func(r *bolttable.ReadTx) {
		_, _, err := other.users.Get(r, 1)
		errs = append(errs, err)
		errs = append(errs, other.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { return true, nil }))
		_, _, err = other.byEmail.Lookup(r, []byte("a@x"))
		errs = append(errs, err)
		errs = append(errs, other.byEmail.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { return true, nil }))
		_, _, err = other.byEmail.Row(r, bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1})
		errs = append(errs, err)
		_, err = other.users.KeyIn(r, append(bolttable.Subject("u"), u64(1)...))
		errs = append(errs, err)
	})
	for i, err := range errs {
		wantMisuse(t, fmt.Sprintf("read %d of another schema's declaration", i), err)
	}
}

// readFaultArms are TestReadErrorsNeverBecomeAbsence's injected read
// failures inside each read's engine access: an engine panic, which
// answers ErrInvalidFile, and a memory fault, which answers ErrReadFault.
func readFaultArms() []readAbsenceCase {
	var arms []readAbsenceCase
	for _, fault := range []struct {
		name   string
		inject func()
		want   error
	}{
		{"an engine panic", func() { panic("injected engine fault") }, bolttable.ErrInvalidFile},
		{"a memory fault", memoryFault, bolttable.ErrReadFault},
	} {
		arms = append(arms, readFaultArmsOf(fault.name, fault.inject, fault.want)...)
	}
	return arms
}

func readFaultArmsOf(fault string, inject func(), want error) []readAbsenceCase {
	arm := func(name string, read func(t *testing.T, f *fixture) readAnswer) readAbsenceCase {
		return readAbsenceCase{name: fault + " under " + name, run: func(t *testing.T) readAnswer {
			f := seeded(t)
			t.Cleanup(bolttable.SetEngineReadFault(inject))
			got := read(t, f)
			if !errors.Is(got.err, want) {
				t.Errorf("%v, want %v", got.err, want)
			}
			return got
		}}
	}
	return []readAbsenceCase{
		arm("Get", func(t *testing.T, f *fixture) readAnswer {
			_, found, err := getUser(t, f, 1)
			return readAnswer{found: found, err: err}
		}),
		arm("Scan", func(t *testing.T, f *fixture) readAnswer {
			keys, err := scanUsers(t, f, bolttable.Range{})
			return readAnswer{visited: len(keys), err: err}
		}),
		arm("Lookup", func(t *testing.T, f *fixture) readAnswer {
			_, found, err := lookup(t, f, []byte("a@x"))
			return readAnswer{found: found, err: err}
		}),
		arm("Index.Scan", func(t *testing.T, f *fixture) readAnswer {
			hits, err := scanIndex(t, f, f.byTag, bolttable.Range{})
			return readAnswer{visited: len(hits), err: err}
		}),
		arm("Index.Row", func(t *testing.T, f *fixture) readAnswer {
			_, found, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1})
			return readAnswer{found: found, err: err}
		}),
		arm("Counter.Total", func(t *testing.T, f *fixture) readAnswer {
			n, err := totalErr(t, f.db, f.count)
			return readAnswer{total: n, err: err}
		}),
	}
}

func TestComponentPrefixRange(t *testing.T) {
	type pair struct {
		a, b string
	}
	codec := bolttable.OrderedKey(bolttable.OrderedKeyOptions{Format: "dev.app.pair"},
		func(dst []byte, k pair) []byte { return ordkey.AppendString(ordkey.AppendString(dst, k.a), k.b) },
		func(r *ordkey.Reader) (pair, error) {
			a, err := r.ReadString()
			if err != nil {
				return pair{}, err
			}
			b, err := r.ReadString()
			return pair{a, b}, err
		})
	var tb *bolttable.Table[pair, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		if tb, err = bolttable.DefineTable(ns, 'q', "pairs", codec, bolttable.JSON[user](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.pairs"}); err != nil {
			t.Fatal(err)
		}
	})
	for _, k := range []pair{{"a", "1"}, {"a", "2"}, {"ab", "1"}, {"b", "1"}} {
		mustPutIn(t, db, tb, k, user{})
	}
	var got []string
	view(t, db, func(r *bolttable.ReadTx) {
		if err := tb.Scan(r, bolttable.Range{Prefix: ordkey.AppendString(nil, "a")}, func(k pair, _ *user) (bool, error) {
			got = append(got, k.a+"/"+k.b)
			return true, nil
		}); err != nil {
			t.Error(err)
		}
	})
	if strings.Join(got, ",") != "a/1,a/2" {
		t.Errorf("a component prefix scan = %v, want [a/1 a/2]", got)
	}
}

// TestScanStopsAtKeysOutOfOrder changes the first key of a table's second
// page to one below the whole table. A scan in a write goes on by seeking
// past its last key, so it would come back to the first page for ever.
func TestScanStopsAtKeysOutOfOrder(t *testing.T) {
	const rows, base = 200, uint64(0x5A5A5A5A5A5A0000)
	path := newStore(t)
	value := func(k uint64) []byte { return fmt.Appendf(nil, `{"n":%d}%100s`, k, "") }
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		for k := range uint64(rows) {
			if err := usersRows(tx).Put(u64(base+k), value(k)); err != nil {
				return err
			}
		}
		return nil
	})
	second := uint64(1) // a page's first key also stands in the branch page above it
	for b := fileBytes(t, path); bytes.Count(b, u64(base+second)) != 2; second++ {
		if second == rows {
			t.Fatal("the rows fill no second page")
		}
	}
	patchOnce(t, path, string(append(u64(base+second), value(second)...)), string(append(u64(1), value(second)...)))
	s, users, err := newStoreTables()
	if err != nil {
		t.Fatal(err)
	}
	db, err := bolttable.Open(t.Context(), path, s, storeOptions())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	scan := func(where string, r *bolttable.ReadTx, reverse bool, each func(n int) error) {
		n := 0
		err := users.Scan(r, bolttable.Range{Reverse: reverse}, func(uint64, *row) (bool, error) {
			if n++; n > rows {
				return false, errors.New("the scan does not end")
			}
			return true, each(n)
		})
		if !errors.Is(err, bolttable.ErrInvalidFile) || !strings.Contains(err.Error(), "key order") {
			t.Errorf("Scan in %s, reverse %v, after %d of %d rows = %v, want ErrInvalidFile naming the key order", where, reverse, n, rows, err)
		}
	}
	only := func(int) error { return nil }
	view(t, db, func(r *bolttable.ReadTx) {
		scan("a View", r, false, only)
		scan("a View", r, true, only)
	})
	if err := update(t, db, func(tx *bolttable.Tx) error {
		scan("an Update", tx.Read(), false, only)
		scan("an Update that writes", tx.Read(), false, func(n int) error { return users.RaiseSequence(tx, uint64(n)) })
		return nil
	}); err != nil {
		t.Errorf("Update = %v", err)
	}
}

// TestScanInAWriteMeetsEveryKey changes one key in the middle of a table's
// page, where a seek by key would skip rows without a word. A scan that reads
// inside a write meets every stored key, so it names the damage.
func TestScanInAWriteMeetsEveryKey(t *testing.T) {
	const rows, base = 50, uint64(0x5A5A5A5A5A5A0000)
	for _, c := range []struct {
		name string
		key  uint64
	}{{"a key below its page", 1}, {"a key above its page", base + rows}} {
		t.Run(c.name, func(t *testing.T) {
			path := newStore(t)
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				for k := range uint64(rows) {
					if err := usersRows(tx).Put(u64(base+k), fmt.Appendf(nil, `{"n":%d}`, k)); err != nil {
						return err
					}
				}
				return nil
			})
			patchOnce(t, path, string(u64(base+25))+`{"n":25}`, string(u64(c.key))+`{"n":25}`)
			s, users, err := newStoreTables()
			if err != nil {
				t.Fatal(err)
			}
			db, err := bolttable.Open(t.Context(), path, s, storeOptions())
			if err != nil {
				t.Fatal(err)
			}
			closeAtEnd(t, db)
			for _, reverse := range []bool{false, true} {
				n := 0
				err := update(t, db, func(tx *bolttable.Tx) error {
					return users.Scan(tx.Read(), bolttable.Range{Reverse: reverse}, func(uint64, *row) (bool, error) {
						n++
						return true, nil
					})
				})
				if !errors.Is(err, bolttable.ErrInvalidFile) {
					t.Errorf("Scan, reverse %v, answered %v after %d of %d rows, want ErrInvalidFile", reverse, err, n, rows)
				}
			}
		})
	}
}
