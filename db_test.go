package bolttable_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	eventRows["bolttable.engine.file_reopened"] = bolttable.LogEventRow{Level: slog.LevelError}
	entryPoints = append(entryPoints,
		entryPoint{"Open", func(t *testing.T, path string) error {
			db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
			closeIfOpen(t, db)
			return err
		}},
		entryPoint{"Create", func(t *testing.T, path string) error {
			db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
			closeIfOpen(t, db)
			return err
		}},
		entryPoint{"OpenReadOnly", func(t *testing.T, path string) error {
			db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
			closeIfOpen(t, db)
			return err
		}},
	)
}

// storeSchema is the open tests' schema: a durable namespace app with a
// table users and a clearable namespace cache with a table pages.
func storeSchema(t testing.TB) *bolttable.Schema {
	t.Helper()
	s, err := newStoreSchema()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func newStoreSchema() (*bolttable.Schema, error) {
	s, _, err := newStoreTables()
	return s, err
}

// newStoreTables is newStoreSchema with its table app.users.
func newStoreTables() (*bolttable.Schema, *bolttable.Table[uint64, row], error) {
	s, err := bolttable.NewSchema("app")
	if err != nil {
		return nil, nil, err
	}
	app, err := s.Namespace("app", bolttable.NamespaceOptions{ID: "app"})
	if err != nil {
		return nil, nil, err
	}
	cache, err := s.Namespace("cache", bolttable.NamespaceOptions{ID: "cache", Clearable: true})
	if err != nil {
		return nil, nil, err
	}
	users, err := bolttable.DefineTable(app, 'u', "users", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.users"})
	if err != nil {
		return nil, nil, err
	}
	_, err = bolttable.DefineTable(cache, 'p', "pages", bolttable.StringKey{}, rowCodec(), bolttable.TableOptions{ID: "cache.pages"})
	return s, users, err
}

// storeOptions is a valid Options for the open tests.
func storeOptions() bolttable.Options { return bolttable.Options{Name: "app"} }

// closeContext is a context ended at the watchdog whose parent outlives
// t.Context, which a cleanup already sees ended.
func closeContext(t testing.TB) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), watchdog)
	t.Cleanup(cancel)
	return ctx
}

// store is what an open answers beside its error, exactly one of the two.
type store interface {
	comparable
	Close(ctx context.Context) error
}

// wantStore takes an open's answer where the test needs the store: it fails
// the test at once on an error or on neither, closing a store answered
// beside an error first.
func wantStore[S store](t testing.TB, s S, err error) S {
	t.Helper()
	var none S
	switch {
	case s != none && err != nil:
		if cerr := closeJoined(t, s); cerr != nil {
			t.Error(cerr)
		}
		t.Fatalf("the open answered a store and %v", err)
	case err != nil:
		t.Fatalf("the open: %v", err)
	case s == none:
		t.Fatal("the open answered neither a store nor an error")
	}
	return s
}

// closeIfOpen takes an open's store where the test needs a refusal: it
// fails the test when there is one, and closes it.
func closeIfOpen[S store](t testing.TB, s S) {
	t.Helper()
	var none S
	if s != none {
		t.Error("the call answered a store")
		if err := closeJoined(t, s); err != nil {
			t.Error(err)
		}
	}
}

// closeAnswer takes an open's answer for a caller that judges the error
// itself: it closes any store and answers the error joined with the
// close's, and fails the test on a store beside an error or on neither.
func closeAnswer[S store](t testing.TB, s S, err error) error {
	t.Helper()
	var none S
	if s == none {
		if err == nil {
			t.Error("the open answered neither a store nor an error")
		}
		return err
	}
	if err != nil {
		t.Errorf("the open answered a store and %v", err)
	}
	return errors.Join(err, closeJoined(t, s))
}
