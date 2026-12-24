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
		entryPoint{"OpenReadOnly", func(t *testing.T, path string) error {
			db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
			if db != nil {
				t.Error("the call answered a ReadDB")
				if err := db.Close(closeContext(t)); err != nil {
					t.Error(err)
				}
			}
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
	users, err := bolttable.DefineTable(app, "users", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.users"})
	if err != nil {
		return nil, nil, err
	}
	_, err = bolttable.DefineTable(cache, "pages", bolttable.StringKey{}, rowCodec(), bolttable.TableOptions{ID: "cache.pages"})
	return s, users, err
}

// createStore is an Open of a path that holds no store yet and, with init
// set, an Update of its first rows.
func createStore(ctx context.Context, path string, s *bolttable.Schema, o bolttable.Options, init func(*bolttable.Tx) error) (*bolttable.DB, error) {
	db, err := bolttable.Open(ctx, path, s, o)
	if err != nil || init == nil {
		return db, err
	}
	if err := db.Update(ctx, init); err != nil {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), watchdog)
		defer cancel()
		return nil, errors.Join(err, db.Close(cctx))
	}
	return db, nil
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

// closeIfOpen fails the test when an entry point that should have refused
// answered a DB, and closes it.
func closeIfOpen(t *testing.T, db *bolttable.DB) {
	t.Helper()
	if db != nil {
		t.Error("the call answered a DB")
		if err := db.Close(closeContext(t)); err != nil {
			t.Error(err)
		}
	}
}
