package bolttable_test

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/cplieger/bolttable/v2"
)

type polledRepo struct {
	Polled int64 `json:"polled"`
}

// A compare-and-set is a Get, a comparison and a write inside one Update:
// the single writer makes it atomic, and a Batch rerun decides again.
// Here a poll result older than the stored one is never written.
func Example_compareAndSet() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "bolttable-example")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)
	s := bolttable.Must(bolttable.NewSchema("app"))
	ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	repos := bolttable.Must(bolttable.DefineTable(ns, 'r', "repos", bolttable.Uint64Key{}, bolttable.JSON[polledRepo](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.repos"}))
	db, err := bolttable.Create(ctx, filepath.Join(dir, "app.db"), s, bolttable.Options{Name: "app", Build: "1"}, nil)
	if err != nil {
		log.Fatal(err)
	}
	keepNewer := func(id uint64, polled int64) error {
		return db.Update(ctx, func(tx *bolttable.Tx) error {
			stored, found, err := repos.Get(tx.Read(), id)
			if err != nil || (found && stored.Polled >= polled) {
				return err
			}
			return repos.Put(tx, id, &polledRepo{Polled: polled})
		})
	}
	for _, polled := range []int64{20, 10} {
		if err := keepNewer(1, polled); err != nil {
			log.Fatal(err)
		}
	}
	if err := db.View(ctx, func(r *bolttable.ReadTx) error {
		stored, _, err := repos.Get(r, 1)
		fmt.Println(stored.Polled)
		return err
	}); err != nil {
		log.Fatal(err)
	}
	closeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := db.Close(closeCtx); err != nil {
		log.Fatal(err)
	}
	// Output: 20
}
