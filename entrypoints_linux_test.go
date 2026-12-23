package bolttable_test

import (
	"context"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// Each case runs with a transaction context while a commit is held, so
// a write that misses the reentry check would wait on the held writer.
type entryPointCase struct {
	call func(ctx context.Context, db *bolttable.DB) error
	name string
}

// Register new DB row entry points from their test file's init so the
// marker suite covers them.
var entryPointCases = []entryPointCase{
	{name: "View", call: func(ctx context.Context, db *bolttable.DB) error { return db.View(ctx, viewNothing) }},
	{name: "Update", call: func(ctx context.Context, db *bolttable.DB) error {
		return db.Update(ctx, func(*bolttable.Tx) error { return nil })
	}},
	{name: "Batch", call: func(ctx context.Context, db *bolttable.DB) error {
		return db.Batch(ctx, func(*bolttable.Tx) error { return nil })
	}},
}

// Register each new handle's marker checks from its test file's init so
// the suite covers handles beyond DB.
var entryPointHandles = map[string]func(t *testing.T, cases []entryPointCase){}

func TestEveryEntryPointChecksMarkers(t *testing.T) {
	for name, arm := range entryPointHandles {
		t.Run(name, func(t *testing.T) { arm(t, entryPointCases) })
	}
	for _, c := range entryPointCases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			held, release := make(chan struct{}), make(chan struct{})
			restore := bolttable.SetCommitHook(func(commit func() error) error {
				close(held)
				<-release
				return commit()
			})
			t.Cleanup(restore)
			committed := make(chan error, 1)
			go func() {
				committed <- update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 1, &user{Name: "held"}) })
			}()
			<-held
			restore()
			if err := f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
				wantReentrant(t, c.call(r.Context(), f.db), c.name)
				return nil
			}); err != nil {
				t.Error(err)
			}
			close(release)
			if err := <-committed; err != nil {
				t.Errorf("the held commit = %v, want it to complete", err)
			}
		})
	}
}
