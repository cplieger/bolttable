package bolttable_test

import (
	"context"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// entryPointCase is one arm of TestEveryEntryPointChecksMarkers: a call of
// the reads or writes rows, made with a read transaction's context while
// a concurrent writer's commit is held. A unit that adds such a call
// appends its arm from its own test file's init function.
type entryPointCase struct {
	call func(ctx context.Context, db *bolttable.DB) error
	name string
}

var entryPointCases = []entryPointCase{
	{name: "View", call: func(ctx context.Context, db *bolttable.DB) error { return db.View(ctx, viewNothing) }},
	{name: "Update", call: func(ctx context.Context, db *bolttable.DB) error {
		return db.Update(ctx, func(*bolttable.Tx) error { return nil })
	}},
	{name: "Batch", call: func(ctx context.Context, db *bolttable.DB) error {
		return db.Batch(ctx, func(*bolttable.Tx) error { return nil })
	}},
	{name: "View", call: func(ctx context.Context, db *bolttable.DB) error { _, err := db.Report(ctx); return err }},
}

func TestEveryEntryPointChecksMarkers(t *testing.T) {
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
			returnsWithin(t, c.name+" inside a View", func() {
				if err := f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
					wantReentrant(t, c.call(r.Context(), f.db), c.name)
					return nil
				}); err != nil {
					t.Error(err)
				}
			})
			close(release)
			if err := <-committed; err != nil {
				t.Errorf("the held commit = %v, want it to complete", err)
			}
		})
	}
}
