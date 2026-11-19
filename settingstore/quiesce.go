package settingstore

import (
	"context"
	"fmt"
	"sync"

	"github.com/cplieger/bolttable/internal/wirestand"
)

// quietHold is what quiesce holds until its last resume; Store.mu guards
// it.
type quietHold struct {
	// clears holds the components ClearPending was called for.
	clears  map[string]struct{}
	holders int
	// epoch is the handle's open when the first holder took the hold.
	epoch [16]byte
}

// Quiesce quiets the store while a file it reads is replaced. It holds
// every ClearPending call until the last resume, which applies them in one
// commit only when the handle has not opened since the first quiesce: a
// reopened file's marks describe its own values. Until resume every save
// answers derive_pending without waiting for its run, a save waiting
// already included. At QuietAll it also holds the derive runner, returning
// once the run in flight, cancelled, has returned. It returns ctx's error,
// holding nothing, when ctx ends first. resume is idempotent.
func (s *Store[D]) Quiesce(ctx context.Context, q wirestand.Quiet) (resume func(), err error) {
	return s.quiesce(ctx, q)
}

var _ wirestand.Quiescer = (*Store[struct{}])(nil)

// quiesce is Quiesce.
func (s *Store[D]) quiesce(ctx context.Context, q quiet) (resume func(), err error) {
	if q != quietWrites && q != quietAll {
		return nil, fmt.Errorf("settingstore: quiesce of level %d, not writes or all", q)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.hold.holders == 0 {
		s.hold = quietHold{clears: map[string]struct{}{}, epoch: s.c.live.Epoch()}
	}
	s.hold.holders++
	if s.runner != nil {
		s.runner.quietSaves()
	}
	s.mu.Unlock()
	if q != quietAll || s.runner == nil {
		return sync.OnceFunc(s.release), nil
	}
	if err := s.runner.holdRuns(ctx); err != nil {
		s.release()
		return nil, err
	}
	return sync.OnceFunc(func() {
		s.runner.releaseRuns()
		s.release()
	}), nil
}

// release ends one quiesce; the last applies the held clears.
func (s *Store[D]) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hold.holders--
	if s.runner != nil {
		s.runner.resumeSaves()
	}
	if s.hold.holders > 0 {
		return
	}
	h := s.hold
	s.hold = quietHold{}
	// A closed handle answers the zero epoch, so a swap whose reopen
	// failed drops the clears too.
	if len(h.clears) > 0 && s.c.live.Epoch() == h.epoch {
		s.clearMarks(h.clears)
	}
}
