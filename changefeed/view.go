package changefeed

import (
	"errors"
	"sync"

	"github.com/cplieger/go/sse/v2"
	"github.com/cplieger/go/sse/v2/feedwire"
)

// errRevBound is a view revision past feedwire.MaxRev, which no frame,
// header or answer can carry.
var errRevBound = errors.New("changefeed: view revision past the largest the wire carries")

// errNotStarted is a source the view has no epoch of yet.
var errNotStarted = errors.New("changefeed: source not open yet")

// view is the state of one set of readers that hear the same kinds: per
// source, its own epoch, revisions, map and floors. mu orders every change
// of that state with the frames it publishes.
type view struct {
	// hub serves the view's streams; it is replaced under both mu and the
	// feed's hubs.mu, so either lock reads it.
	hub   *sse.Hub
	at    []*viewSource // by source index; nil for a source the view holds no kind of
	mu    sync.Mutex
	kinds uint64
	index int // in the feed's views, for logs
	id    [16]byte
}

// viewSource is a view's state for one source in its current epoch.
type viewSource struct {
	epoch string // "" until the source's first open
	// floors holds, per kind of the source, the view revision of the
	// newest commit that touched it; 0 when none has in this epoch.
	floors []uint64
	// revs maps each view revision the log could answer from, as of the
	// view's newest commit, to its store revision; an unlogged source has
	// none.
	revs      revRing
	rev       uint64
	retention uint64
	bound     int // retention+1: the most entries the log can answer from
	mapped    bool
	exhausted bool
}

// viewHead is a view's position on one source.
type viewHead struct {
	epoch string
	rev   uint64
}

// reset starts a new epoch of source si: view revision 0 at store revision
// head, every floor 0. retention below 0 keeps no map.
func (v *view) reset(si int, epoch string, head uint64, retention int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.at[si].reset(epoch, head, retention)
}

// open starts a new epoch of logged source s as reset does and publishes
// the epoch's listening frame.
func (v *view) open(f *Feed, s *source, epoch string, head uint64, retention int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	vs := v.at[s.index]
	vs.reset(epoch, head, retention)
	v.publishListening(f, s, vs)
}

func (vs *viewSource) reset(epoch string, head uint64, retention int) {
	vs.epoch, vs.rev, vs.exhausted = epoch, 0, false
	clear(vs.floors)
	vs.revs = revRing{}
	vs.mapped = false
	if retention < 0 {
		return
	}
	vs.mapped, vs.retention, vs.bound = true, uint64(retention), retention+1
	vs.revs.push(head, vs.bound)
}

// step counts one commit at store revision storeRev touching the view's
// kinds held of source s, and publishes its changed frame.
func (v *view) step(f *Feed, s *source, held, storeRev uint64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	vs := v.at[s.index]
	if vs.epoch == "" || vs.exhausted {
		return
	}
	if vs.rev == feedwire.MaxRev {
		vs.exhausted = true
		f.logger.Error("changefeed: view revision reached the largest the wire carries; the view answers internal_error until the source reopens", "source", s.spec.Name, "view", v.index)
		return
	}
	vs.rev++
	if vs.mapped {
		vs.revs.trimBelow(storeRev, vs.retention)
		vs.revs.push(storeRev, vs.bound)
	}
	for i := range s.names {
		if held&(1<<(s.first+i)) != 0 {
			vs.floors[i] = vs.rev
		}
	}
	v.publishChanged(f, s, vs, held)
}

// head answers the view's position on source si.
func (v *view) head(si int) (viewHead, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	vs := v.at[si]
	switch {
	case vs.epoch == "":
		return viewHead{}, errNotStarted
	case vs.exhausted:
		return viewHead{}, errRevBound
	}
	return viewHead{epoch: vs.epoch, rev: vs.rev}, nil
}

// revRing holds the store revisions of consecutive view revisions, first
// the oldest, in a ring that grows to at most the bound push is given.
type revRing struct {
	buf   []uint64
	first uint64 // the view revision of buf[head]
	head  int
	n     int
}

// push appends the store revision of the next view revision; at most
// bound entries are ever held, the oldest dropped first.
func (r *revRing) push(storeRev uint64, bound int) {
	if r.n == len(r.buf) {
		if r.n >= bound {
			r.pop()
		} else {
			r.grow(bound)
		}
	}
	r.buf[(r.head+r.n)%len(r.buf)] = storeRev
	r.n++
}

func (r *revRing) grow(bound int) {
	size := min(max(2*len(r.buf), 8), bound)
	buf := make([]uint64, size)
	for i := range r.n {
		buf[i] = r.buf[(r.head+i)%len(r.buf)]
	}
	r.buf, r.head = buf, 0
}

func (r *revRing) pop() {
	r.head = (r.head + 1) % len(r.buf)
	r.n--
	r.first++
}

// trimBelow drops every entry the log no longer answers from once the head
// is storeRev: Since answers after s only while s >= head - retention.
func (r *revRing) trimBelow(storeRev, retention uint64) {
	if storeRev <= retention {
		return
	}
	cut := storeRev - retention
	for r.n > 0 && r.buf[r.head] < cut {
		r.pop()
	}
}

// catchUpPosition is where a catch-up starts and what it answers: rev is the
// highest mapped view revision at or below the read's head, and after the
// store revision of the asked view revision, when known.
type catchUpPosition struct {
	epoch string
	rev   uint64
	after uint64
	known bool
}

// position maps view revision since of epoch on source si to its store
// revision, for a read whose head is store revision head. since is unknown
// on another epoch, outside the map, or above head.
func (v *view) position(si int, epoch string, since, head uint64) (catchUpPosition, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	vs := v.at[si]
	switch {
	case vs.epoch == "":
		return catchUpPosition{}, errNotStarted
	case vs.exhausted:
		return catchUpPosition{}, errRevBound
	}
	p := catchUpPosition{epoch: vs.epoch}
	r := &vs.revs
	i := r.n - 1
	for i >= 0 && r.at(i) > head {
		i--
	}
	if i < 0 {
		return p, nil
	}
	p.rev = r.first + uint64(i)
	if epoch != vs.epoch || since < r.first || since > p.rev {
		return p, nil
	}
	p.after, p.known = r.at(int(since-r.first)), true //nolint:gosec // since-r.first is at most i, an int
	return p, nil
}

// at is the store revision of the i-th held entry, the oldest first.
func (r *revRing) at(i int) uint64 {
	return r.buf[(r.head+i)%len(r.buf)]
}
