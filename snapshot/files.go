package snapshot

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cplieger/bolttable"
)

// Files holds the three live paths' locks for the process's life and what
// Recover found at this start.
type Files struct {
	fs   fsys
	kept *Kept
	// keptBy is the record the kept generation was read from: the import's
	// marker.
	keptBy *marker
	// engine is the Snapshot running on these files, which Resolve goes
	// through so its handles and maintenance follow.
	engine  *Snapshot
	locks   map[string]*bolttable.Lock
	paths   Paths
	outcome Outcome
	mu      sync.Mutex
	// resolving runs one Resolve at a time.
	resolving sync.Mutex
}

// Lock answers the lock of part's live path, "data", "accounts" or
// "settings", for the part's Live as its Options.Lock. It is nil when
// Recover could not take it, which Outcome's Blocked names. Lock of another
// name panics.
func (f *Files) Lock(part string) *bolttable.Lock {
	if f.paths.live(part) == "" {
		panic(fmt.Sprintf("snapshot: Files.Lock of unknown part %q", part))
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.locks[part]
}

// Outcome answers what Recover found and did at this start, or the live
// blocked state an operation of this process left.
func (f *Files) Outcome() Outcome {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.outcome.clone()
}

// Kept answers the kept generation, if there is one.
func (f *Files) Kept() (Kept, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.kept == nil {
		return Kept{}, false
	}
	k := *f.kept
	k.Parts, k.Missing = slices.Clone(k.Parts), slices.Clone(k.Missing)
	return k, true
}

// setKept records the kept generation m leaves, k; nil for none.
func (f *Files) setKept(m *marker, k *Kept) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.kept, f.keptBy = k, m
}

// keptRecord answers the record of the kept generation, if there is one.
func (f *Files) keptRecord() (*marker, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.keptBy, f.keptBy != nil
}

// setOutcome records the live state an operation of this process left.
func (f *Files) setOutcome(o *Outcome) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.outcome = *o
}

// Resolve is a blocked state's one repair, at start or live, answering the
// Outcome it leaves, Blocked again when a step fails or a finish would
// rename over an existing file. It never deletes or overwrites a live or
// kept file, finishes what a commit could have made, and leaves one kept
// record naming every .pre-import. With a Snapshot over f it runs through
// the Snapshot's handles and maintenance, then opens every handle. Its
// error is snapshot_busy while an operation runs, or a lock another
// process holds.
func (f *Files) Resolve() (Outcome, error) {
	if s := f.bound(); s != nil {
		o, err := s.resolve(context.Background())
		if r, ok := errors.AsType[*refusal](err); ok && (r.Code == codeBlocked || r.Code == codeUnfinished) {
			return o, nil
		}
		return o, err
	}
	fsy := f.fs
	if fsy == nil {
		fsy = osFS{}
	}
	return f.resolveAt(fsy, time.Now, slog.Default())
}

// bound is the Snapshot running on f, nil for none.
func (f *Files) bound() *Snapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.engine
}

// errFilesBound refuses a second Snapshot over one Files, whose operations
// would not exclude each other's.
var errFilesBound = errors.New("Files serves another Snapshot")

// bind records s as the Snapshot running on f, refusing a second one.
func (f *Files) bind(s *Snapshot) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.engine != nil {
		return errFilesBound
	}
	f.engine = s
	return nil
}

// Close releases the locks once every handle on them has closed; before
// that it fails and every lock stays held. A second Close answers nil.
func (f *Files) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return bolttable.ReleaseLocks(f.locks[partAccounts], f.locks[partSettings], f.locks[partData])
}

// Outcome is what Recover found and did at a start, or what an operation of
// this process left unfinished.
type Outcome struct {
	Started time.Time
	// Blocked is non-nil when Recover could neither finish nor discard what
	// it found, or an operation of this process could not finish: no handle
	// may open (at start), or maintenance holds (live), until Resolve.
	Blocked *Blocked
	// Reset names, per part, the namespaces an import reset inside its
	// staged file, which its handle's reset policy allowed; nil when none.
	Reset map[string][]string
	// Op is "import", "revert", "keep" or "resolve", a restore or reset
	// being an "import"; "" when Recover found nothing to do.
	Op    string
	Parts []string
	// Committed is true when the operation's marker was found and the
	// operation finished, false when an import's staged files had no marker
	// and were deleted.
	Committed bool
}

// clone is a copy of o sharing nothing with it.
func (o *Outcome) clone() Outcome {
	c := *o
	c.Parts = slices.Clone(o.Parts)
	if o.Reset != nil {
		c.Reset = make(map[string][]string, len(o.Reset))
		for part, names := range o.Reset {
			c.Reset[part] = slices.Clone(names)
		}
	}
	if o.Blocked != nil {
		b := *o.Blocked
		b.Paths = slices.Clone(b.Paths)
		c.Blocked = &b
	}
	return c
}

// Blocked is a state Recover can neither finish nor discard, or an
// operation that committed and could not finish. As an error it names the
// state and its paths, and wraps Err.
type Blocked struct { //nolint:errname // a state read from Outcome first, an error second
	// Err is a finish_failed state's error: the step that failed.
	Err error
	// State is "stray_pre_import", "marker_unreadable", "marker_mismatch"
	// or "finish_failed".
	State string
	// Paths are the files the state names.
	Paths []string
	// Live is true when an operation of this process left the state, with
	// maintenance held.
	Live bool
}

func (b *Blocked) Error() string {
	msg := "snapshot: blocked: " + b.State
	if len(b.Paths) > 0 {
		msg += " (" + strings.Join(b.Paths, ", ") + ")"
	}
	if b.Err != nil {
		msg += ": " + b.Err.Error()
	}
	return msg
}

func (b *Blocked) Unwrap() error { return b.Err }

// Kept is the kept generation: the files an operation set aside as
// <file>.pre-import until a person keeps or reverts them.
type Kept struct {
	// Started is when the operation that set the files aside began.
	Started time.Time
	// Op is "import", "restore", "reset" or "resolve".
	Op string
	// Parts are what a revert puts back: each part whose file has a
	// .pre-import.
	Parts []string
	// Missing is each part whose .pre-import the record names and is gone.
	Missing []string
}
