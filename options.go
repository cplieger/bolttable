package bolttable

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/cplieger/bolttable/v2/internal/seam"
)

// Options configures Open. Every zero value but Name's works
// and means the default its field names. Open copies every value
// it keeps, so a caller may change or reuse o afterwards.
type Options struct {
	// Logger receives the library's operator log lines, each with the
	// open's Name as its part. Lines carry kinds and counts, never key,
	// value or row bytes the library read from the file. nil means
	// slog.Default().
	Logger *slog.Logger

	// Lock and LockWait choose how the lease is held: with Lock set the
	// open runs under it and takes no lease of its own; otherwise it tries
	// the lease once when LockWait is zero or the open's ctx is a
	// transaction's, and waits up to LockWait, bounded by ctx, when it is
	// positive.
	Lock *Lock

	// OnCommit receives the records each committed run wrote and deleted, in
	// commit order, once the commit is durable and before the run's
	// AfterCommit functions; a run that changed none is left out. A commit
	// that failed or whose outcome is unknown never reaches it: after the
	// second the store is to be opened again, and then every reader reads
	// anew. It must be short and must not block. Its context carries the
	// committing call's values, never its cancellation, and a delivery
	// marker: a write or a waiting call of the same handle from it
	// answers ErrReentrant.
	OnCommit func(ctx context.Context, changes []Change)

	// OnCallbackPanic receives each panic recovered from an OnCommit or
	// AfterCommit function, with that item's delivery context, so a write
	// of the same handle from it answers ErrReentrant. nil logs it
	// through Logger at error level.
	OnCallbackPanic func(ctx context.Context, p CallbackPanic)

	// faults are bolttabletest's test faults, set only through
	// internal/seam.
	faults seam.Faults

	// Name is the store's part name, required: 1 to 64 bytes of lowercase
	// ASCII letters, digits, '.', '-' and '_', starting with a letter.
	Name string

	// DropDamaged makes this one open go on without damaged records, those
	// whose checksum fails, where an update would be refused for them. It
	// writes the store anew without them and keeps them in a file of their
	// own (Report.DamagedFile). An app sets it for one start, on a person's
	// word. A record that is whole and does not decode is no damage: it
	// refuses the update all the same.
	DropDamaged bool

	// App is the app's version, which its copies carry.
	App string

	// Restored runs once in every file made from a copy, before that file
	// takes the store's place: after a restore, after GoBack, and for a copy
	// somebody put in place by hand. There the app ends what must not come
	// back to life, such as sessions. Its writes are one save; its error
	// refuses the restore and leaves the store as it was.
	Restored func(ctx context.Context, tx *Tx) error

	// Reset configures the copies an open takes before it deletes or
	// rewrites rows.
	Reset ResetPolicy

	// LockWait is how long the open waits for the lease; zero tries once
	// and a negative wait is refused.
	LockWait time.Duration
}

// ResetPolicy configures the copies an open takes before it deletes or
// rewrites rows.
type ResetPolicy struct {
	// Keep is how many copies an open's pruning keeps: the Keep
	// highest-numbered of either kind, an open's (copies/old-<n>) and an
	// install's (old-<n>-<generation>), the one just taken included. Zero
	// means 1; a negative value refuses the open with ErrMisuse. An app
	// that alternates builds over one file sets Keep to at least 2 per
	// build switch it wants to survive, or gives each build its own data
	// path.
	Keep int
}

// keep is the number of copies pruning keeps.
func (p ResetPolicy) keep() int { return max(p.Keep, 1) }

// ReadOptions configures OpenReadOnly.
type ReadOptions struct {
	Logger *slog.Logger
}

// accepted validates o and answers the copy the open keeps: invalid
// options answer an error wrapping ErrMisuse that names the field. Options
// holds no slice, map or pointer-to-struct beyond the Logger and Lock
// handles, so the value copy is deep.
func (o *Options) accepted() (Options, error) {
	switch {
	case !validName(o.Name):
		return Options{}, fmt.Errorf("%w: Options.Name is 1 to 64 bytes of lowercase ASCII letters, digits, '.', '-' and '_', starting with a letter", ErrMisuse)
	case o.LockWait < 0:
		return Options{}, fmt.Errorf("%w: Options.LockWait is negative", ErrMisuse)
	case o.Reset.Keep < 0:
		return Options{}, fmt.Errorf("%w: Options.Reset.Keep is negative", ErrMisuse)
	}
	return *o, nil
}

func validName(name string) bool {
	return name != "" && len(name) <= 64 && 'a' <= name[0] && name[0] <= 'z' && strings.IndexFunc(name, notFormatChar) < 0
}

// openLogger is the logger the library writes through: l, or
// slog.Default, with part when it is not empty.
func openLogger(l *slog.Logger, part string) *slog.Logger {
	if l == nil {
		l = slog.Default()
	}
	if part != "" {
		l = l.With("part", part)
	}
	return l
}
