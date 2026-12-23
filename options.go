package bolttable

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/cplieger/bolttable/v2/internal/seam"
)

// Options configures Open and Create. Every zero value but Name's works
// and means the default its field names. Open and Create copy every value
// they keep, so a caller may change or reuse o afterwards.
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

	// BeforeCommit runs once per run that reserves a revision, before the
	// engine commits, and returns the subjects the run's change records.
	// It may read, write Silent tables, call NextID on them, Mark, Stamp
	// and register AfterCommit functions; a write or NextID on a
	// non-silent table, a cascade that reaches one, and Touch answer
	// ErrMisuse, a fault. Its error fails the run and is returned as is.
	// Each subject it returns names a row (Table.Subject).
	BeforeCommit func(tx *Tx, p *Pending) ([]Subject, error)

	// OnCommit receives each committed change, in commit order, after the
	// commit is durable and before the change's AfterCommit functions
	// run. It must be short and must not block. Its context carries the
	// committing call's values, never its cancellation, and a delivery
	// marker: a write or a waiting call of the same handle from it
	// answers ErrReentrant.
	OnCommit func(ctx context.Context, c Change)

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

	// Reset configures the copies an open takes before it deletes or
	// rewrites rows.
	Reset ResetPolicy

	// LockWait is how long the open waits for the lease; zero tries once
	// and a negative wait is refused.
	LockWait time.Duration

	// Retention is how many of the newest revisions the change log keeps.
	// Zero means 10,000; a negative value refuses the open with
	// ErrMisuse. A reopen with a smaller value trims the log after
	// admission; a larger one keeps every stored entry.
	Retention int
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

	// readFault is bolttabletest's read fault, set only through
	// internal/seam; a pointer keeps ReadOptions comparable.
	readFault *readFault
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
	case o.Retention < 0:
		return Options{}, fmt.Errorf("%w: Options.Retention is negative", ErrMisuse)
	}
	return *o, nil
}

func validName(name string) bool {
	return name != "" && len(name) <= 64 && 'a' <= name[0] && name[0] <= 'z' && strings.IndexFunc(name, notFormatChar) < 0
}

// defaultRetention is the change log's Retention when Options.Retention
// is zero: enough for a client away over a typical restart window to
// catch up.
const defaultRetention = 10000

// retention is the number of newest revisions the change log keeps.
func (o *Options) retention() uint64 {
	if o.Retention == 0 {
		return defaultRetention
	}
	return uint64(o.Retention) //nolint:gosec // G115: accepted refuses a negative Retention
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
