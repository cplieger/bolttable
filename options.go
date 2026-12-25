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
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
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
	// answers ErrMisuse.
	OnCommit func(ctx context.Context, changes []Change)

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

	// Key names the key file the store's sealed fields belong to; the zero value
	// for a store without any. A store of another key answers ErrWrongKey.
	Key Key

	// rewrite is Rewrite's function.
	rewrite func(ctx context.Context, tx *Tx) error

	// App is the app's version, which its copies carry.
	App string

	// Now is the clock by which records end (DefineEnd); time.Now when nil.
	Now func() time.Time

	// Restored runs once in every file made from a copy, before that file
	// takes the store's place: after a restore, after GoBack, and for a copy
	// somebody put in place by hand. There the app ends what must not come
	// back to life, such as sessions. Its writes are one save; its error
	// refuses the restore and leaves the store as it was. It also runs in the
	// file ReadCopy makes for a moment, where the tables nobody asked for are
	// empty; so it does nothing outside of tx.
	Restored func(ctx context.Context, tx *Tx) error

	// Copied runs in every copy CopyTo makes, before the copy gets its name;
	// the store itself does not change. There the app opens what is sealed
	// with a key that the copy should not need, and Restored seals it again.
	// Such a copy belongs to no key (Key.ID). Its writes are one save; its
	// error ends the copy. The files kept from before an update are no copies
	// and stay sealed.
	Copied func(ctx context.Context, tx *Tx) error

	// LockWait is how long the open waits for the lease; zero tries once
	// and a negative wait is refused.
	LockWait time.Duration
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
