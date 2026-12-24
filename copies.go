package bolttable

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// SpaceError reports that an operation lacked space: a space check that
// refused it before it wrote anything (Err nil), or a second file whose write
// ran out of space after the check passed (Err the write's error; the file is
// discarded). It matches ErrNoSpace. Its text names Op,
// Dir, Need and Free, never Err.
type SpaceError struct {
	Err  error  // the write's error, holding its ENOSPC or EDQUOT errno; nil for a check's refusal
	Op   string // "upgrade", an open's update, or "copy"
	Dir  string // where they are needed
	Need int64  // bytes the operation needs; 0 when it ended before that was known
	Free int64  // bytes available to the process: statfs Bavail times the block size, read again after a failed write
}

// Error prints Op, Dir, Need and Free only.
func (e *SpaceError) Error() string {
	if e.Need == 0 {
		return fmt.Sprintf("%s in %s: %s, free %d bytes", ErrNoSpace.Error(), e.Dir, e.Op, e.Free)
	}
	return fmt.Sprintf("%s in %s: %s needs %d bytes, free %d", ErrNoSpace.Error(), e.Dir, e.Op, e.Need, e.Free)
}

// Is reports whether target is ErrNoSpace.
func (*SpaceError) Is(target error) bool { return target == ErrNoSpace }

// Unwrap returns Err.
func (e *SpaceError) Unwrap() error { return e.Err }

// Copy is one older file of a store that the library keeps.
type Copy struct {
	Taken time.Time // when the file was last written, UTC
	Path  string    // for Look
	N     int       // its number; a higher number is newer
	// Replaced is set for a file that this version of the program wrote, which a
	// restore, a going back or a repair replaced; GoBack passes it over.
	// Without it the file is from before an update.
	Replaced bool
}

// Copies lists the older files of the store at livePath, the newest first. It
// needs no lease and creates nothing.
func Copies(livePath string) ([]Copy, error) { return listCopies(livePath) }

const (
	updatedPrefix  = "old-"      // a file from before an update
	replacedPrefix = "replaced-" // a file a restore or a going back replaced
)

// parseCopyName parses name exactly as old-<n> or replaced-<n>, n a decimal
// from 1 with no leading zero.
func parseCopyName(name string) (n int, replaced, ok bool) {
	num, ok := strings.CutPrefix(name, updatedPrefix)
	if !ok {
		num, ok = strings.CutPrefix(name, replacedPrefix)
		replaced = true
	}
	if !ok || num == "" || num[0] == '0' || strings.ContainsFunc(num, func(c rune) bool { return c < '0' || c > '9' }) {
		return 0, false, false
	}
	n, err := strconv.Atoi(num)
	return n, replaced, err == nil
}
