package bolttable

import (
	"fmt"
	"log/slog"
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
	return fmt.Sprintf("%s in %s: %s needs %d bytes, free %d", ErrNoSpace.Error(), e.Dir, e.Op, e.Need, e.Free)
}

// Is reports whether target is ErrNoSpace.
func (*SpaceError) Is(target error) bool { return target == ErrNoSpace }

// Unwrap returns Err.
func (e *SpaceError) Unwrap() error { return e.Err }

// Copy is one copy the library keeps of a store file: the file from before
// an open's update.
type Copy struct {
	Taken time.Time // the copy file's modification time, UTC
	Path  string    // the copy's path, for OpenReadOnly
	N     int       // its number; a higher number is newer
}

// Copies lists livePath's copies, highest N first. It needs no lease and
// creates nothing; a file with no private directory answers none. It warns
// logger of who else can reach the private directory and copies/, a nil one
// resolved to slog.Default at each call.
func Copies(livePath string, logger *slog.Logger) ([]Copy, error) {
	return listCopies(livePath, openLogger(logger, ""))
}

// parseCopyName parses name exactly as old-<n>, n a decimal from 1 with no
// leading zero.
func parseCopyName(name string) (n int, ok bool) {
	num, ok := strings.CutPrefix(name, "old-")
	if !ok || num == "" || num[0] == '0' || strings.ContainsFunc(num, func(c rune) bool { return c < '0' || c > '9' }) {
		return 0, false
	}
	n, err := strconv.Atoi(num)
	return n, err == nil
}
