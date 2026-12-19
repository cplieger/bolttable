package bolttable

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
)

// SpaceError reports that an operation lacked space: a space check that
// refused it before it wrote anything (Err nil), or a copy whose write ran
// out of space after the check passed (Err the write's error; the pending
// copy is discarded). It matches ErrNoSpace. Its text names Op, Need and
// Free only, never Err.
type SpaceError struct {
	Err  error  // the write's error, projected, holding its ENOSPC or EDQUOT errno; nil for a check's refusal
	Op   string // "install" ((*Lock).TakeCopy)
	Need int64  // bytes the operation needs
	Free int64  // bytes available to the process: statfs Bavail times the block size, read again after a failed write
}

// Error prints Op, Need and Free only.
func (e *SpaceError) Error() string {
	return fmt.Sprintf("%s: %s needs %d bytes, free %d", ErrNoSpace.Error(), e.Op, e.Need, e.Free)
}

// Is reports whether target is ErrNoSpace.
func (*SpaceError) Is(target error) bool { return target == ErrNoSpace }

// Unwrap returns Err.
func (e *SpaceError) Unwrap() error { return e.Err }

// Copy is one copy the library keeps of a store file.
type Copy struct {
	Taken      time.Time // the copy file's modification time, UTC; shown to operators only
	Path       string    // the copy's path, for OpenReadOnly
	Generation string    // the install that took it (old-<n>-<generation>); "" for a copy an open took (old-<n>)
	N          int       // its number; a higher number is newer
}

// Copies lists livePath's copies of both kinds, the ones PruneCopies
// counts, highest N first. It needs no lease and creates nothing; a file
// with no private directory answers none. It warns logger of who else can
// reach the private directory and copies/, a nil one resolved to
// slog.Default at each call.
func Copies(livePath string, logger *slog.Logger) ([]Copy, error) {
	return listCopies(livePath, openLogger(logger, ""))
}

// WorkFile creates or checks the path's private directory and its work/
// and answers the absolute path of a fresh name work/<kind>-<n>; it
// creates no file. kind is 1 to 16 bytes of a-z, else ErrMisuse. A crash
// leaves a file written there to the next writable open's clean-up. While
// an open DB or a Live has adopted the Lock it answers ErrMisuse before
// any open.
func (l *Lock) WorkFile(kind string) (string, error) {
	if !isKind(kind) {
		return "", fmt.Errorf("%w: a work file's kind is 1 to 16 bytes of a-z", ErrMisuse)
	}
	return l.workFile(kind)
}

// Install renames work/<base> over the lock's path, then syncs the parent
// and, best-effort, work/. base is the base name of a path WorkFile gave,
// holding a synced, closed store. A base of another form, or a Lock an
// open DB or a Live has adopted, answers ErrMisuse before any open; a work/
// entry that is no regular file answers ErrMisuse, and a base missing from
// work/ a *FileError with FileReplace matching fs.ErrNotExist. None of
// these renames anything. A failed parent sync answers its *FileError
// after the rename, with the installed file at the path.
func (l *Lock) Install(base string) error {
	if !isWorkName(base) {
		return fmt.Errorf("%w: Install takes the base name of a path WorkFile gave", ErrMisuse)
	}
	return l.install(base)
}

// MarkInstall writes record, at most 4 KiB, as the path's install mark,
// install.mark in its private directory, creating or checking that
// directory. It first syncs work/, so every staged name the record names
// is durable, then publishes the mark as a new name, the private directory
// synced. While a mark stands, every Open and Create of the path refuses
// with a *FileError with FileInstall before its clean-up; a read-only open
// is not refused. ErrMisuse when a mark already stands, and before any
// open while an open DB or a Live has adopted the Lock.
func (l *Lock) MarkInstall(record []byte) error {
	if len(record) > maxMarkRecord {
		return fmt.Errorf("%w: an install mark's record is over 4 KiB", ErrMisuse)
	}
	return l.markInstall(record)
}

// InstallMark answers the standing mark's record; ok is false with none.
// It creates and syncs no directory, and a mark the opened-handle check
// refuses answers a *FileError with FileInstall.
func (l *Lock) InstallMark() (record []byte, ok bool, err error) { return l.installMark() }

// ClearInstall syncs the lock's parent directory, so every rename the
// install made over the path is durable, then removes the mark and syncs
// the private directory. While an open DB or a Live has adopted the Lock
// it answers ErrMisuse before any open; otherwise, with no mark, it
// returns nil and syncs nothing.
func (l *Lock) ClearInstall() error { return l.clearInstall() }

// ClearWork removes every entry of the path's private directory's work/
// and filesafe's temporaries at the top of the private directory and of
// copies/, as a writable open's clean-up does, under the held lease; the
// install mark and the copies are kept, and a directory that is not there
// is not created. While an open DB or a Live has adopted the Lock it
// answers ErrMisuse before any open.
func (l *Lock) ClearWork() error { return l.clearWork() }

// TakeCopy copies the lock's live file, opened read-only under this
// Lock, and publishes it as the new name copies/old-<n>-<generation>,
// pruning nothing. generation is 32 lowercase hex digits, a hyphen and 1
// to 8 bytes of a-z, else ErrMisuse. A live file that does not open
// answers the open's error, a page it cannot read ErrReadFault, and a
// space preflight shortfall a *SpaceError with Op "install"; none of
// them publishes anything. While an open DB or a Live has adopted the
// Lock it answers ErrMisuse before any open.
func (l *Lock) TakeCopy(ctx context.Context, generation string) (Copy, error) {
	if !isGeneration(generation) {
		return Copy{}, fmt.Errorf("%w: a copy's generation is 32 lowercase hex digits, a hyphen and 1 to 8 bytes of a-z", ErrMisuse)
	}
	return l.takeCopy(ctx, generation)
}

// PruneCopies prunes copies/ to the keep highest numbers of either kind
// (zero means 1; a negative keep answers ErrMisuse), removing no name
// that does not parse exactly as a copy's; with no copies/ it does
// nothing.
func (l *Lock) PruneCopies(keep int) error {
	if keep < 0 {
		return fmt.Errorf("%w: PruneCopies' keep is negative", ErrMisuse)
	}
	return l.pruneCopies(max(keep, 1))
}

// maxMarkRecord is the largest install mark record.
const maxMarkRecord = 4 << 10

// errMarkTooLarge is an install mark over maxMarkRecord bytes.
var errMarkTooLarge = errors.New("the record is over 4 KiB")

// isKind reports whether kind is 1 to 16 bytes of a-z.
func isKind(kind string) bool { return isLower(kind, 16) }

// isWorkName matches the names freshWorkName draws, so Install takes
// every name WorkFile gives.
func isWorkName(base string) bool {
	kind, n, ok := strings.Cut(base, "-")
	return ok && isKind(kind) && len(n) == 16 && isHex(n)
}

// isLower reports whether s is 1 to n bytes of a-z.
func isLower(s string, n int) bool {
	if s == "" || len(s) > n {
		return false
	}
	for _, c := range []byte(s) {
		if c < 'a' || c > 'z' {
			return false
		}
	}
	return true
}

// isGeneration reports whether g is 32 lowercase hex digits, a hyphen
// and 1 to 8 bytes of a-z.
func isGeneration(g string) bool {
	id, part, ok := strings.Cut(g, "-")
	return ok && len(id) == 32 && isHex(id) && isLower(part, 8)
}

func isHex(s string) bool {
	for _, c := range []byte(s) {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// parseCopyName parses name exactly as old-<n> or old-<n>-<generation>,
// n a decimal from 1 with no leading zero.
func parseCopyName(name string) (n int, generation string, ok bool) {
	rest, ok := strings.CutPrefix(name, "old-")
	if !ok {
		return 0, "", false
	}
	num, generation, hasGen := strings.Cut(rest, "-")
	if hasGen && !isGeneration(generation) {
		return 0, "", false
	}
	if num == "" || num[0] < '1' || num[0] > '9' {
		return 0, "", false
	}
	for _, c := range []byte(num) {
		if c < '0' || c > '9' {
			return 0, "", false
		}
	}
	n, err := strconv.Atoi(num)
	if err != nil {
		return 0, "", false
	}
	return n, generation, true
}
