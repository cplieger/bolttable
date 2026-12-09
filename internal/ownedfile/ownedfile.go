// Package ownedfile checks every file bolttable owns on the descriptor it
// opened, never by its path, and opens an operator's input file without
// hanging on a FIFO or a device.
package ownedfile

import (
	"errors"
	"os"
)

// ErrRefused matches every refusal of Open and OpenInput.
var ErrRefused = errors.New("ownedfile: file refused")

// Check names what a refusal found.
type Check string

// The checks Open and OpenInput refuse by.
const (
	CheckBaseName Check = "base name"      // the name is not one base name
	CheckSymlink  Check = "symlink"        // the final name is a symlink
	CheckRegular  Check = "regular file"   // not a regular file
	CheckOwner    Check = "owner"          // not owned by the effective uid
	CheckMode     Check = "group or other" // group or other permission bits set
	checkFstat    Check = "fstat"          // the descriptor could not be read
	checkBlocking Check = "blocking mode"  // O_NONBLOCK could not be cleared
)

// Error is a refusal: the check that refused and the path it names. It
// carries no byte of the file.
type Error struct {
	Err   error // the system call's error, for fstat and blocking mode
	Check Check
	Path  string
}

func (e *Error) Error() string {
	msg := ErrRefused.Error() + ": " + string(e.Check) + ": " + e.Path
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Is reports whether target is ErrRefused.
func (*Error) Is(target error) bool { return target == ErrRefused }

// Unwrap returns Err.
func (e *Error) Unwrap() error { return e.Err }

// Open opens name, one base name in root's directory, with openat(2) on
// the descriptor of root.Open(".") and O_NOFOLLOW, O_NONBLOCK and
// O_CLOEXEC added to flag, so any final symlink, one inside the root
// included (which os.Root follows), fails. It fstats the descriptor and
// requires a regular file owned by the process's effective uid with no
// group or other permission bits, then clears O_NONBLOCK. A refusal closes
// what it opened and answers an *Error naming the check and the path; a
// missing name answers the system's error, matching fs.ErrNotExist.
func Open(root *os.Root, name string, flag int) (*os.File, error) {
	return openOwned(root, name, flag)
}

// OpenInput opens a file an operator supplies (an archive given to
// storecmd), which is an input and not a file bolttable owns: O_RDONLY
// with O_NONBLOCK, then fstat requires a regular file, so a FIFO or a
// device never hangs or feeds the read; it checks no owner or mode, then
// clears O_NONBLOCK. A symlink to a regular file opens.
func OpenInput(path string) (*os.File, error) { return openInput(path) }
