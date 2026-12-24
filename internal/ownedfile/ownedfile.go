// Package ownedfile checks every file bolttable owns on the descriptor it
// opened, never by its path.
package ownedfile

import (
	"errors"
	"os"
)

// ErrRefused matches every refusal of Open.
var ErrRefused = errors.New("ownedfile: file refused")

// Check names what a refusal found.
type Check string

// The checks Open refuses by.
const (
	CheckBaseName Check = "not one base name"
	CheckSymlink  Check = "a symbolic link" // the final name
	CheckRegular  Check = "not a regular file"
	CheckOwner    Check = "not owned by the user this program runs as"
	checkFstat    Check = "fstat"         // the descriptor could not be read
	checkBlocking Check = "blocking mode" // O_NONBLOCK could not be cleared
)

// Error is a refusal: the check that refused. The caller knows
// which file it opened.
type Error struct {
	Err   error // the system call's errno, for fstat and blocking mode
	Check Check
}

func (e *Error) Error() string {
	msg := string(e.Check)
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Is reports whether target is ErrRefused.
func (*Error) Is(target error) bool { return target == ErrRefused }

// Unwrap returns Err.
func (e *Error) Unwrap() error { return e.Err }

// Open opens name, one base name in root's directory, refusing a symlink
// there, and requires a regular file owned by the effective uid. A refusal
// answers an *Error naming the check, a failed open the system's errno.
func Open(root *os.Root, name string, flag int) (*os.File, error) {
	return openOwned(root, name, flag)
}
