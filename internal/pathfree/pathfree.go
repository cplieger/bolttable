// Package pathfree projects another package's error onto what a bolttable
// package may answer: errnos, the sentinels its caller names, this
// module's own errors, and their structure. A foreign error's own text, fields and type
// never reach the result, since any of them can name a path.
package pathfree

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"reflect"
	"slices"
	"strings"
	"syscall"

	"github.com/cplieger/go/filesafe"
)

// The projection's bounds, which a cyclic or shared tree reaches: past
// them ErrWithheld stands in.
const (
	maxDepth  = 16
	maxVisits = 64
)

// ErrWithheld stands for a foreign error that keeps no part.
var ErrWithheld = errors.New("cause withheld")

// module is the module whose own error types Free keeps whole: they are
// built path-free. Tests replace it, since their error types are the
// module's too.
var module = "github.com/cplieger/bolttable/v2"

// common are the sentinels Free keeps for every caller: filesafe's, the
// context's, io/fs's and errors.ErrUnsupported.
var common = []error{
	filesafe.ErrEmptyPath, filesafe.ErrUnsafePath, filesafe.ErrInvalidArgument,
	filesafe.ErrFileTooLarge, filesafe.ErrSymlinkTarget, filesafe.ErrRaced,
	filesafe.ErrNotRegular, filesafe.ErrNotDirectory, filesafe.ErrNotOwned,
	filesafe.ErrModeTooOpen, filesafe.ErrLeaseHeld, filesafe.ErrModeNotStored,
	filesafe.ErrParentNotSynced, filesafe.ErrAborted, filesafe.ErrFileBusy,
	filesafe.ErrModeUnsupported,
	context.Canceled, context.DeadlineExceeded, os.ErrDeadlineExceeded,
	fs.ErrInvalid, fs.ErrPermission, fs.ErrExist, fs.ErrNotExist, fs.ErrClosed,
	errors.ErrUnsupported,
}

// Free is err projected. A syscall.Errno, one of common or of sentinels
// and an error of a type this module defines are kept as themselves; an *fs.PathError,
// *os.LinkError or *os.SyscallError stands for its cause. Any other error
// stands for its parts: the sentinels its own Is matches, then its causes
// projected. One part stands alone; several join under an error whose
// text is theirs joined by ": "; none is ErrWithheld. A nil err is nil.
func Free(err error, sentinels []error) error {
	if err == nil {
		return nil
	}
	p := projection{sentinels: append(slices.Clone(common), sentinels...), visits: maxVisits}
	return p.project(err, 0)
}

type projection struct {
	sentinels []error
	visits    int
}

func (p *projection) project(err error, depth int) error {
	if depth >= maxDepth || p.visits <= 0 {
		return ErrWithheld
	}
	p.visits--
	switch e := err.(type) {
	case syscall.Errno:
		return e
	case *fs.PathError:
		return p.cause(e.Err, depth)
	case *os.LinkError:
		return p.cause(e.Err, depth)
	case *os.SyscallError:
		return p.cause(e.Err, depth)
	}
	if owned(err) || p.sentinel(err) {
		return err
	}
	parts := p.parts(err, depth)
	switch len(parts) {
	case 0:
		return ErrWithheld
	case 1:
		return parts[0]
	}
	return parts
}

// parts are the sentinels err's own Is matches, then its causes projected.
func (p *projection) parts(err error, depth int) joined {
	var parts joined
	if m, ok := err.(interface{ Is(error) bool }); ok {
		for _, s := range p.sentinels {
			if m.Is(s) {
				parts = parts.add(s)
			}
		}
	}
	for _, c := range children(err) {
		if c != nil && p.visits > 0 {
			parts = parts.add(p.project(c, depth+1))
		}
	}
	return parts
}

func (p *projection) cause(err error, depth int) error {
	if err == nil {
		return ErrWithheld
	}
	return p.project(err, depth+1)
}

// owned reports whether err's type is one this module defines.
func owned(err error) bool {
	t := reflect.TypeOf(err)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.PkgPath() == module || strings.HasPrefix(t.PkgPath(), module+"/")
}

// sentinel reports whether err is one of p.sentinels. It compares only
// errors of one comparable type, since == panics on an incomparable one.
func (p *projection) sentinel(err error) bool {
	t := reflect.TypeOf(err)
	if !t.Comparable() {
		return false
	}
	for _, s := range p.sentinels {
		if reflect.TypeOf(s) == t && s == err {
			return true
		}
	}
	return false
}

func children(err error) []error {
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		return []error{u.Unwrap()}
	case interface{ Unwrap() []error }:
		return u.Unwrap()
	}
	return nil
}

// joined is a projected error of several parts.
type joined []error

// add appends p unless it is a kept sentinel or ErrWithheld that j
// already holds, which a node and its cause both match.
func (j joined) add(p error) joined {
	if t := reflect.TypeOf(p); t.Comparable() {
		for _, q := range j {
			if reflect.TypeOf(q) == t && q == p {
				return j
			}
		}
	}
	return append(j, p)
}

func (j joined) Error() string {
	texts := make([]string, len(j))
	for i, p := range j {
		texts[i] = p.Error()
	}
	return strings.Join(texts, ": ")
}

func (j joined) Unwrap() []error { return j }
