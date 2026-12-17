// Package pathfree projects another package's error onto what a bolttable
// package may answer: errnos, the sentinels its caller names, this
// module's own errors, and their structure. A foreign error's own text,
// fields and type never reach the result, since any of them can name a
// path.
package pathfree

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"reflect"
	"slices"
	"strings"
	"syscall"

	"github.com/cplieger/go/filesafe"
)

// The projection's bounds, which a cyclic, deep or wide tree reaches:
// past them ErrWithheld stands in.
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

// common are the sentinels Free keeps for every caller: every one filesafe
// declares, which TestKeptSentinelsAreComplete checks, and selected
// standard-library ones.
var common = []error{
	filesafe.ErrEmptyPath, filesafe.ErrUnsafePath, filesafe.ErrInvalidArgument,
	filesafe.ErrFileTooLarge, filesafe.ErrSymlinkTarget, filesafe.ErrRaced,
	filesafe.ErrNotRegular, filesafe.ErrNotDirectory, filesafe.ErrNotOwned,
	filesafe.ErrModeTooOpen, filesafe.ErrLeaseHeld, filesafe.ErrModeNotStored,
	filesafe.ErrParentNotSynced, filesafe.ErrAborted, filesafe.ErrFileBusy,
	filesafe.ErrModeUnsupported, filesafe.ErrNoCustody, filesafe.ErrCustodyUnsupported,
	context.Canceled, context.DeadlineExceeded, os.ErrDeadlineExceeded,
	io.EOF, io.ErrUnexpectedEOF,
	fs.ErrInvalid, fs.ErrPermission, fs.ErrExist, fs.ErrNotExist, fs.ErrClosed,
	errors.ErrUnsupported,
}

// Free is err projected. A syscall.Errno, one of common or keep and an
// error of a type this module defines are kept as themselves; one of
// asText as an error of its text alone, outside any chain. An *fs.PathError,
// *os.LinkError or *os.SyscallError stands for its cause; any other error
// for its parts, the sentinels its own Is matches then its causes
// projected: one stands alone, several join with ": ", none is ErrWithheld,
// as is a typed nil or a node whose foreign Is or Unwrap panics. A nil
// cause adds no part but spends a visit; a nil err is nil.
func Free(err error, keep, asText []error) error {
	if err == nil {
		return nil
	}
	p := projection{keep: append(slices.Clone(common), keep...), asText: asText, visits: maxVisits}
	return p.project(err, 0)
}

type projection struct {
	keep, asText []error
	visits       int
}

// project is err at depth projected. Every node it looks at spends a
// visit, one past maxDepth included.
func (p *projection) project(err error, depth int) error {
	if p.visits <= 0 {
		return ErrWithheld
	}
	p.visits--
	if depth >= maxDepth || isNil(err) {
		return ErrWithheld
	}
	return p.node(err, depth)
}

func (p *projection) node(err error, depth int) error {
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
	if owned(err) || slices.ContainsFunc(p.keep, same(err)) {
		return err
	}
	if i := slices.IndexFunc(p.asText, same(err)); i >= 0 {
		return text(p.asText[i].Error())
	}
	parts, ok := p.parts(err, depth)
	switch {
	case !ok || len(parts) == 0:
		return ErrWithheld
	case len(parts) == 1:
		return parts[0]
	}
	return parts
}

func (p *projection) cause(err error, depth int) error {
	if err == nil {
		p.visits--
		return ErrWithheld
	}
	return p.project(err, depth+1)
}

// parts are the sentinels err's own Is matches, then its causes projected
// while visits last, ErrWithheld standing for the rest; ok is false when
// a foreign Is or Unwrap of err panicked.
func (p *projection) parts(err error, depth int) (joined, bool) {
	parts, ok := p.matched(err)
	if !ok {
		return nil, false
	}
	causes, ok := children(err)
	if !ok {
		return nil, false
	}
	for _, c := range causes {
		switch {
		case p.visits <= 0:
			return parts.add(ErrWithheld), true
		case c == nil:
			p.visits--
		default:
			parts = parts.add(p.project(c, depth+1))
		}
	}
	return parts, true
}

// matched are the sentinels err's own Is matches: keep's as themselves,
// asText's as their text; ok is false when Is panicked.
func (p *projection) matched(err error) (joined, bool) {
	m, ok := err.(interface{ Is(error) bool })
	if !ok {
		return nil, true
	}
	var parts joined
	for i, s := range slices.Concat(p.keep, p.asText) {
		hit, ok := call(func() bool { return m.Is(s) })
		switch {
		case !ok:
			return nil, false
		case hit && i < len(p.keep):
			parts = parts.add(s)
		case hit:
			parts = parts.add(text(s.Error()))
		}
	}
	return parts, true
}

// isNil reports whether err is a typed nil.
func isNil(err error) bool {
	switch v := reflect.ValueOf(err); v.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.UnsafePointer:
		return v.IsNil()
	}
	return false
}

// owned reports whether err's type is one this module defines.
func owned(err error) bool {
	t := reflect.TypeOf(err)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.PkgPath() == module || strings.HasPrefix(t.PkgPath(), module+"/")
}

// same is the test of an error identical to err. It compares only values
// of one type that can be compared, since == panics on any other.
func same(err error) func(error) bool {
	v := reflect.ValueOf(err)
	return func(s error) bool {
		w := reflect.ValueOf(s)
		return v.Type() == w.Type() && v.Comparable() && w.Comparable() && v.Equal(w)
	}
}

// children are err's causes; ok is false when its Unwrap panicked.
func children(err error) (causes []error, ok bool) {
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		return call(func() []error { return []error{u.Unwrap()} })
	case interface{ Unwrap() []error }:
		return call(u.Unwrap)
	}
	return nil, true
}

// call is f's answer, f being a foreign method; ok is false when f
// panicked, panic(nil) included, which recover alone cannot tell from no
// panic under GODEBUG=panicnil=1.
func call[T any](f func() T) (v T, ok bool) {
	defer func() {
		if !ok {
			_ = recover()
		}
	}()
	return f(), true
}

// text is a kept error's text, standing outside its chain.
type text string

func (t text) Error() string { return string(t) }

// joined is a projected error of several parts.
type joined []error

// add appends q unless j already holds an error identical to it, as a
// node and its cause both matching one sentinel do.
func (j joined) add(q error) joined {
	if slices.ContainsFunc(j, same(q)) {
		return j
	}
	return append(j, q)
}

func (j joined) Error() string {
	texts := make([]string, len(j))
	for i, q := range j {
		texts[i] = q.Error()
	}
	return strings.Join(texts, ": ")
}

func (j joined) Unwrap() []error { return slices.Clone(j) }
