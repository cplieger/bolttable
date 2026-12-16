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

// common are the sentinels Free keeps for every caller: filesafe's, the
// context's, io's, io/fs's and errors.ErrUnsupported.
var common = []error{
	filesafe.ErrEmptyPath, filesafe.ErrUnsafePath, filesafe.ErrInvalidArgument,
	filesafe.ErrFileTooLarge, filesafe.ErrSymlinkTarget, filesafe.ErrRaced,
	filesafe.ErrNotRegular, filesafe.ErrNotDirectory, filesafe.ErrNotOwned,
	filesafe.ErrModeTooOpen, filesafe.ErrLeaseHeld, filesafe.ErrModeNotStored,
	filesafe.ErrParentNotSynced, filesafe.ErrAborted, filesafe.ErrFileBusy,
	filesafe.ErrModeUnsupported,
	context.Canceled, context.DeadlineExceeded, os.ErrDeadlineExceeded,
	io.EOF, io.ErrUnexpectedEOF,
	fs.ErrInvalid, fs.ErrPermission, fs.ErrExist, fs.ErrNotExist, fs.ErrClosed,
	errors.ErrUnsupported,
}

// Free is err projected. A syscall.Errno, one of common or keep and an
// error of a type this module defines are kept as themselves; one of
// asText is kept as an error of its text alone, outside any chain. An
// *fs.PathError, *os.LinkError or *os.SyscallError stands for its cause.
// Any other error stands for its parts: the sentinels its own Is matches,
// then its causes projected. One part stands alone; several join under an
// error whose text is theirs joined by ": "; none is ErrWithheld. A nil
// err is nil.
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
// visit, one past maxDepth included. A nil value of any type, and a node
// whose foreign method panics, are withheld.
func (p *projection) project(err error, depth int) (q error) {
	if p.visits <= 0 {
		return ErrWithheld
	}
	p.visits--
	if depth >= maxDepth || isNil(err) {
		return ErrWithheld
	}
	q = ErrWithheld // stands when node panics, panic(nil) included
	defer func() { _ = recover() }()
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
	parts := p.parts(err, depth)
	switch len(parts) {
	case 0:
		return ErrWithheld
	case 1:
		return parts[0]
	}
	return parts
}

func (p *projection) cause(err error, depth int) error {
	if err == nil {
		return ErrWithheld
	}
	return p.project(err, depth+1)
}

// parts are the sentinels err's own Is matches, then its causes projected
// while visits last; the first cause past them is ErrWithheld.
func (p *projection) parts(err error, depth int) joined {
	parts := p.matched(err)
	for _, c := range children(err) {
		switch {
		case p.visits <= 0:
			return parts.add(ErrWithheld)
		case c == nil:
			p.visits--
		default:
			parts = parts.add(p.project(c, depth+1))
		}
	}
	return parts
}

// matched are the sentinels err's own Is matches: keep's as themselves,
// asText's as their text.
func (p *projection) matched(err error) joined {
	m, ok := err.(interface{ Is(error) bool })
	if !ok {
		return nil
	}
	var parts joined
	for _, s := range p.keep {
		if m.Is(s) {
			parts = parts.add(s)
		}
	}
	for _, s := range p.asText {
		if m.Is(s) {
			parts = parts.add(text(s.Error()))
		}
	}
	return parts
}

// isNil reports whether err holds a nil of a kind that has one, whose
// methods may use it.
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

func children(err error) []error {
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		return []error{u.Unwrap()}
	case interface{ Unwrap() []error }:
		return u.Unwrap()
	}
	return nil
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
