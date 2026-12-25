// panic(nil) recovers as nil under this setting, which the projection
// must still withhold.
//
//go:debug panicnil=1
package pathfree

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"reflect"
	"strings"
	"syscall"
	"testing"
)

const secret = "/srv/s3cr3t-tenant/app.db"

var (
	errKept  = errors.New("pathfree test: kept")
	errOther = errors.New("pathfree test: " + secret + " not kept")
	errText  = errors.New("pathfree test: text only")
)

// foreignNamed is another package's error that names a path in its own
// text and fields and claims errKept through its own Is.
type foreignNamed struct {
	path string
	err  error
}

func (e *foreignNamed) Error() string      { return "open " + e.path + ": failed" }
func (*foreignNamed) Is(target error) bool { return target == errKept }
func (e *foreignNamed) Unwrap() error      { return e.err }

// formatted renders its path through every fmt verb and offers a
// *fs.PathError to errors.As.
type formatted struct{ path string }

func (formatted) Error() string                   { return "formatted" }
func (e formatted) Format(f fmt.State, verb rune) { fmt.Fprintf(f, "formatted %s", e.path) }
func (e formatted) As(target any) bool {
	if p, ok := target.(**fs.PathError); ok {
		*p = &fs.PathError{Op: "open", Path: e.path, Err: syscall.EIO}
		return true
	}
	return false
}

// cyclic unwraps to itself.
type cyclic struct{}

func (*cyclic) Error() string   { return "cyclic " + secret }
func (c *cyclic) Unwrap() error { return c }

// incomparable is an error of an incomparable type.
type incomparable []error

func (incomparable) Error() string     { return "incomparable " + secret }
func (e incomparable) Unwrap() []error { return e }

// unwrapPanics panics in its Unwrap, isPanics in its Is.
type (
	unwrapPanics struct{}
	isPanics     struct{}
)

func (unwrapPanics) Error() string    { return "unwrap " + secret }
func (unwrapPanics) Unwrap() error    { panic("unwrap " + secret) }
func (isPanics) Error() string        { return "is " + secret }
func (isPanics) Is(target error) bool { panic("is " + secret) }

// unwrapPanicsNil matches errKept, then panics with nil in its Unwrap.
type unwrapPanicsNil struct{}

// matchThenPanics matches errKept, then panics in its Is on errText, or in
// its Unwrap when unwrap is set.
type matchThenPanics struct{ unwrap bool }

func (matchThenPanics) Error() string { return "match then panic " + secret }
func (e matchThenPanics) Is(target error) bool {
	if target == errText && !e.unwrap {
		panic("is " + secret)
	}
	return target == errKept
}

func (e matchThenPanics) Unwrap() error {
	if e.unwrap {
		panic("unwrap " + secret)
	}
	return syscall.EIO
}

func (unwrapPanicsNil) Error() string        { return "unwrap nil " + secret }
func (unwrapPanicsNil) Unwrap() error        { panic(nil) }
func (unwrapPanicsNil) Is(target error) bool { return target == errKept }

// Errors of each nilable kind whose methods answer EIO on a nil receiver,
// which only the typed-nil check withholds.
type (
	nilMap   map[int]int
	nilSlice []int
	nilFunc  func()
	nilChan  chan int
)

func (nilMap) Error() string   { return "nil map " + secret }
func (nilMap) Unwrap() error   { return syscall.EIO }
func (nilSlice) Error() string { return "nil slice " + secret }
func (nilSlice) Unwrap() error { return syscall.EIO }
func (nilFunc) Error() string  { return "nil func " + secret }
func (nilFunc) Unwrap() error  { return syscall.EIO }
func (nilChan) Error() string  { return "nil chan " + secret }
func (nilChan) Unwrap() error  { return syscall.EIO }

// boxed is comparable by type but not when v holds a slice.
type boxed struct{ v any }

func (boxed) Error() string { return "boxed " + secret }

// foreign makes this package's test types foreign to Free.
func foreign(t *testing.T) {
	prev := module
	module = "example.com/none"
	t.Cleanup(func() { module = prev })
}

// assertNoSecret fails when any rendering of err, of a copy of it, or of
// any error errors.As can reach below it holds secret's directory.
func assertNoSecret(t *testing.T, err error) {
	t.Helper()
	var walk func(e error, depth int)
	walk = func(e error, depth int) {
		if e == nil || depth > 2*maxDepth {
			return
		}
		var cp any = e
		if v := reflect.ValueOf(e); v.Kind() == reflect.Pointer && !v.IsNil() {
			cp = v.Elem().Interface()
		}
		texts := []string{e.Error()}
		for _, verb := range []string{"%v", "%+v", "%#v", "%q"} {
			texts = append(texts, fmt.Sprintf(verb, e), fmt.Sprintf(verb, cp))
		}
		if b, mErr := json.Marshal(e); mErr == nil {
			texts = append(texts, string(b))
		}
		for _, s := range texts {
			if strings.Contains(s, "s3cr3t-tenant") {
				t.Errorf("%T renders %q", e, s)
			}
		}
		if pe, ok := errors.AsType[*fs.PathError](e); ok {
			t.Errorf("errors.As reaches a *fs.PathError naming %q", pe.Path)
		}
		causes, _ := children(e)
		for _, c := range causes {
			walk(c, depth+1)
		}
	}
	walk(err, 0)
}

func TestFreeKeepsNoForeignText(t *testing.T) {
	foreign(t)
	sentinels := []error{errKept}
	for _, c := range []struct {
		name string
		err  error
		text string
		is   []error
	}{
		{"plain foreign text", fmt.Errorf("read %s: bad header", secret), "cause withheld", nil},
		{"another spelling of the path", fmt.Errorf("open ../s3cr3t-tenant/./app.db: %w", syscall.ENOENT), syscall.ENOENT.Error(), []error{fs.ErrNotExist}},
		{"a path error", &fs.PathError{Op: "open", Path: secret, Err: syscall.EACCES}, syscall.EACCES.Error(), []error{fs.ErrPermission}},
		{"a link error", &os.LinkError{Op: "rename", Old: secret, New: secret + ".new", Err: syscall.EXDEV}, syscall.EXDEV.Error(), []error{syscall.EXDEV}},
		{"a syscall error", os.NewSyscallError("fsync "+secret, syscall.EIO), syscall.EIO.Error(), []error{syscall.EIO}},
		{"a foreign type whose own Is matches a sentinel", &foreignNamed{path: secret, err: syscall.EIO}, "pathfree test: kept: " + syscall.EIO.Error(), []error{errKept, syscall.EIO}},
		{"a kept sentinel under foreign text", fmt.Errorf("at %s: %w", secret, errKept), "pathfree test: kept", []error{errKept}},
		{"a sentinel not kept", fmt.Errorf("x: %w", errOther), "cause withheld", nil},
		{"custom formatting and As", fmt.Errorf("w: %w", formatted{path: secret}), "cause withheld", nil},
		{"joined errnos", errors.Join(&fs.PathError{Op: "read", Path: secret, Err: syscall.EIO}, &fs.PathError{Op: "close", Path: secret, Err: syscall.EBADF}), syscall.EIO.Error() + ": " + syscall.EBADF.Error(), []error{syscall.EIO, syscall.EBADF}},
		{"a cycle", &cyclic{}, "cause withheld", nil},
		{"an incomparable type", incomparable{&fs.PathError{Op: "read", Path: secret, Err: syscall.EIO}}, syscall.EIO.Error(), []error{syscall.EIO}},
		{"a path error with no cause", &fs.PathError{Op: "open", Path: secret}, "cause withheld", []error{ErrWithheld}},
		{"a nil path error", fmt.Errorf("w: %w", (*fs.PathError)(nil)), "cause withheld", []error{ErrWithheld}},
		{"a sentinel kept as text", fmt.Errorf("at %s: %w", secret, errText), errText.Error(), nil},
		{"a text sentinel beside an errno", errors.Join(errText, &fs.PathError{Op: "write", Path: secret, Err: syscall.ENOSPC}), errText.Error() + ": " + syscall.ENOSPC.Error(), []error{syscall.ENOSPC}},
		{"a short read", &fs.PathError{Op: "read", Path: secret, Err: io.EOF}, io.EOF.Error(), []error{io.EOF}},
		{"a read cut short", fmt.Errorf("read %s: %w", secret, io.ErrUnexpectedEOF), io.ErrUnexpectedEOF.Error(), []error{io.ErrUnexpectedEOF}},
		{"an Unwrap that panics", errors.Join(syscall.EIO, unwrapPanics{}), syscall.EIO.Error() + ": cause withheld", []error{syscall.EIO, ErrWithheld}},
		{"an Is that panics", errors.Join(isPanics{}, syscall.EIO), "cause withheld: " + syscall.EIO.Error(), []error{syscall.EIO, ErrWithheld}},
		{"an Unwrap that panics with nil", errors.Join(syscall.EIO, unwrapPanicsNil{}), syscall.EIO.Error() + ": cause withheld", []error{syscall.EIO, ErrWithheld}},
		{"an Is that panics after a match", matchThenPanics{}, "cause withheld", []error{ErrWithheld}},
		{"an Unwrap that panics after a match", matchThenPanics{unwrap: true}, "cause withheld", []error{ErrWithheld}},
		{"a nil map", fmt.Errorf("w: %w", nilMap(nil)), "cause withheld", []error{ErrWithheld}},
		{"a nil slice", fmt.Errorf("w: %w", nilSlice(nil)), "cause withheld", []error{ErrWithheld}},
		{"a nil func", fmt.Errorf("w: %w", nilFunc(nil)), "cause withheld", []error{ErrWithheld}},
		{"a nil chan", fmt.Errorf("w: %w", nilChan(nil)), "cause withheld", []error{ErrWithheld}},
		{"a nil cause beside an errno", incomparable{nil, syscall.EIO}, syscall.EIO.Error(), []error{syscall.EIO}},
		{"a value that cannot be compared", boxed{v: []int{1}}, "cause withheld", []error{ErrWithheld}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := Free(c.err, append(sentinels, boxed{v: []int{2}}), []error{errText})
			if errors.Is(got, errText) {
				t.Errorf("Free(%q) = %v, want errText outside the chain", c.err.Error(), got)
			}
			if got.Error() != c.text {
				t.Errorf("Free(%q).Error() = %q, want %q", c.err.Error(), got.Error(), c.text)
			}
			for _, want := range c.is {
				if !errors.Is(got, want) {
					t.Errorf("Free(%q) = %v, want it to match %v", c.err.Error(), got, want)
				}
			}
			assertNoSecret(t, got)
		})
	}
}

// ownError is an error type of this module, kept whole.
type ownError struct{ err error }

func (*ownError) Error() string   { return "owned" }
func (e *ownError) Unwrap() error { return e.err }

func TestFreeKeepsTheModulesOwnErrors(t *testing.T) {
	o := &ownError{err: syscall.EIO}
	got := Free(fmt.Errorf("at %s: %w", secret, o), nil, nil)
	if oe, ok := errors.AsType[*ownError](got); !ok || oe != o {
		t.Errorf("Free = %#v, want the module's own error itself", got)
	}
	var errno syscall.Errno
	if !errors.As(Free(fmt.Errorf("at %s: %w", secret, syscall.ENOSPC), nil, nil), &errno) || errno != syscall.ENOSPC {
		t.Errorf("errors.As reaches errno %v, want ENOSPC", errno)
	}
	if got := Free(fmt.Errorf("w: %w", (*ownError)(nil)), nil, nil); got != ErrWithheld {
		t.Errorf("Free of a nil error of the module's own = %#v, want ErrWithheld", got)
	}
	twice := Free(Free(errors.Join(syscall.EIO, syscall.EBADF), nil, nil), nil, nil)
	if twice.Error() != syscall.EIO.Error()+": "+syscall.EBADF.Error() {
		t.Errorf("Free of a projection = %q, want the projection unchanged", twice.Error())
	}
	u, ok := twice.(interface{ Unwrap() []error })
	if !ok {
		t.Fatalf("Free of two errnos = %T, want a join", twice)
	}
	u.Unwrap()[0] = errOther
	if twice.Error() != syscall.EIO.Error()+": "+syscall.EBADF.Error() {
		t.Errorf("after a change to Unwrap's slice, the projection reads %q", twice.Error())
	}
}

func TestSameComparesOnlyComparableValues(t *testing.T) {
	if same(boxed{v: []int{1}})(boxed{v: []int{1}}) {
		t.Error("same reports two values holding slices identical")
	}
	if !same(boxed{v: 1})(boxed{v: 1}) {
		t.Error("same reports two equal comparable values different")
	}
}

func TestFreeCountsEveryNodeItLooksAt(t *testing.T) {
	foreign(t)
	deep := make(incomparable, 4*maxVisits)
	for i := range deep {
		deep[i] = syscall.EIO
	}
	var past error = deep
	for range maxDepth - 2 {
		past = fmt.Errorf("w: %w", past)
	}
	nils := make(incomparable, 2*maxVisits)
	for name, err := range map[string]error{
		"children past maxDepth": errors.Join(past, syscall.ENOSPC),
		"nil children":           errors.Join(nils, syscall.ENOSPC),
	} {
		t.Run(name, func(t *testing.T) {
			got := Free(err, nil, nil)
			if errors.Is(got, syscall.ENOSPC) || !errors.Is(got, ErrWithheld) {
				t.Errorf("Free = %v, want the visits spent before the ENOSPC sibling", got)
			}
		})
	}
}

// TestFreeLimitsAreExact checks each bound from both sides: the root and
// one node per nil cause spend the visits, an OS wrapper's cause spends
// one more, and a cause at depth maxDepth is the first past the depth
// bound.
func TestFreeLimitsAreExact(t *testing.T) {
	foreign(t)
	// The specified limits, written out so a change of either constant fails.
	const maxDepth, maxVisits = 16, 64
	nilsThen := func(n int) incomparable {
		return append(make(incomparable, n), syscall.ENOSPC)
	}
	wrapped := func(n int) error {
		var err error = syscall.EIO
		for range n {
			err = fmt.Errorf("w: %w", err)
		}
		return err
	}
	for _, c := range []struct {
		name string
		err  error
		want error
		kept bool
	}{
		{"the last visit", nilsThen(maxVisits - 2), syscall.ENOSPC, true},
		{"one visit past", nilsThen(maxVisits - 1), syscall.ENOSPC, false},
		{"a wrapper's cause past the last visit", append(make(incomparable, maxVisits-2), &fs.PathError{Op: "read", Path: secret, Err: syscall.EIO}), syscall.EIO, false},
		{"the deepest cause", wrapped(maxDepth - 1), syscall.EIO, true},
		{"one level past", wrapped(maxDepth), syscall.EIO, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := Free(c.err, nil, nil)
			if errors.Is(got, c.want) != c.kept || errors.Is(got, ErrWithheld) == c.kept {
				t.Errorf("Free = %v, want %v kept %v", got, c.want, c.kept)
			}
		})
	}
	t.Run("a nil cause past the last visit", func(t *testing.T) {
		got := Free(append(nilsThen(maxVisits-2), nil), nil, nil)
		if !errors.Is(got, syscall.ENOSPC) || !errors.Is(got, ErrWithheld) {
			t.Errorf("Free = %v, want ENOSPC kept and ErrWithheld past the visits", got)
		}
	})
}

func TestFreeIsBounded(t *testing.T) {
	foreign(t)
	wide := make(incomparable, 4*maxVisits)
	for i := range wide {
		wide[i] = &fs.PathError{Op: "read", Path: secret, Err: syscall.EIO}
	}
	shared := error(syscall.EIO)
	for range maxDepth - 4 {
		shared = errors.Join(shared, shared)
	}
	for name, err := range map[string]error{"wide": wide, "shared": shared} {
		t.Run(name, func(t *testing.T) {
			got := Free(err, nil, nil)
			if !errors.Is(got, syscall.EIO) || !errors.Is(got, ErrWithheld) {
				t.Errorf("Free = %v, want it to keep EIO and to withhold past its bounds", got)
			}
			assertNoSecret(t, got)
		})
	}
}

// A node whose Unwrap panics with nil after it matched a kept sentinel is
// withheld whole, the match dropped, with or without GODEBUG=panicnil=1.
func TestFreeDropsAMatchWhoseUnwrapPanicsNil(t *testing.T) {
	foreign(t)
	for _, godebug := range []string{"panicnil=0", "panicnil=1"} {
		t.Run(godebug, func(t *testing.T) {
			t.Setenv("GODEBUG", godebug)
			got := Free(errors.Join(syscall.EIO, unwrapPanicsNil{}), []error{errKept}, nil)
			if errors.Is(got, errKept) || !errors.Is(got, syscall.EIO) || !errors.Is(got, ErrWithheld) {
				t.Errorf("Free = %v, want EIO and ErrWithheld, errKept dropped", got)
			}
		})
	}
}

func TestFreeKeepsEveryCommonSentinel(t *testing.T) {
	for _, s := range common {
		if got := Free(fmt.Errorf("open %s: %w", secret, s), nil, nil); !errors.Is(got, s) {
			t.Errorf("Free(%v) = %v, which does not match it", s, got)
		}
	}
}
