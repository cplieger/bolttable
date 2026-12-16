package pathfree

import (
	"encoding/json"
	"errors"
	"fmt"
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

func (e *foreignNamed) Error() string        { return "open " + e.path + ": failed" }
func (e *foreignNamed) Is(target error) bool { return target == errKept }
func (e *foreignNamed) Unwrap() error        { return e.err }

// formatted renders its path through every fmt verb and offers a
// *fs.PathError to errors.As.
type formatted struct{ path string }

func (e formatted) Error() string                 { return "formatted" }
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

func (c *cyclic) Error() string { return "cyclic " + secret }
func (c *cyclic) Unwrap() error { return c }

// incomparable is an error of an incomparable type.
type incomparable []error

func (e incomparable) Error() string   { return "incomparable " + secret }
func (e incomparable) Unwrap() []error { return e }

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
		for _, c := range children(e) {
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
	} {
		t.Run(c.name, func(t *testing.T) {
			got := Free(c.err, sentinels, []error{errText})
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

func (e *ownError) Error() string { return "owned" }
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
	twice := Free(Free(errors.Join(syscall.EIO, syscall.EBADF), nil, nil), nil, nil)
	if twice.Error() != syscall.EIO.Error()+": "+syscall.EBADF.Error() {
		t.Errorf("Free of a projection = %q, want the projection unchanged", twice.Error())
	}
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
