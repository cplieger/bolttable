package bolttable_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// callbackErrorCase is one arm of TestCallbackErrorWrapsAndRecovers: run
// makes the library call a declared function that fails, and answers the
// call's error with what it expects of it. A unit that calls a kind of
// declared function appends its arms from its own test file's init
// function.
type callbackErrorCase struct {
	run  func(t *testing.T) (want callbackWant, err error)
	name string
}

// callbackWant is what a *CallbackError must hold.
type callbackWant struct {
	cause     error  // errors.Is must reach it; nil for a panic
	value     any    // the *PanicError's Value; nil for a returned error
	firstLine string // the function Trace's first line starts with
	kind      bolttable.CallbackKind
	name      string // the declaration's qualified name
	key       string // the key's fingerprint
}

var callbackErrorCases []callbackErrorCase

func TestCallbackErrorWrapsAndRecovers(t *testing.T) {
	for _, c := range callbackErrorCases {
		t.Run(c.name, func(t *testing.T) {
			want, err := c.run(t)
			ce, ok := errors.AsType[*bolttable.CallbackError](err)
			if !ok {
				t.Fatalf("%v, want a *CallbackError", err)
			}
			if ce.Kind != want.kind || ce.Name != want.name || ce.Key != want.key {
				t.Errorf("CallbackError{%s %s %s}, want {%s %s %s}", ce.Kind, ce.Name, ce.Key, want.kind, want.name, want.key)
			}
			msg := ce.Error()
			for _, part := range []string{string(want.kind), want.name, want.key} {
				if !strings.Contains(msg, part) {
					t.Errorf("Error() %q does not name %q", msg, part)
				}
			}
			if strings.Contains(msg, "panic at") || strings.Contains(msg, ".go:") {
				t.Errorf("Error() %q names a panic site", msg)
			}
			if want.cause != nil {
				if !errors.Is(err, want.cause) {
					t.Errorf("errors.Is does not reach the function's error through %v", err)
				}
				return
			}
			pe, ok := errors.AsType[*bolttable.PanicError](err)
			if !ok {
				t.Fatalf("%v holds no *PanicError", err)
			}
			first, _, _ := strings.Cut(pe.Trace, "\n")
			if !strings.HasPrefix(first, want.firstLine+" ") {
				t.Errorf("Trace starts %q, want the function %s", first, want.firstLine)
			}
			if pe.Error() != "panic at "+first {
				t.Errorf("PanicError.Error() = %q, want %q", pe.Error(), "panic at "+first)
			}
			if len(pe.Stack) == 0 {
				t.Error("the PanicError holds no stack")
			}
			if want.value != nil && !errors.Is(asError(pe.Value), asError(want.value)) && pe.Value != want.value {
				t.Errorf("Value = %v, want %v", pe.Value, want.value)
			}
		})
	}
}

// asError answers v when it is an error, else nil.
func asError(v any) error {
	err, _ := v.(error)
	return err
}
