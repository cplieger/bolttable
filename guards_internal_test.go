package bolttable

import (
	"errors"
	"log/slog"
	"os"
	"testing"

	"go.etcd.io/bbolt"
)

// TestHandOffGivesTheDeliveryOnce: the commit step's prepared delivery
// goes to one owner, so a second hand-off answers none.
func TestHandOffGivesTheDeliveryOnce(t *testing.T) {
	d := &delivery{}
	p := &physical{out: d}
	if got := p.handOff(); got != d {
		t.Fatalf("the first handOff = %p, want the prepared delivery %p", got, d)
	}
	if got := p.handOff(); got != nil {
		t.Errorf("the second handOff = %p, want nil: the delivery was given out twice", got)
	}
	if got := (*physical)(nil).handOff(); got != nil {
		t.Errorf("handOff of no transaction = %p, want nil", got)
	}
}

// TestGuardsAnswerPanicNil runs each recover guard over a call that panics
// with nil under GODEBUG=panicnil=1, where recover answers nil as it does
// for no panic: each must answer its failure or pass the panic on, never
// answer its zero result.
func TestGuardsAnswerPanicNil(t *testing.T) {
	t.Setenv("GODEBUG", "panicnil=1")
	tb := &tableDef{ns: &Namespace{name: "ns"}, name: "t"}
	fp := func() string { return "k" }
	errPanicked := errors.New("the panic went on")
	for _, c := range []struct {
		name string
		run  func(t *testing.T) error
		want error
	}{
		{"commit", func(*testing.T) error {
			var st commitState
			ended := false
			_, err := commitEngine(nil, func(func() error) error { panic(nil) }, &st, &ended)
			return err
		}, nil},
		{"read", func(*testing.T) error {
			_, err := guardRead(func() (int, error) { panic(nil) })
			return err
		}, ErrInvalidFile},
		{"mutation, whose panic goes on", func(*testing.T) (err error) {
			returned := false
			defer func() {
				if !returned {
					_ = recover()
					err = errPanicked
				}
			}()
			err = guardFault("mutation", func() error { panic(nil) })
			returned = true
			return err
		}, errPanicked},
		{"rollback", func(*testing.T) error {
			prev := rollbackHook
			rollbackHook = func(func() error) error { panic(nil) }
			defer func() { rollbackHook = prev }()
			if pe := rollbackEngine(nil, func(*PanicError, bool) {}); pe != nil {
				return pe
			}
			return nil
		}, nil},
		{"engine open", func(t *testing.T) error {
			prev := engineOpen
			engineOpen = func(string, os.FileMode, *bbolt.Options) (*bbolt.DB, error) { panic(nil) }
			defer func() { engineOpen = prev }()
			f, err := os.CreateTemp(t.TempDir(), "x.db")
			if err != nil {
				t.Fatal(err)
			}
			_, err = startEngine(f, true, slog.New(slog.DiscardHandler))
			return err
		}, ErrInvalidFile},
		{"create init", func(*testing.T) error { return runInit(func(*Tx) error { panic(nil) }, nil) }, ErrCallback},
		{"index function", func(*testing.T) error {
			ix := &indexDef{table: tb, name: "i", fn: func(any, any) ([]Entry, error) { panic(nil) }}
			_, err := ix.call(nil, nil)
			return err
		}, nil},
		{"counter function", func(*testing.T) error {
			c := &counterDef{table: tb, name: "c", fn: func(any, any) (int64, error) { panic(nil) }}
			_, err := c.weightOf(nil, nil, fp)
			return err
		}, ErrCallback},
		{"cascade prefix", func(*testing.T) error {
			cs := &cascadeDef{parent: tb, name: "c", prefix: func(any) []byte { panic(nil) }}
			_, err := cs.prefixOf(nil, fp)
			return err
		}, ErrCallback},
		{"cascade owner", func(*testing.T) error {
			cs := &cascadeDef{parent: tb, name: "c", ownerKey: func(any) (any, bool, error) { panic(nil) }}
			_, _, err := cs.ownerOf(nil, nil)
			return err
		}, ErrCallback},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := c.run(t)
			if err == nil || c.want != nil && !errors.Is(err, c.want) {
				t.Errorf("err = %v, want a failure matching %v", err, c.want)
			}
		})
	}
}
