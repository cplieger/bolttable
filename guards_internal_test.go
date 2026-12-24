package bolttable

import (
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"

	"go.etcd.io/bbolt"
)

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
			_, err := guardCommit(func() error { panic(nil) })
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
			if pe := rollbackEngine(nil); pe != nil {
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
		{"index function", func(*testing.T) error {
			ix := &indexDef{table: tb, name: "i", fn: func(any, any) ([]Entry, error) { panic(nil) }}
			_, err := ix.call(nil, nil)
			return err
		}, nil},
		{"counter function", func(*testing.T) error {
			c := &counterDef{table: tb, name: "c", fn: func(any, any) (int64, error) { panic(nil) }}
			_, err := c.weightOf(nil, nil, fp)
			return err
		}, errCallback},
		{"cascade prefix", func(*testing.T) error {
			cs := &cascadeDef{parent: tb, name: "c", prefix: func(any) []byte { panic(nil) }}
			_, err := cs.prefixOf(nil, fp)
			return err
		}, errCallback},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := c.run(t)
			if err == nil || c.want != nil && !errors.Is(err, c.want) {
				t.Errorf("err = %v, want a failure matching %v", err, c.want)
			}
		})
	}
}

// TestLogEventsAreTheTable: an event without a row of its own would log an
// empty line.
func TestLogEventsAreTheTable(t *testing.T) {
	seen := map[string]bool{}
	for i, e := range logEvents {
		if !strings.HasPrefix(e.name, "bolttable.") || seen[e.name] {
			t.Errorf("event %d is named %q, want a name of its own beginning with bolttable.", i, e.name)
		}
		seen[e.name] = true
	}
}
