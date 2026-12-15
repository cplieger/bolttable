package boltwire

import (
	"errors"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// keyedPrefix is the records table's prefix in the tests' schemas.
const keyedPrefix = 9

func TestDeclareKeyed(t *testing.T) {
	t.Run("declares", func(t *testing.T) {
		s := bolttable.Must(bolttable.NewSchema("keyedtest"))
		if _, err := DeclareKeyed(s, KeyedOptions{Prefix: keyedPrefix}); err != nil {
			t.Fatalf("DeclareKeyed: %v", err)
		}
		if err := s.Seal(); err != nil {
			t.Fatalf("Seal: %v", err)
		}
		want := bolttable.TableInfo{ID: "boltwire.keyed", Name: "keyed", Namespace: "boltwire", Prefix: keyedPrefix, Silent: true}
		if got := s.Tables(); len(got) != 1 || got[0] != want {
			t.Errorf("Tables() = %+v, want [%+v]", got, want)
		}
	})
	t.Run("twice", func(t *testing.T) {
		s := bolttable.Must(bolttable.NewSchema("keyedtest"))
		if _, err := DeclareKeyed(s, KeyedOptions{Prefix: keyedPrefix}); err != nil {
			t.Fatalf("DeclareKeyed: %v", err)
		}
		if _, err := DeclareKeyed(s, KeyedOptions{Prefix: keyedPrefix + 1}); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("second DeclareKeyed = %v, want ErrMisuse", err)
		}
	})
	t.Run("prefix-taken", func(t *testing.T) {
		s := bolttable.Must(bolttable.NewSchema("keyedtest"))
		ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
		bolttable.Must(bolttable.DefineTable(ns, keyedPrefix, "items", bolttable.StringKey{},
			bolttable.JSON[string](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.items"}))
		if _, err := DeclareKeyed(s, KeyedOptions{Prefix: keyedPrefix}); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("DeclareKeyed on a taken prefix = %v, want ErrMisuse", err)
		}
	})
	t.Run("sealed", func(t *testing.T) {
		s := bolttable.Must(bolttable.NewSchema("keyedtest"))
		if err := s.Seal(); err != nil {
			t.Fatalf("Seal: %v", err)
		}
		if _, err := DeclareKeyed(s, KeyedOptions{Prefix: keyedPrefix}); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("DeclareKeyed on a sealed schema = %v, want ErrMisuse", err)
		}
	})
}
