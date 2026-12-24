package bolttable_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// TestCallbackErrorNamesTheFunction fails each kind of declared function:
// the write answers a *CallbackError that names the declaration and the row,
// reaches the function's own error or panic, and leaves the row as it was.
func TestCallbackErrorNamesTheFunction(t *testing.T) {
	appErr := errors.New("app refuses")
	refuse := func() error { return fmt.Errorf("wrapped: %w", appErr) }
	boom := func() error { panic("boom") }
	for _, c := range []struct {
		name, kind, decl string
		fail             func() error
		define           func(ns *bolttable.Namespace, users *bolttable.Table[uint64, user], fail func() error)
	}{
		{"an index that refuses", bolttable.CallbackIndex, "app.users.x", refuse, defineFailingIndex(t)},
		{"an index that panics", bolttable.CallbackIndex, "app.users.x", boom, defineFailingIndex(t)},
		{"a counter that refuses", bolttable.CallbackCounter, "app.users.x", refuse, defineFailingCounter(t)},
		{"a counter that panics", bolttable.CallbackCounter, "app.users.x", boom, defineFailingCounter(t)},
		{"a prefix cascade that panics", bolttable.CallbackPrefix, "app.items", boom, func(ns *bolttable.Namespace, users *bolttable.Table[uint64, user], fail func() error) {
			noErr(t, bolttable.DefineCascadePrefix(users, weightedTable(t, ns, "items", bolttable.BytesKey{}), "items", failingPrefix(fail)))
		}},
		{"an index cascade that panics", bolttable.CallbackPrefix, "app.items", boom, func(ns *bolttable.Namespace, users *bolttable.Table[uint64, user], fail func() error) {
			byOwner := defineIndex(t, weightedTable(t, ns, "items", bolttable.BytesKey{}), "by_owner", false, func(k []byte, _ *weighted) ([]bolttable.Entry, error) {
				return []bolttable.Entry{{Key: k[:8]}}, nil
			})
			noErr(t, bolttable.DefineCascadeIndex(users, byOwner, "items", failingPrefix(fail)))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			failing := false
			var users *bolttable.Table[uint64, user]
			db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
				users = usersTable(t, ns)
				c.define(ns, users, func() error {
					if failing {
						return c.fail()
					}
					return nil
				})
			})
			mustPutIn(t, db, users, 7, user{Name: "n"})
			failing = true
			err := update(t, db, func(tx *bolttable.Tx) error { _, err := users.Delete(tx, 7); return err })
			fp := fingerprintIn(t, db, u64(7))
			ce, ok := errors.AsType[*bolttable.CallbackError](err)
			if !ok || ce.Kind != c.kind || ce.Name != c.decl || ce.Key != fp {
				t.Fatalf("Delete = %#v, want a *CallbackError of kind %s naming %s and key %s", err, c.kind, c.decl, fp)
			}
			if pe, panicked := errors.AsType[*bolttable.PanicError](err); errors.Is(err, appErr) == panicked || panicked && pe.Value != "boom" {
				t.Errorf("%v reaches neither the function's error nor its panic", err)
			}
			if msg := ce.Error(); !strings.Contains(msg, c.decl) || !strings.Contains(msg, fp) || strings.Contains(msg, "refuses") || strings.Contains(msg, "panic at") {
				t.Errorf("Error() %q, want the declaration and the key, and nothing of the function's", msg)
			}
			if _, ok := storedRow(t, db, users, u64(7)); !ok {
				t.Error("the refused Delete removed the row")
			}
		})
	}
}

func defineFailingIndex(t *testing.T) func(*bolttable.Namespace, *bolttable.Table[uint64, user], func() error) {
	return func(_ *bolttable.Namespace, users *bolttable.Table[uint64, user], fail func() error) {
		defineIndex(t, users, "x", false, func(uint64, *user) ([]bolttable.Entry, error) { return nil, fail() })
	}
}

func defineFailingCounter(t *testing.T) func(*bolttable.Namespace, *bolttable.Table[uint64, user], func() error) {
	return func(_ *bolttable.Namespace, users *bolttable.Table[uint64, user], fail func() error) {
		defineCounter(t, users, "x", func(uint64, *user) (int64, error) { return 1, fail() })
	}
}

func failingPrefix(fail func() error) func(uint64) []byte {
	return func(k uint64) []byte { _ = fail(); return u64(k) }
}
