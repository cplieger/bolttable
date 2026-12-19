package boltwire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	"github.com/cplieger/go/errcode"
	"github.com/cplieger/go/httpserver/v3"
	"github.com/cplieger/go/httpwire"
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

// keyedClock is a test's settable clock, read by the store's op.
type keyedClock struct{ now time.Time }

func (c *keyedClock) op() bolttable.Op { return bolttable.Op{Now: c.now} }

// keyedStart is the tests' first clock reading, a whole millisecond.
var keyedStart = time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)

// newKeyedStore opens a store of a schema holding only the Keyed records
// store, under o, and binds it to clock.
func newKeyedStore(t *testing.T, o bolttable.Options, clock *keyedClock) (*Keyed, *KeyedStore, *bolttabletest.Store) {
	t.Helper()
	s := bolttable.Must(bolttable.NewSchema("keyedtest"))
	k, err := DeclareKeyed(s, KeyedOptions{Prefix: keyedPrefix})
	if err != nil {
		t.Fatalf("DeclareKeyed: %v", err)
	}
	o.Name = "app"
	st := bolttabletest.NewStore(t, s, o, nil)
	return k, k.Store(st.Live, clock.op), st
}

// keptAt is a kept answer for key n, expiring at expires.
func keptAt(n int, expires time.Time) httpwire.KeptAnswer {
	return httpwire.KeptAnswer{Expires: expires, Status: http.StatusCreated, Body: []byte(fmt.Sprintf(`{"n":%d}`, n))}
}

func keyN(n int) httpwire.IdempotencyKey {
	return httpwire.IdempotencyKey{Row: "items.add", Key: fmt.Sprintf("key-%02d-aaaaaaaaaaaaaaaaaaaa", n)}
}

// recordCount is how many records the table holds, due or not.
func recordCount(t *testing.T, k *Keyed, live *bolttable.Live) int {
	t.Helper()
	n := 0
	err := live.View(t.Context(), func(r *bolttable.ReadTx) error {
		return k.records.Scan(r, bolttable.Range{}, func([]byte, *keptRecord) (bool, error) {
			n++
			return true, nil
		})
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return n
}

// TestKeyedInsertDeletesDueRecords holds one insert to 16 deletes of due
// records, and a lookup to answering a due record not yet deleted as
// absent.
func TestKeyedInsertDeletesDueRecords(t *testing.T) {
	clock := &keyedClock{now: keyedStart}
	k, store, st := newKeyedStore(t, bolttable.Options{}, clock)
	ctx := t.Context()
	for n := range 20 {
		if _, ok, err := store.Confirm(ctx, keyN(n), keptAt(n, keyedStart.Add(time.Minute)), true); err != nil || !ok {
			t.Fatalf("Confirm %d = %t, %v; want inserted", n, ok, err)
		}
	}
	clock.now = keyedStart.Add(time.Minute)
	if _, ok, err := store.Load(ctx, keyN(0)); err != nil || ok {
		t.Fatalf("Load of a due record = %t, %v; want absent", ok, err)
	}
	if _, ok, err := store.Confirm(ctx, keyN(20), keptAt(20, clock.now.Add(time.Minute)), true); err != nil || !ok {
		t.Fatalf("Confirm 20 = %t, %v; want inserted", ok, err)
	}
	if got := recordCount(t, k, st.Live); got != 20-16+1 {
		t.Fatalf("records after one insert = %d, want %d", got, 20-16+1)
	}
	var absent int
	for n := range 20 {
		_, ok, err := store.Load(ctx, keyN(n))
		if err != nil {
			t.Fatalf("Load %d: %v", n, err)
		}
		if !ok {
			absent++
		}
	}
	if absent != 20 {
		t.Errorf("due records answered present: %d of 20", 20-absent)
	}
	if _, ok, err := store.Load(ctx, keyN(20)); err != nil || !ok {
		t.Errorf("Load of the standing record = %t, %v; want found", ok, err)
	}
}

func TestKeyedStore(t *testing.T) {
	full := httpwire.KeptAnswer{
		Expires: keyedStart.Add(time.Hour), ContentType: "application/json", ETag: `"v1"`, Location: "/api/items/7",
		Code: "conflict", RunID: "run-1", Body: []byte(`{"code":"conflict"}`), RetryAfter: 3 * time.Second,
		Status: http.StatusConflict, Fingerprint: [32]byte{1, 2, 3}, Credential: [32]byte{4, 5, 6},
	}
	t.Run("round trip", func(t *testing.T) {
		clock := &keyedClock{now: keyedStart}
		_, store, _ := newKeyedStore(t, bolttable.Options{}, clock)
		got, ok, err := store.Confirm(t.Context(), keyN(1), full, true)
		if err != nil || !ok {
			t.Fatalf("Confirm = %t, %v; want inserted", ok, err)
		}
		checkKept(t, "Confirm", got, &full)
		got, ok, err = store.Load(t.Context(), keyN(1))
		if err != nil || !ok {
			t.Fatalf("Load = %t, %v; want found", ok, err)
		}
		checkKept(t, "Load", got, &full)
		got.Body[0] = 'x'
		if again, _, _ := store.Load(t.Context(), keyN(1)); !bytes.Equal(again.Body, full.Body) {
			t.Error("an edit of one Load's body reached the next")
		}
	})
	t.Run("confirm", func(t *testing.T) {
		clock := &keyedClock{now: keyedStart}
		k, store, st := newKeyedStore(t, bolttable.Options{}, clock)
		if _, ok, err := store.Confirm(t.Context(), keyN(1), full, false); err != nil || ok {
			t.Fatalf("Confirm without insert = %t, %v; want not found", ok, err)
		}
		if n := recordCount(t, k, st.Live); n != 0 {
			t.Fatalf("Confirm without insert wrote %d records", n)
		}
		if _, _, err := store.Confirm(t.Context(), keyN(1), full, true); err != nil {
			t.Fatalf("Confirm: %v", err)
		}
		other := keptAt(2, keyedStart.Add(time.Hour))
		for _, insert := range []bool{false, true} {
			got, ok, err := store.Confirm(t.Context(), keyN(1), other, insert)
			if err != nil || !ok {
				t.Fatalf("Confirm(insert %t) over a standing record = %t, %v; want found", insert, ok, err)
			}
			checkKept(t, "Confirm over a standing record", got, &full)
		}
	})
	t.Run("expires", func(t *testing.T) {
		clock := &keyedClock{now: keyedStart}
		_, store, _ := newKeyedStore(t, bolttable.Options{}, clock)
		if _, _, err := store.Confirm(t.Context(), keyN(1), full, true); err != nil {
			t.Fatalf("Confirm: %v", err)
		}
		clock.now = full.Expires.Add(-time.Millisecond)
		if _, ok, _ := store.Load(t.Context(), keyN(1)); !ok {
			t.Error("Load a millisecond before Expires answers absent")
		}
		clock.now = full.Expires
		if _, ok, _ := store.Load(t.Context(), keyN(1)); ok {
			t.Error("Load at Expires answers the record")
		}
		if _, ok, _ := store.Confirm(t.Context(), keyN(1), full, false); ok {
			t.Error("Confirm at Expires answers the record")
		}
		next := keptAt(2, clock.now.Add(time.Hour))
		got, ok, err := store.Confirm(t.Context(), keyN(1), next, true)
		if err != nil || !ok {
			t.Fatalf("Confirm over a due record = %t, %v; want inserted", ok, err)
		}
		checkKept(t, "Confirm over a due record", got, &next)
	})
	t.Run("due record past the deletes", func(t *testing.T) {
		// The key's own due record sorts after the 16 due records the
		// insert deletes first, so the insert itself must replace it.
		clock := &keyedClock{now: keyedStart}
		_, store, _ := newKeyedStore(t, bolttable.Options{}, clock)
		ctx := t.Context()
		for n := range 17 {
			if _, ok, err := store.Confirm(ctx, keyN(n), keptAt(n, keyedStart.Add(time.Minute)), true); err != nil || !ok {
				t.Fatalf("Confirm %d = %t, %v; want inserted", n, ok, err)
			}
		}
		const last = 17
		if _, ok, err := store.Confirm(ctx, keyN(last), keptAt(last, keyedStart.Add(2*time.Minute)), true); err != nil || !ok {
			t.Fatalf("Confirm %d = %t, %v; want inserted", last, ok, err)
		}
		clock.now = keyedStart.Add(3 * time.Minute)
		next := keptAt(last+1, clock.now.Add(time.Minute))
		got, ok, err := store.Confirm(ctx, keyN(last), next, true)
		if err != nil || !ok {
			t.Fatalf("Confirm over a due record past the deletes = %t, %v; want inserted", ok, err)
		}
		checkKept(t, "Confirm over a due record past the deletes", got, &next)
		got, ok, err = store.Load(ctx, keyN(last))
		if err != nil || !ok {
			t.Fatalf("Load = %t, %v; want found", ok, err)
		}
		checkKept(t, "Load", got, &next)
	})
	t.Run("nil op", func(t *testing.T) {
		s := bolttable.Must(bolttable.NewSchema("keyedtest"))
		k := bolttable.Must(DeclareKeyed(s, KeyedOptions{Prefix: keyedPrefix}))
		store := k.Store(bolttabletest.NewStore(t, s, bolttable.Options{Name: "app"}, nil).Live, nil)
		now := time.Now().Truncate(time.Millisecond)
		for n, expires := range []time.Time{now.Add(time.Hour), now.Add(-time.Second)} {
			if _, _, err := store.Confirm(t.Context(), keyN(n), keptAt(n, expires), true); err != nil {
				t.Fatalf("Confirm %d: %v", n, err)
			}
			if _, ok, _ := store.Load(t.Context(), keyN(n)); ok != expires.After(now) {
				t.Errorf("Load of a record expiring at %v by the wall clock at %v = %t", expires, now, ok)
			}
		}
	})
	t.Run("binds op", func(t *testing.T) {
		s := bolttable.Must(bolttable.NewSchema("keyedtest"))
		k := bolttable.Must(DeclareKeyed(s, KeyedOptions{Prefix: keyedPrefix}))
		live := bolttabletest.NewStore(t, s, bolttable.Options{Name: "app"}, nil).Live
		store := k.Store(live, func() bolttable.Op { return bolttable.Op{} })
		if _, _, err := store.Confirm(t.Context(), keyN(1), full, true); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("Confirm under an Op with a zero Now = %v, want SetOp's ErrMisuse", err)
		}
	})
	t.Run("fresh value", func(t *testing.T) {
		s := bolttable.Must(bolttable.NewSchema("keyedtest"))
		k := bolttable.Must(DeclareKeyed(s, KeyedOptions{Prefix: keyedPrefix}))
		live := bolttabletest.NewStore(t, s, bolttable.Options{Name: "app"}, nil).Live
		if first, second := k.Store(live, nil), k.Store(live, nil); first == second {
			t.Error("two Store calls answer one value")
		}
	})
	t.Run("insert over a standing record", func(t *testing.T) {
		clock := &keyedClock{now: keyedStart}
		k, store, st := newKeyedStore(t, bolttable.Options{}, clock)
		if _, _, err := store.Confirm(t.Context(), keyN(1), full, true); err != nil {
			t.Fatalf("Confirm: %v", err)
		}
		sum := keyN(1).Sum()
		other := keptAt(2, keyedStart.Add(time.Hour))
		err := st.Live.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := tx.SetOp(clock.op()); err != nil {
				return err
			}
			return k.insert(tx, clock.now, sum, &other)
		})
		if !errors.Is(err, bolttable.ErrExists) {
			t.Errorf("insert over a standing record = %v, want ErrExists", err)
		}
		if got, _, _ := store.Load(t.Context(), keyN(1)); !bytes.Equal(got.Body, full.Body) {
			t.Errorf("the standing record's body is %s, want %s", got.Body, full.Body)
		}
	})
	t.Run("insert outside a handler", func(t *testing.T) {
		clock := &keyedClock{now: keyedStart}
		k, _, st := newKeyedStore(t, bolttable.Options{}, clock)
		err := st.Live.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := tx.SetOp(clock.op()); err != nil {
				return err
			}
			return k.Insert(tx, full)
		})
		if !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("Insert outside a Keyed handler = %v, want ErrMisuse", err)
		}
	})
}

// checkKept fails unless got holds every field of want, Expires to the
// instant.
func checkKept(t *testing.T, call string, got httpwire.KeptAnswer, want *httpwire.KeptAnswer) {
	t.Helper()
	if !got.Expires.Equal(want.Expires) {
		t.Errorf("%s: Expires %v, want %v", call, got.Expires, want.Expires)
	}
	g, w := got, *want
	g.Expires, w.Expires = time.Time{}, time.Time{}
	if !reflect.DeepEqual(g, w) {
		t.Errorf("%s answered %+v, want %+v", call, g, w)
	}
}

// keyedHint is the account hint of keyedGuard's one session.
const keyedHint = "AAAAAAAAAAAAAAAAAAAAAA"

// keyedGuard admits every request as one session, by the table's one
// scheme.
type keyedGuard struct{}

func (keyedGuard) Admit(r *http.Request, _ string, _ httpwire.Access, _ bool) httpwire.Admission {
	return httpwire.Admitted(r.Context(), httpwire.SessionPrincipal("s:keyed", keyedHint, nil), "session")
}

func (keyedGuard) Codes(httpwire.Access) []errcode.Code { return nil }

type (
	itemBody struct {
		Name string `json:"name"`
	}
	itemAnswer struct {
		ID string `json:"id"`
	}
)

// keyedApp serves one Keyed row, items.add, whose handler inserts one item
// per run and its kept answer in one transaction, over a store opened
// under faults. With noOp set the handler binds no Op, and keepErr holds
// what the last run's Insert answered.
type keyedApp struct {
	api     *httpwire.API
	st      *bolttabletest.Store
	items   *bolttable.Table[string, itemBody]
	keepErr error
	doc     []byte
	names   httpserver.CredentialNames
	runs    atomic.Int32
	noOp    bool
}

func newKeyedApp(t *testing.T, faults bolttabletest.Faults) *keyedApp {
	t.Helper()
	s := bolttable.Must(bolttable.NewSchema("keyedtest"))
	k := bolttable.Must(DeclareKeyed(s, KeyedOptions{Prefix: keyedPrefix}))
	ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	app := &keyedApp{
		items: bolttable.Must(bolttable.DefineTable(ns, keyedPrefix+1, "items", bolttable.StringKey{},
			bolttable.JSON[itemBody](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.items"})),
		doc: []byte(`{"openapi": "3.1.0", "info": {"title": "app", "version": "1"}, "paths": {}}`),
	}
	app.st = bolttabletest.NewStore(t, s, bolttabletest.WithFaults(bolttable.Options{Name: "app"}, faults), nil)
	cat, err := httpwire.NewCatalog()
	if err != nil {
		t.Fatalf("NewCatalog: %v", err)
	}
	table := &httpwire.Table{
		Prefix:  "/api",
		Catalog: cat,
		Schemes: []httpwire.Scheme{{Name: "session", Kind: httpwire.SchemeAPIKeyCookie, Param: "sid"}},
		Endpoints: []httpwire.Endpoint{{
			Name: "items.add", Method: http.MethodPost, Path: "/items/add", Summary: "Add an item", Description: "Adds one item.",
			Request: reflect.TypeFor[itemBody](), Response: reflect.TypeFor[itemAnswer](), Status: http.StatusCreated,
			Access: httpwire.Access{Class: httpwire.Session, Schemes: []string{"session"}}, Keyed: true,
			Owners: []*httpwire.Owner{Owner()},
		}},
		Areas:    []httpwire.Area{{Name: "items", Description: "The items the app keeps."}},
		Adapters: []httpwire.AdapterUse{{Adapter: Adapter()}},
	}
	add := func(ctx context.Context, c httpwire.Call[httpwire.None, httpwire.None, itemBody, httpwire.None]) (itemAnswer, error) {
		ans := itemAnswer{ID: fmt.Sprintf("item-%d", app.runs.Add(1))}
		err := app.st.Live.Update(ctx, func(tx *bolttable.Tx) error {
			if !app.noOp {
				if err := tx.SetOp(bolttable.Op{Now: time.Now()}); err != nil {
					return err
				}
			}
			if err := app.items.Insert(tx, ans.ID, &c.Body); err != nil {
				return err
			}
			kept, ok, tooLarge := httpwire.KeepAnswer(tx.Context(), ans, nil)
			if tooLarge != nil || !ok {
				return fmt.Errorf("KeepAnswer kept %t: %w", ok, tooLarge)
			}
			app.keepErr = k.Insert(tx, kept)
			return app.keepErr
		})
		return ans, err
	}
	app.names = table.CredentialNames()
	app.api, err = httpwire.New(table, []httpwire.Binding{httpwire.Bind("items.add", add)},
		httpwire.WithSchema(app.doc),
		httpwire.WithGuard(keyedGuard{}),
		httpwire.WithCursorOwner(func(httpwire.Principal) string { return "u:keyed" }),
		httpwire.WithIdempotency(httpwire.IdempotencyOptions{Store: k.Store(app.st.Live, nil)}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return app
}

// add sends items.add under the Idempotency-Key key.
func (app *keyedApp) add(t *testing.T, key string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(httpserver.WithTestAuthorityCovering(t.Context(), "example.com", app.names),
		http.MethodPost, "/api/items/add", strings.NewReader(`{"name":"lamp"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+key+`"`)
	req.Header.Set("Wire-Version", httpwire.WireVersion(app.doc))
	req.Header.Set("Account-Expect", `"`+keyedHint+`"`)
	req.AddCookie(&http.Cookie{Name: "sid", Value: "session"})
	rec := httptest.NewRecorder()
	app.api.ServeHTTP(rec, req)
	return rec
}

// itemCount is how many items the effect inserted.
func (app *keyedApp) itemCount(t *testing.T) int {
	t.Helper()
	n := 0
	err := app.st.Live.View(t.Context(), func(r *bolttable.ReadTx) error {
		return app.items.Scan(r, bolttable.Range{}, func(string, *itemBody) (bool, error) {
			n++
			return true, nil
		})
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return n
}

// TestKeyedResendAfterUnknownCommit holds a resend after an unknown commit
// to the record that committed with the effect, and a resend after a
// failed commit to one run of the effect.
func TestKeyedResendAfterUnknownCommit(t *testing.T) {
	const key = "resend-key-aaaaaaaaaaaaaaa"
	t.Run("after meta", func(t *testing.T) {
		var armed atomic.Bool
		armed.Store(true)
		app := newKeyedApp(t, bolttabletest.Faults{AfterMeta: func(bolttabletest.Commit) bool { return armed.Swap(false) }})
		rec := app.add(t, key)
		if code := keyedCode(t, rec); rec.Code != http.StatusBadGateway || code != httpwire.CodeOutcomeUnknown {
			t.Fatalf("the write under an unknown commit answered %d %s, want 502 outcome_unknown", rec.Code, rec.Body)
		}
		app.st.Reopen(t)
		rec = app.add(t, key)
		if rec.Code != http.StatusCreated || strings.TrimSpace(rec.Body.String()) != `{"id":"item-1"}` {
			t.Errorf("the resend answered %d %s, want the committed 201 {\"id\":\"item-1\"}", rec.Code, rec.Body)
		}
		if runs, items := app.runs.Load(), app.itemCount(t); runs != 1 || items != 1 {
			t.Errorf("the effect ran %d times and left %d items, want once and one", runs, items)
		}
	})
	t.Run("commit", func(t *testing.T) {
		// The fault fails every write while armed, settlement's Confirm
		// included, so nothing commits and the run settles unknown.
		var armed atomic.Bool
		armed.Store(true)
		app := newKeyedApp(t, bolttabletest.Faults{Commit: func(context.Context) error {
			if armed.Load() {
				return errors.New("injected commit failure")
			}
			return nil
		}})
		if rec := app.add(t, key); keyedCode(t, rec) != httpwire.CodeOutcomeUnknown {
			t.Fatalf("the write under a failed commit answered %d %s, want outcome_unknown", rec.Code, rec.Body)
		}
		if n := app.itemCount(t); n != 0 {
			t.Fatalf("a failed commit left %d items", n)
		}
		armed.Store(false)
		rec := app.add(t, key)
		if rec.Code != http.StatusCreated || strings.TrimSpace(rec.Body.String()) != `{"id":"item-2"}` {
			t.Errorf("the resend answered %d %s, want its own run's 201 {\"id\":\"item-2\"}", rec.Code, rec.Body)
		}
		if runs, items := app.runs.Load(), app.itemCount(t); runs != 2 || items != 1 {
			t.Errorf("the handler ran %d times and left %d items, want twice and one", runs, items)
		}
	})
}

// TestKeyedInsertNoOp holds Insert in a Keyed row's handler whose
// transaction binds no Op to bolttable.ErrNoOp, which rolls the effect
// back. The handler's internal_error may have had an effect as httpwire
// sees it, and no record stands, so the write answers outcome_unknown.
func TestKeyedInsertNoOp(t *testing.T) {
	app := newKeyedApp(t, bolttabletest.Faults{})
	app.noOp = true
	rec := app.add(t, "no-op-key-aaaaaaaaaaaaaaaa")
	if !errors.Is(app.keepErr, bolttable.ErrNoOp) {
		t.Errorf("Insert with no Op answered %v, want ErrNoOp", app.keepErr)
	}
	if code := keyedCode(t, rec); rec.Code != http.StatusBadGateway || code != httpwire.CodeOutcomeUnknown {
		t.Errorf("the write answered %d %s, want 502 outcome_unknown", rec.Code, rec.Body)
	}
	if n := app.itemCount(t); n != 0 {
		t.Errorf("a refused Insert left %d items", n)
	}
}

// keyedCode is rec's envelope code, "" for a success.
func keyedCode(t *testing.T, rec *httptest.ResponseRecorder) errcode.Code {
	t.Helper()
	if rec.Code < http.StatusBadRequest {
		return ""
	}
	env, err := httpwire.DecodeEnvelope(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("DecodeEnvelope(%s): %v", rec.Body, err)
	}
	return env.Code
}
