package settingstore

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/changefeed"
)

// commits records every change a settings handle commits.
type commits struct {
	got []bolttable.Change
	mu  sync.Mutex
}

func (c *commits) record(ch bolttable.Change) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.got = append(c.got, ch)
}

// since answers the changes committed after the first n.
func (c *commits) since(n int) []bolttable.Change {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.got[n:])
}

func (c *commits) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.got)
}

// touchesRow reports whether ch names the row the table holds at key.
func touchesRow(ch *bolttable.Change, table *bolttable.Table[string, []byte], key string) bool {
	return slices.ContainsFunc(ch.Subjects, func(s bolttable.Subject) bool {
		return slices.Equal(s, table.Subject(key))
	})
}

// recordedConfig is testConfigAt with its handle recording into rec.
func recordedConfig(t *testing.T, path string, rec *commits) *engineConfig[testDoc] {
	t.Helper()
	c, _ := testConfigAt(t, path)
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	c.live = newLiveWith(t, path, bolttable.Options{OnCommit: rec.record})
	return c
}

// A settings source's reader learns of a write only through the kind's
// table, so every commit the store makes must touch the document row.
func TestKindClaimsEveryDocumentWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	rec := &commits{}
	c := recordedConfig(t, path, rec)
	s := openStore(t, c)
	if want := changefeed.Signal("settings", documentTable); !reflect.DeepEqual(s.Kind(), want) {
		t.Errorf("Kind() = %+v, want Signal(\"settings\") over the document table", s.Kind())
	}
	steps := []struct {
		do   func(t *testing.T)
		name string
	}{
		{name: "defaults", do: func(*testing.T) {}},
		{name: "save", do: func(t *testing.T) {
			if _, err := saveSection(t, s, "library", libraryBody(8080, 9)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "clear_pending", do: func(*testing.T) { s.ClearPending("host:h1") }},
	}
	seen := 0
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			st.do(t)
			got := rec.since(seen)
			seen = rec.count()
			if len(got) != 1 {
				t.Fatalf("%d commits, want 1", len(got))
			}
			if !touchesRow(&got[0], documentTable, documentKey) {
				t.Errorf("commit subjects = %x, want the document row", got[0].Subjects)
			}
		})
	}
	t.Run("process_marks_dropped_at_start", func(t *testing.T) {
		if _, err := saveSection(t, s, "library", libraryBody(8081, 9)); err != nil {
			t.Fatal(err)
		}
		if err := c.live.Close(); err != nil {
			t.Fatal(err)
		}
		next := &commits{}
		openStore(t, recordedConfig(t, path, next))
		got := next.since(0)
		if len(got) != 1 || !touchesRow(&got[0], documentTable, documentKey) {
			t.Errorf("commits at the next start = %+v, want one touching the document row", got)
		}
	})
}

// The Security part of an app is a second store over a table of the
// accounts file, with its own audit log.
type securityDoc struct {
	Sessions sessionsSection `json:"sessions"`
}

type sessionsSection struct {
	SigningKey Secret   `json:"signing_key"`
	Methods    []string `json:"methods"`
	TTL        int      `json:"ttl"`
}

var (
	accountsSchema   = bolttable.NewSchema("accounts")
	accountsNS       = bolttable.Must(accountsSchema.Namespace("accounts"))
	accountsUsers    = bolttable.Must(bolttable.Define(accountsNS, 1, "users", stringKey{}, bolttable.JSON[[]string](1), bolttable.TableOptions{}))
	accountsSettings = bolttable.Must(bolttable.Define(accountsNS, 2, "settings", stringKey{}, rawValue{}, bolttable.TableOptions{}))
	accountsLog      = bolttable.Must(bolttable.Define(accountsNS, 3, "log", bolttable.Uint64Key{}, bolttable.JSON[securityLogEntry](1), bolttable.TableOptions{Silent: true}))
)

// securityLogEntry is access's log entry: the store's entry and the actor
// the request's context carries.
type securityLogEntry struct {
	Actor string `json:"actor,omitempty"`
	Entry
}

type actorKey struct{}

func withActor(ctx context.Context, actor string) context.Context {
	return context.WithValue(ctx, actorKey{}, actor)
}

func securityAudit(ctx context.Context, tx *bolttable.Tx, e Entry) error {
	id, err := accountsLog.NextID(tx)
	if err != nil {
		return err
	}
	actor, _ := ctx.Value(actorKey{}).(string)
	return accountsLog.Put(tx, id, &securityLogEntry{Actor: actor, Entry: e})
}

// lastMethod refuses sign-in methods that leave an account of the accounts
// file, read in the save's own transaction, with no way to sign in.
func lastMethod(_ context.Context, tx *bolttable.ReadTx, next, _ *securityDoc) []fieldError {
	var fes []fieldError
	err := accountsUsers.Scan(tx, bolttable.Range{}, func(user string, methods *[]string) (bool, error) {
		for _, m := range *methods {
			if slices.Contains(next.Sessions.Methods, m) {
				return true, nil
			}
		}
		fes = append(fes, fieldError{Path: "sessions.methods", Code: "last_method", Message: user + " would have no way to sign in"})
		return false, nil
	})
	if err != nil {
		return []fieldError{{Path: "sessions.methods", Code: "unavailable", Message: err.Error()}}
	}
	return fes
}

// securityStore opens a Security store over the accounts file at path,
// sealing with seal.
func securityStore(t *testing.T, path string, seal atRest) (*Store[securityDoc], *bolttable.Live) {
	t.Helper()
	live, err := bolttable.NewLive(path, accountsSchema, bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	return openStore(t, &engineConfig[securityDoc]{
		name: "security", kind: "security", source: "accounts", version: 1,
		app: "Media",
		defaults: func() securityDoc {
			return securityDoc{Sessions: sessionsSection{TTL: 3600, Methods: []string{"password"}}}
		},
		sections: []sectionSpec[securityDoc]{{name: "sessions", validate: lastMethod}},
		live:     live, table: accountsSettings, audit: securityAudit, seal: seal,
		lookup: envOf(nil),
	}), live
}

// storedSealed answers the sealed text the document row at key of table
// holds at the secret path, read through live.
func storedSealed[D any](t *testing.T, live *bolttable.Live, table *bolttable.Table[string, []byte], path string) string {
	t.Helper()
	var raw []byte
	if err := live.View(t.Context(), func(r *bolttable.ReadTx) error {
		var err error
		raw, _, err = table.Get(r, documentKey)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	r, err := decodeRow(raw)
	if err != nil {
		t.Fatal(err)
	}
	var doc D
	if err := json.Unmarshal(r.Document, &doc, storedJSON); err != nil {
		t.Fatal(err)
	}
	var sealed string
	eachSecret(reflect.ValueOf(&doc).Elem(), "", func(p string, s *Secret) {
		if p == path {
			sealed = s.sealed
		}
	})
	if sealed == "" {
		t.Fatalf("no sealed text at %s in %s", path, raw)
	}
	return sealed
}

func TestTwoStoresSideBySide(t *testing.T) {
	dir := t.TempDir()
	settingsPath, accountsPath := filepath.Join(dir, "settings.db"), filepath.Join(dir, "accounts.db")
	seal := newFakeSealer("a")
	pc, _ := testConfigAt(t, settingsPath)
	pc.seal = seal
	product := openStore(t, pc)
	security, accounts := securityStore(t, accountsPath, seal)

	t.Run("kinds", func(t *testing.T) {
		if want := changefeed.Signal("settings", documentTable); !reflect.DeepEqual(product.Kind(), want) {
			t.Errorf("product Kind() = %+v, want settings over the settings file's table", product.Kind())
		}
		if want := changefeed.Signal("security", accountsSettings); !reflect.DeepEqual(security.Kind(), want) {
			t.Errorf("security Kind() = %+v, want security over the accounts file's table", security.Kind())
		}
	})
	productChanged, securityChanged := product.Changed(), security.Changed()
	productTag := sectionTag(product, "library")
	if _, err := saveSection(t, product, "arr", `{"url":"http://arr.local","api_key":"p-key","indexers":[]}`); err != nil {
		t.Fatal(err)
	}
	if _, err := security.save(withActor(t.Context(), "ann"), &saveRequest{
		Section: "sessions", Value: []byte(`{"signing_key":"s-key","ttl":60,"methods":["password"]}`),
		IfMatch: security.Current().tags["sessions"], Credential: "session:owner",
	}); err != nil {
		t.Fatal(err)
	}
	t.Run("documents", func(t *testing.T) {
		secretValue(t, product.Current().Document.Arr.APIKey, "p-key")
		sec := security.Current()
		secretValue(t, sec.Document.Sessions.SigningKey, "s-key")
		if sec.Document.Sessions.TTL != 60 || sec.Revision != 2 || product.Current().Revision != 2 {
			t.Errorf("security %+v rev %d, product rev %d; want each store at its own save", sec.Document.Sessions, sec.Revision, product.Current().Revision)
		}
		if got := sectionTag(product, "library"); got != productTag {
			t.Errorf("product library tag = %v, want %v unmoved by either save", got, productTag)
		}
	})
	t.Run("changed_signals", func(t *testing.T) {
		if !isClosed(productChanged) || !isClosed(securityChanged) {
			t.Error("a store's Changed did not close at its own save")
		}
		next := product.Changed()
		if _, err := security.save(withActor(t.Context(), "ann"), &saveRequest{
			Section: "sessions", Value: []byte(`{"signing_key":null,"ttl":90,"methods":["password"]}`),
			IfMatch: security.Current().tags["sessions"], Credential: "session:owner",
		}); err != nil {
			t.Fatal(err)
		}
		if isClosed(next) {
			t.Error("a Security save closed the product store's Changed")
		}
	})
	t.Run("purposes", func(t *testing.T) {
		for _, tc := range []struct {
			sealed, own, other string
		}{
			{storedSealed[testDoc](t, pc.live, documentTable, "arr.api_key"), "bolttable/settingstore/settings", "bolttable/settingstore/security"},
			{storedSealed[securityDoc](t, accounts, accountsSettings, "sessions.signing_key"), "bolttable/settingstore/security", "bolttable/settingstore/settings"},
		} {
			if _, _, err := seal.OpenAtRest(tc.own, tc.sealed); err != nil {
				t.Errorf("open under %s = %v, want it sealed under its store's purpose", tc.own, err)
			}
			if _, _, err := seal.OpenAtRest(tc.other, tc.sealed); err == nil {
				t.Errorf("open under %s succeeded, want a value bound to its own store", tc.other)
			}
		}
	})
	t.Run("audit", func(t *testing.T) {
		var ops []string
		if err := accounts.View(t.Context(), func(r *bolttable.ReadTx) error {
			return accountsLog.Scan(r, bolttable.Range{}, func(_ uint64, e *securityLogEntry) (bool, error) {
				ops = append(ops, e.Op+":"+e.Section+":"+e.Credential+":"+e.Actor)
				return true, nil
			})
		}); err != nil {
			t.Fatal(err)
		}
		if want := []string{"defaults:::", "save:sessions:session:owner:ann", "save:sessions:session:owner:ann"}; !slices.Equal(ops, want) {
			t.Errorf("security log = %q, want %q", ops, want)
		}
		entries := auditEntries(t, pc.live, settingsPath)
		if len(entries) != 2 || entries[1].Section != "arr" {
			t.Errorf("settings audit = %+v, want the product's defaults and its arr save only", entries)
		}
	})
}

// A validator reads its own file's tables in the save's transaction: the
// Security store refuses methods that leave an account with no way in.
func TestValidatorReadsItsFileInTheSave(t *testing.T) {
	security, accounts := securityStore(t, filepath.Join(t.TempDir(), "accounts.db"), newFakeSealer("a"))
	if err := accounts.Update(t.Context(), func(tx *bolttable.Tx) error {
		return accountsUsers.Put(tx, "ann", &[]string{"passkey"})
	}); err != nil {
		t.Fatal(err)
	}
	save := func(methods string) error {
		_, err := security.save(t.Context(), &saveRequest{
			Section: "sessions", Value: []byte(`{"ttl":60,"methods":` + methods + `}`),
			IfMatch: security.Current().tags["sessions"], Credential: "session:owner",
		})
		return err
	}
	fieldsAre(t, wantRefusal(t, save(`["password"]`), codeInvalid), fieldError{Path: "sessions.methods", Code: "last_method"})
	if err := save(`["password","passkey"]`); err != nil {
		t.Errorf("save keeping ann's method = %v", err)
	}
}

// The store half of a store built while its file cannot open: reads and
// saves answer ErrClosed, and both work once a swap brings a file that
// opens, with no new store.
func TestStoreOnClosedHandleServesAfterSwap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	putRow(t, path, storedRow(2, defaultDocument, `{}`))
	c, _ := testConfigAt(t, path)
	s := openStoreClosed(t, c)
	if _, err := s.read(t.Context()); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("read = %v, want ErrClosed", err)
	}
	if _, err := saveAt(t.Context(), s, "library", libraryBody(9000, 4), tag{}); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("save = %v, want ErrClosed", err)
	}
	restored := archiveOf(t, storedRow(1, libraryDocument(8080, 6), `{}`))
	if err := c.live.Swap(t.Context(), func() error { return os.Rename(restored, path) }); err != nil {
		t.Fatal(err)
	}
	a, err := s.read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	sameJSON(t, a.Document, libraryDocument(8080, 6))
	if _, err := saveSection(t, s, "library", libraryBody(9000, 6)); err != nil {
		t.Errorf("save after the swap = %v, want it committed", err)
	}
}
