package boltwire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	"github.com/cplieger/go/errcode"
	"github.com/cplieger/go/httpserver/v3"
	"github.com/cplieger/go/httpwire"
	"github.com/cplieger/go/httpwire/httpwiretest"
)

// domainModule is the bolttable/v2 module this build selected, the
// required tag's source in the module cache, never the checkout's root.
const domainModule = "github.com/cplieger/bolttable/v2"

func domainDir(t *testing.T) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", "list", "-m", "-f", "{{.Dir}}", domainModule)
	cmd.Env = append(os.Environ(), "GOWORK=off")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -m %s: %v", domainModule, err)
	}
	return strings.TrimSpace(string(out))
}

// TestOwnerSentinels holds Owner's Sentinels, Types, Through and Outside to
// the core's source at the domain tag go.mod requires.
func TestOwnerSentinels(t *testing.T) {
	t.Chdir(domainDir(t))
	httpwiretest.Sentinels(t, Owner())
}

// answerCode is the code Owner's first matching entry answers for err, as
// httpwire matches them; it is empty when no entry matches.
func answerCode(o *httpwire.Owner, err error) errcode.Code {
	for _, oc := range o.Codes {
		if !errors.Is(err, oc.Err) {
			continue
		}
		if oc.Answer != nil {
			return oc.Answer(err, time.Time{}).Code
		}
		return oc.Code
	}
	return ""
}

// outageCase is one error of TestOwnerAgreesWithOutageClass's corpus; inner
// is the sentinel a callback wraps, nil for an error outside a callback.
type outageCase struct {
	err   error
	inner error
	name  string
}

// outageCorpus builds the corpus from the owner's sentinels: each alone,
// wrapped sentinel-first as a typed error wraps it, joined pairwise in both
// orders, and wrapped under a callback.
func outageCorpus(o *httpwire.Owner) []outageCase {
	names := slices.Sorted(maps.Keys(o.Sentinels))
	var corpus []outageCase
	for _, a := range names {
		s := o.Sentinels[a]
		corpus = append(corpus,
			outageCase{name: a, err: s},
			outageCase{name: a + " wrapped", err: fmt.Errorf("%w: %w", s, errors.New("cause"))},
			outageCase{
				name:  "callback over " + a,
				err:   &bolttable.CallbackError{Kind: bolttable.CallbackIndex, Name: "app.users.by_email", Err: s},
				inner: s,
			},
		)
		for _, b := range names {
			if a != b {
				corpus = append(corpus, outageCase{name: a + " joined with " + b, err: errors.Join(s, o.Sentinels[b])})
			}
		}
	}
	return corpus
}

// TestOwnerAgreesWithOutageClass holds Owner's first match to OutageClass:
// a classed error answers its class's code, except that a callback's error
// answers callback, ErrCommitUnknown outcome_unknown and ErrClosed
// store_unavailable, each unless ErrNewerBuild also matches; an error
// OutageClass does not class answers no outage code. A callback over
// ErrNewerBuild answers newer, its own arm.
func TestOwnerAgreesWithOutageClass(t *testing.T) {
	o := Owner()
	outage := map[errcode.Code]bool{
		codeCallback: true, httpwire.CodeOutcomeUnknown: true, httpwire.CodeStoreUnavailable: true,
	}
	for _, c := range new(bolttable.Class).Values() {
		outage[errcode.Code(c)] = true
	}
	seen := map[errcode.Code]bool{}
	var residual []outageCase
	for _, c := range outageCorpus(o) {
		class, classed := bolttable.OutageClass(c.err)
		got := answerCode(o, c.err)
		seen[got] = true
		var want errcode.Code
		switch {
		case errors.Is(c.err, bolttable.ErrNewerBuild) && errors.Is(c.err, bolttable.ErrCallback):
			residual = append(residual, c)
			continue
		case errors.Is(c.err, bolttable.ErrNewerBuild):
			want = classCode(bolttable.ClassNewer)
		case errors.Is(c.err, bolttable.ErrCallback):
			want = codeCallback
			if c.inner != nil {
				innerClass, innerClassed := bolttable.OutageClass(c.inner)
				if class != innerClass || classed != innerClassed {
					t.Errorf("%s: OutageClass = %q, %t; the wrapped sentinel's is %q, %t", c.name, class, classed, innerClass, innerClassed)
				}
			}
		case errors.Is(c.err, bolttable.ErrCommitUnknown):
			want = httpwire.CodeOutcomeUnknown
		case classed && class == bolttable.ClassUnreadable && errors.Is(c.err, bolttable.ErrClosed):
			want = httpwire.CodeStoreUnavailable
		case classed:
			want = classCode(class)
		default:
			if outage[got] {
				t.Errorf("%s: OutageClass classes it as none, Owner answers outage code %q", c.name, got)
			}
			continue
		}
		if !classed && want != codeCallback {
			t.Errorf("%s: Owner answers %q, OutageClass classes it as none", c.name, got)
		}
		if got != want {
			t.Errorf("%s: Owner answers %q, want %q (OutageClass %q)", c.name, got, want, class)
		}
	}
	for code := range outage {
		if !seen[code] {
			t.Errorf("no corpus error answers %q", code)
		}
	}
	t.Run("residual", func(t *testing.T) {
		// A callback that returns another store's ErrNewerBuild answers
		// newer, as the open's contract refusal must; the client's action
		// is the same.
		residual = append(residual, outageCase{
			name: "callback over another store's open",
			err: &bolttable.CallbackError{
				Kind: bolttable.CallbackOpen, Name: "app.reload",
				Err: fmt.Errorf("open other store: %w", &bolttable.LayoutError{Stored: 4, Served: 3}),
			},
		})
		for _, c := range residual {
			class, _ := bolttable.OutageClass(c.err)
			got := answerCode(o, c.err)
			if class != bolttable.ClassNewer || got != classCode(bolttable.ClassNewer) {
				t.Errorf("%s: Owner answers %q, OutageClass %q; want newer for both", c.name, got, class)
			}
		}
	})
}

// ownerCodes is every code Owner's entries answer, an Answer's built code
// included.
func ownerCodes(o *httpwire.Owner) []errcode.Code {
	var out []errcode.Code
	for _, oc := range o.Codes {
		code := oc.Code
		if oc.Answer != nil {
			code = oc.Answer(oc.Err, time.Time{}).Code
		}
		if !slices.Contains(out, code) {
			out = append(out, code)
		}
	}
	return out
}

// TestCodeSpecsNoEffect holds every code Owner answers to NoEffect true in
// the catalog, but callback and outcome_unknown, whose write may have run.
func TestCodeSpecsNoEffect(t *testing.T) {
	cat, err := httpwire.NewCatalog(CodeSpecs())
	if err != nil {
		t.Fatalf("NewCatalog: %v", err)
	}
	for _, code := range ownerCodes(Owner()) {
		spec, ok := cat.Lookup(code)
		if !ok {
			t.Errorf("%q: not in the catalog", code)
			continue
		}
		want := code != codeCallback && code != httpwire.CodeOutcomeUnknown
		if spec.NoEffect != want {
			t.Errorf("%q: NoEffect = %t, want %t", code, spec.NoEffect, want)
		}
	}
}

// TestUpgradePendingAnswers holds a read a pending upgrade refuses to
// upgrade_pending, a 503: the store's own condition, which its operator
// clears, as locked is.
func TestUpgradePendingAnswers(t *testing.T) {
	err := fmt.Errorf("read app.t: %w", bolttable.ErrUpgradePending)
	if got := answerCode(Owner(), err); got != "upgrade_pending" {
		t.Errorf("Owner answers %q, want upgrade_pending", got)
	}
	if got := CodeSpecs()["upgrade_pending"].Status; got != http.StatusServiceUnavailable {
		t.Errorf("upgrade_pending status = %d, want %d", got, http.StatusServiceUnavailable)
	}
}

type ownerRowAnswer struct {
	Name string `json:"name"`
}

// TestCodeSpecsAddToCatalog holds CodeSpecs to httpwire's catalog: it adds
// beside the built-ins, restates store_unavailable alone among them, and
// lets a row listing Owner derive.
func TestCodeSpecsAddToCatalog(t *testing.T) {
	specs := CodeSpecs()
	cat, err := httpwire.NewCatalog(specs)
	if err != nil {
		t.Fatalf("NewCatalog(CodeSpecs()): %v", err)
	}
	builtin, err := httpwire.NewCatalog()
	if err != nil {
		t.Fatalf("NewCatalog(): %v", err)
	}
	for _, code := range slices.Sorted(maps.Keys(specs)) {
		if _, ok := builtin.Lookup(code); ok != (code == httpwire.CodeStoreUnavailable) {
			t.Errorf("%q: a built-in code is %t, want %t", code, ok, code == httpwire.CodeStoreUnavailable)
		}
	}
	t.Run("store_unavailable restated whole", func(t *testing.T) {
		got := specs[httpwire.CodeStoreUnavailable]
		base, _ := builtin.Lookup(httpwire.CodeStoreUnavailable)
		if got.Status != base.Status || got.NoEffect != base.NoEffect || got.Remediation != base.Remediation {
			t.Errorf("spec %+v, built-in %+v", got, base)
		}
		if got.RetryAfter != 5*time.Second {
			t.Errorf("RetryAfter = %v, want 5s", got.RetryAfter)
		}
		if d, _ := cat.Detail(httpwire.CodeStoreUnavailable); d != reflect.TypeFor[StoreUnavailable]() {
			t.Errorf("catalog detail = %v, want StoreUnavailable", d)
		}
	})
	t.Run("a row listing Owner derives", func(t *testing.T) {
		table := &httpwire.Table{
			Prefix:  "/api",
			Catalog: cat,
			Endpoints: []httpwire.Endpoint{{
				Name: "items.status", Method: http.MethodGet, Path: "/items/status",
				Summary: "Read the items' status", Description: "Reads the items' status.", Response: reflect.TypeFor[ownerRowAnswer](),
				Access: httpwire.Access{Class: httpwire.Public}, Owners: []*httpwire.Owner{Owner()},
			}},
			Areas: []httpwire.Area{{Name: "items", Description: "The items the app keeps."}},
		}
		if _, err := httpwire.Derive(table, nil); err != nil {
			t.Fatalf("Derive: %v", err)
		}
		bare := *table
		bare.Catalog = builtin
		if _, err := httpwire.Derive(&bare, nil); err == nil {
			t.Error("Derive over the built-ins alone answers nil; want the owner's codes refused")
		}
	})
}

// TestOutageClassesArePageClasses holds every class OutageClass can answer
// to httpserver's outage page, which refuses a class it has no sentence for.
func TestOutageClassesArePageClasses(t *testing.T) {
	classes := new(bolttable.Class).Values()
	for _, s := range Owner().Sentinels {
		if c, ok := bolttable.OutageClass(s); ok && !slices.Contains(classes, string(c)) {
			t.Errorf("OutageClass answers %q, which Class.Values() does not hold", c)
		}
	}
	for _, c := range classes {
		_, err := httpserver.OutagePage(httpserver.OutageConfig{
			Title: "app cannot start", App: "app", APIPrefix: "/api",
			Files: []httpserver.OutageFile{{Setting: "DATA_PATH", Class: httpserver.OutageClass(c)}},
		})
		if err != nil {
			t.Errorf("%q: OutagePage: %v", c, err)
		}
	}
}

// closedArm is one way a handle comes to answer ErrClosed: open makes the
// store, closes it that way and answers the call the row makes; class is
// the Class the answer's detail must carry.
type closedArm struct {
	open  func(t *testing.T) (call func(context.Context) error)
	name  string
	class bolttable.Class
}

const storeName = "app"

// closedSchema is a schema of one table, or two with extra, so an open of
// the wider schema commits its declaration.
func closedSchema(t *testing.T, extra bool) *bolttable.Schema {
	t.Helper()
	s := bolttable.Must(bolttable.NewSchema("app"))
	ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	codec := bolttable.JSON[ownerRowAnswer](bolttable.JSONOptions{})
	bolttable.Must(bolttable.DefineTable(ns, 'i', "items", bolttable.Uint64Key{}, codec, bolttable.TableOptions{ID: "app.items"}))
	if extra {
		bolttable.Must(bolttable.DefineTable(ns, 'e', "extra", bolttable.Uint64Key{}, codec, bolttable.TableOptions{ID: "app.extra"}))
	}
	return s
}

// watchdog bounds each wait a test puts it on, which a correct run ends
// long before; it is never a verdict.
const watchdog = 2 * time.Minute

func deadline(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), watchdog)
	t.Cleanup(cancel)
	return ctx
}

func viewNothing(*bolttable.ReadTx) error { return nil }

var closedArms = []closedArm{
	{name: "after Close", class: bolttable.ClassUnreadable, open: func(t *testing.T) func(context.Context) error {
		st := bolttabletest.NewStore(t, closedSchema(t, false), bolttable.Options{Name: storeName}, nil)
		if err := st.Live.Close(deadline(t)); err != nil {
			t.Fatalf("Close: %v", err)
		}
		return func(ctx context.Context) error { return st.Live.View(ctx, viewNothing) }
	}},
	{name: "during a Reopen's drain", class: bolttable.ClassUnreadable, open: func(t *testing.T) func(context.Context) error {
		st := bolttabletest.NewStore(t, closedSchema(t, false), bolttable.Options{Name: storeName}, nil)
		_, release, err := st.Live.Pin(t.Context())
		if err != nil {
			t.Fatalf("Pin: %v", err)
		}
		reopenCtx := deadline(t)
		reopened := make(chan error, 1)
		go func() { reopened <- st.Live.Reopen(reopenCtx) }()
		t.Cleanup(func() {
			release()
			if err := <-reopened; err != nil {
				t.Errorf("Reopen: %v", err)
			}
		})
		// The pin holds the drain open, so once a call answers ErrClosed
		// every call does until the pin is released.
		for wait := time.NewTimer(watchdog); ; {
			if err := st.Live.View(t.Context(), viewNothing); errors.Is(err, bolttable.ErrClosed) {
				break
			}
			select {
			case <-wait.C:
				t.Fatal("Reopen never started its drain")
			case <-time.After(time.Millisecond):
			}
		}
		return func(ctx context.Context) error { return st.Live.View(ctx, viewNothing) }
	}},
	{name: "after a pin's release", class: bolttable.ClassUnreadable, open: func(t *testing.T) func(context.Context) error {
		st := bolttabletest.NewStore(t, closedSchema(t, false), bolttable.Options{Name: storeName}, nil)
		db, release, err := st.Live.Pin(t.Context())
		if err != nil {
			t.Fatalf("Pin: %v", err)
		}
		release()
		return func(ctx context.Context) error { return db.View(ctx, viewNothing) }
	}},
	{name: "on a Live a failed open closed", class: bolttable.ClassUnwritable, open: func(t *testing.T) func(context.Context) error {
		st := bolttabletest.NewStore(t, closedSchema(t, false), bolttable.Options{Name: storeName}, nil)
		if err := st.Live.Close(deadline(t)); err != nil {
			t.Fatalf("Close: %v", err)
		}
		o := bolttabletest.WithFaults(st.Options, bolttabletest.Faults{AfterMeta: func(bolttabletest.Commit) bool { return true }})
		l, err := bolttable.NewLive(t.Context(), st.Path, closedSchema(t, true), o)
		if err != nil {
			t.Fatalf("NewLive: %v", err)
		}
		t.Cleanup(func() { _ = l.Close(deadline(t)) })
		if err := l.Open(t.Context()); !errors.Is(err, bolttable.ErrCommitUnknown) {
			t.Fatalf("Open = %v, want ErrCommitUnknown", err)
		}
		return func(ctx context.Context) error { return l.View(ctx, viewNothing) }
	}},
	{name: "on a Live a hook's error closed", class: bolttable.ClassDamaged, open: func(t *testing.T) func(context.Context) error {
		setup := func(l *bolttable.Live) error {
			return l.OnOpen(func(_ context.Context, _ *bolttable.DB, r bolttable.Report) error {
				if r.Cause == bolttable.OpenReopen {
					return fmt.Errorf("%w: the index check failed", bolttable.ErrCorrupt)
				}
				return nil
			})
		}
		st := bolttabletest.NewStore(t, closedSchema(t, false), bolttable.Options{Name: storeName}, setup)
		if err := st.Live.Reopen(deadline(t)); !errors.Is(err, bolttable.ErrCorrupt) {
			t.Fatalf("Reopen = %v, want the hook's ErrCorrupt", err)
		}
		return func(ctx context.Context) error { return st.Live.View(ctx, viewNothing) }
	}},
}

// closedAPI serves one Public row listing Owner, on a table listing
// Adapter, whose handler answers call's error.
func closedAPI(t *testing.T, call func(context.Context) error) *httpwire.API {
	t.Helper()
	cat, err := httpwire.NewCatalog()
	if err != nil {
		t.Fatalf("NewCatalog: %v", err)
	}
	table := &httpwire.Table{
		Prefix:  "/api",
		Catalog: cat,
		Endpoints: []httpwire.Endpoint{{
			Name: "items.status", Method: http.MethodGet, Path: "/items/status",
			Summary: "Read the items' status", Description: "Reads the items' status.", Response: reflect.TypeFor[ownerRowAnswer](),
			Access: httpwire.Access{Class: httpwire.Public}, Owners: []*httpwire.Owner{Owner()},
		}},
		Areas:    []httpwire.Area{{Name: "items", Description: "The items the app keeps."}},
		Adapters: []httpwire.AdapterUse{{Adapter: Adapter()}},
	}
	status := func(ctx context.Context, _ httpwire.Call[httpwire.None, httpwire.None, httpwire.None, httpwire.None]) (ownerRowAnswer, error) {
		return ownerRowAnswer{Name: "items"}, call(ctx)
	}
	api, err := httpwire.New(table, []httpwire.Binding{httpwire.Bind("items.status", status)},
		httpwire.WithSchema([]byte(`{"openapi": "3.1.0", "info": {"title": "app", "version": "1"}, "paths": {}}`)))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return api
}

// TestStoreUnavailableDetail holds every ErrClosed answer, served through a
// derived row, to a 503 with NoEffect, Retry-After: 5 and a
// StoreUnavailable naming the open's Name and its class, and nothing more.
func TestStoreUnavailableDetail(t *testing.T) {
	for _, arm := range closedArms {
		t.Run(arm.name, func(t *testing.T) {
			api := closedAPI(t, arm.open(t))
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/items/status", http.NoBody)
			api.ServeHTTP(rec, req.WithContext(httpserver.WithTestAuthority(req.Context(), "example.com")))
			if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "5" {
				t.Errorf("status %d, Retry-After %q; want 503 and 5", rec.Code, rec.Header().Get("Retry-After"))
			}
			env, err := httpwire.DecodeEnvelope(rec.Body.Bytes())
			if err != nil {
				t.Fatalf("DecodeEnvelope(%s): %v", rec.Body, err)
			}
			if env.Code != httpwire.CodeStoreUnavailable || env.RetryAfterMS != 5000 {
				t.Errorf("code %q, retry_after_ms %d; want store_unavailable and 5000", env.Code, env.RetryAfterMS)
			}
			if spec, ok := api.Table().Catalog.Lookup(env.Code); !ok || !spec.NoEffect {
				t.Errorf("%q: catalog spec %+v, %t; want NoEffect", env.Code, spec, ok)
			}
			var members map[string]json.RawMessage
			if err := json.Unmarshal(env.Detail, &members); err != nil {
				t.Fatalf("detail %s: %v", env.Detail, err)
			}
			if got := slices.Sorted(maps.Keys(members)); !slices.Equal(got, []string{"outage", "store"}) {
				t.Errorf("detail members %q, want outage and store alone", got)
			}
			var d StoreUnavailable
			if err := json.Unmarshal(env.Detail, &d); err != nil {
				t.Fatalf("detail %s: %v", env.Detail, err)
			}
			if d.Store != storeName || d.Outage != arm.class || !slices.Contains(d.Outage.Values(), string(d.Outage)) {
				t.Errorf("detail %+v, want store %q and class %q", d, storeName, arm.class)
			}
		})
	}
}

// TestStoreUnavailableBareClosed holds the answer to an ErrClosed with no
// *ClosedError under it, as an app's own wrap gives, to no store name and
// the unreadable class.
func TestStoreUnavailableBareClosed(t *testing.T) {
	e := storeUnavailable(fmt.Errorf("x: %w", bolttable.ErrClosed), time.Time{})
	want := StoreUnavailable{Outage: bolttable.ClassUnreadable}
	if e.Code != httpwire.CodeStoreUnavailable || e.Detail != want {
		t.Errorf("answer %q with %+v; want store_unavailable with %+v", e.Code, e.Detail, want)
	}
}
