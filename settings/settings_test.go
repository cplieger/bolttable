package settings_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	"github.com/cplieger/bolttable/v2/settings"
)

type level string

func (level) Values() []string { return []string{"low", "high"} }

type site struct {
	ID   string          `json:"id"`
	Name string          `json:"name" min:"1" max:"20"`
	URL  string          `json:"url" form:"address"`
	Key  settings.Secret `json:"key" for:"url"`
}

type conf struct {
	Level level           `json:"level"`
	Every int             `json:"every" min:"1" max:"60" form:"minutes"`
	Sites []site          `json:"sites" max:"3"`
	Words map[string]int  `json:"words"`
	Proxy string          `json:"proxy" restart:"true"`
	Token settings.Secret `json:"token"`
}

var def = conf{Level: "low", Every: 15, Proxy: "none"}

type app struct {
	*bolttabletest.Store
	all   *settings.Settings
	conf  *settings.Section[conf]
	saved int
}

func declare(t *testing.T, o settings.Options[conf]) (*bolttable.Schema, *settings.Settings, *settings.Section[conf]) {
	t.Helper()
	s := bolttable.Must(bolttable.NewSchema("app"))
	ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	all := bolttable.Must(settings.New(ns, "app.settings"))
	o.Default, o.About, o.Read, o.Edit = def, "How it looks for things.", "settings.read", "settings.edit"
	return s, all, bolttable.Must(settings.Define(all, "search", o))
}

func start(t *testing.T, o settings.Options[conf]) *app {
	t.Helper()
	a := &app{}
	o.Saved = func(context.Context, *conf, *conf) { a.saved++ }
	s, all, sec := declare(t, o)
	a.all, a.conf, a.Store = all, sec, bolttabletest.NewStore(t, s, bolttable.Options{})
	return a
}

func (a *app) read(t *testing.T) settings.Current[conf] {
	t.Helper()
	c, err := a.conf.Read(t.Context(), a.DB)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (a *app) save(t *testing.T, s settings.Save, v conf) settings.Current[conf] {
	t.Helper()
	c, err := a.conf.Save(t.Context(), a.DB, s, v)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func faults(t *testing.T, err error, want ...string) {
	t.Helper()
	f, _ := errors.AsType[settings.Faults](err)
	got := []string{}
	for _, one := range f {
		got = append(got, one.Path+" "+one.Code)
	}
	if !slices.Equal(got, want) {
		t.Errorf("faults = %q (%v), want %q", got, err, want)
	}
}

func TestSaveReadHistory(t *testing.T) {
	a := start(t, settings.Options[conf]{})
	c := a.read(t)
	if c.Value.Every != 15 || c.Value.Sites == nil || c.By != "" {
		t.Errorf("the default = %+v", c)
	}
	v := c.Shown()
	v.Every, v.Token = 30, settings.NewSecret("t0ken")
	v.Sites = append(v.Sites, site{Name: "one", URL: "http://one", Key: settings.NewSecret("k1")})
	c = a.save(t, settings.Save{By: "ann", Tag: c.Tag}, v)
	if c.Value.Every != 30 || c.Value.Token.Text() != "t0ken" || c.Value.Sites[0].ID == "" || c.By != "ann" || a.saved != 1 {
		t.Errorf("saved = %#v, heard %d", c, a.saved)
	}
	if _, err := a.conf.Save(t.Context(), a.DB, settings.Save{By: "bob", Tag: "default"}, v); !errors.Is(err, settings.ErrStale) {
		t.Errorf("a save over somebody else's = %v, want ErrStale", err)
	}
	tag := c.Tag
	a.Restart(t)
	if c = a.read(t); c.Tag != tag || c.Value.Token.Text() != "t0ken" {
		t.Errorf("after a restart = %#v, want the same tag and secret", c)
	}
	// What was read is sent back: nothing changes, so nothing is written.
	if again := a.save(t, settings.Save{By: "bob", Tag: tag}, c.Shown()); again.Tag != tag || again.By != "ann" {
		t.Errorf("an unchanged save = %+v", again)
	}
	v = c.Shown()
	v.Sites[0].Name, v.Token = "uno", settings.Secret{Clear: true}
	c = a.save(t, settings.Save{By: "bob"}, v)
	if c.Value.Token.Set || c.Value.Sites[0].Key.Text() != "k1" {
		t.Errorf("secrets = %q, %q; want one cleared and one kept", c.Value.Token.Text(), c.Value.Sites[0].Key.Text())
	}
	h, err := a.all.History(t.Context(), a.DB)
	if err != nil || len(h) != 2 || h[0].By != "bob" || h[1].By != "ann" {
		t.Fatalf("History = %+v, %v", h, err)
	}
	b, _ := json.Marshal(h)
	id := c.Value.Sites[0].ID
	for _, want := range []string{`{"path":"every","old":15,"new":30}`, `{"path":"token","secret":true}`, `{"path":"sites[` + id + `].name","old":"one","new":"uno"}`, `"key":{"set":true}`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("the history lacks %s: %s", want, b)
		}
	}
	for _, secret := range []string{"t0ken", "k1"} {
		if strings.Contains(string(b), secret) {
			t.Errorf("the history shows the secret %q", secret)
		}
	}
}

func TestSecretsShowNowhere(t *testing.T) {
	c := conf{Token: settings.NewSecret("t0ken"), Sites: []site{{Key: settings.NewSecret("t0ken")}}}
	var log strings.Builder
	slog.New(slog.NewTextHandler(&log, nil)).Info("x", "c", c, "s", c.Token)
	for _, s := range []string{fmt.Sprint(c), fmt.Sprintf("%+v %#v %s", c, c, c.Token), log.String()} {
		if strings.Contains(s, "t0ken") {
			t.Errorf("printed: %s", s)
		}
	}
}

// TestSecretStaysWithItsAddress: a stored secret never goes to an address
// somebody else typed, in a save, a try and an import alike.
func TestSecretStaysWithItsAddress(t *testing.T) {
	a := start(t, settings.Options[conf]{})
	v := def
	v.Sites = []site{{Name: "one", URL: "http://one", Key: settings.NewSecret("k1")}}
	c := a.save(t, settings.Save{}, v)
	moved := c.Shown()
	moved.Sites[0].URL = "http://evil"
	_, err := a.conf.Save(t.Context(), a.DB, settings.Save{}, moved)
	faults(t, err, "sites[0].key secret_needed")
	_, err = a.conf.Try(t.Context(), a.DB, settings.Save{}, moved)
	faults(t, err, "sites[0].key secret_needed")
	renamed := c.Shown()
	renamed.Sites[0].ID = "other" // a new entry has no stored secret
	_, err = a.conf.Save(t.Context(), a.DB, settings.Save{}, renamed)
	faults(t, err, "sites[0].key secret_needed")
	f, err := a.all.Export(t.Context(), a.DB)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(f)
	if strings.Contains(string(raw), "k1") {
		t.Errorf("the export shows the secret: %s", raw)
	}
	evil := f.Sections["search"]
	evil.Value = json.RawMessage(strings.Replace(string(evil.Value), "http://one", "http://evil", 1))
	in, err := a.all.Import(t.Context(), a.DB, "", settings.SettingsFile{Settings: f.Settings, Sections: map[string]settings.SettingsContent{"search": evil}}, true)
	if err != nil || !slices.Equal(in.Missing, []string{"search.sites[0].key"}) {
		t.Errorf("Import = %+v, %v; want the secret missing", in, err)
	}
	// Who may see to it keeps the secret on purpose, and again trying writes nothing.
	got, err := a.conf.Try(t.Context(), a.DB, settings.Save{KeepSecrets: true}, moved)
	if err != nil || got.Sites[0].Key.Text() != "k1" {
		t.Errorf("Try with KeepSecrets = %v", err)
	}
	if now := a.read(t); now.Tag != c.Tag {
		t.Error("a try wrote something")
	}
	if c = a.save(t, settings.Save{KeepSecrets: true}, moved); c.Value.Sites[0].Key.Text() != "k1" {
		t.Error("KeepSecrets lost the secret")
	}
}

func TestRefusals(t *testing.T) {
	refused := errors.New("nobody could sign in any more")
	asked := 0
	o := settings.Options[conf]{
		Check: func(_ context.Context, _, next *conf) []settings.Fault {
			if asked++; next.Proxy == "dead" {
				return []settings.Fault{{Path: "proxy", Code: "no_answer"}}
			}
			return nil
		},
		Within: func(_ context.Context, _ *bolttable.Tx, _, next *conf) error {
			if next.Every == 13 {
				return refused
			}
			return nil
		},
		Fix: func(v *conf) []string { v.Level = "high"; return []string{"level"} },
	}
	a := start(t, o)
	if c := a.read(t); c.Value.Level != "high" || !slices.Equal(c.Fixed, []string{"level"}) {
		t.Errorf("the fixed field = %+v", c)
	}
	v := a.read(t).Value
	v.Level, v.Every = "medium", 0
	v.Sites = []site{{ID: "a", Name: ""}, {ID: "a", Name: "two"}}
	_, err := a.conf.Save(t.Context(), a.DB, settings.Save{}, v)
	faults(t, err, "sites[1].id repeated", "level fixed", "level not_allowed", "every out_of_range", "sites[0].name out_of_range")
	if asked != 0 {
		t.Error("Check was asked about a value outside its limits")
	}
	v = a.read(t).Value
	v.Proxy = "dead"
	_, err = a.conf.Save(t.Context(), a.DB, settings.Save{}, v)
	faults(t, err, "proxy no_answer")
	v.Proxy, v.Every = "none", 13
	if _, err = a.conf.Save(t.Context(), a.DB, settings.Save{}, v); !errors.Is(err, refused) {
		t.Errorf("Save = %v, want the rule's refusal", err)
	}
	if h, err := a.all.History(t.Context(), a.DB); err != nil || len(h) != 0 || a.saved != 0 {
		t.Errorf("after refusals: history %v, heard %d, %v", h, a.saved, err)
	}
}

func TestImportIsOneSave(t *testing.T) {
	a := start(t, settings.Options[conf]{})
	v := def
	v.Every, v.Token = 20, settings.NewSecret("t0ken")
	a.save(t, settings.Save{}, v)
	f, err := a.all.Export(t.Context(), a.DB)
	if err != nil {
		t.Fatal(err)
	}
	v.Every = 40
	a.save(t, settings.Save{}, v)
	before := a.read(t)
	in, err := a.all.Import(t.Context(), a.DB, "ann", f, true)
	if err != nil || len(in.Changes) != 1 || in.Changes[0].Path != "search.every" || len(in.Missing) != 0 || a.read(t).Tag != before.Tag {
		t.Errorf("a dry import = %+v, %v", in, err)
	}
	if _, err = a.all.Import(t.Context(), a.DB, "ann", f, false); err != nil {
		t.Fatal(err)
	}
	if c := a.read(t); c.Value.Every != 20 || c.Value.Token.Text() != "t0ken" || c.By != "ann" {
		t.Errorf("imported = %#v", c)
	}
	fresh := start(t, settings.Options[conf]{})
	in, err = fresh.all.Import(t.Context(), fresh.DB, "ann", f, false)
	if err != nil || !slices.Equal(in.Missing, []string{"search.token"}) || fresh.read(t).Value.Every != 20 {
		t.Errorf("into a new app = %+v, %v", in, err)
	}
	f.Sections["other"] = settings.SettingsContent{Form: 1}
	if _, err = a.all.Import(t.Context(), a.DB, "", f, true); err == nil {
		t.Error("an unknown section was passed over")
	}
}

// TestRewrite: a sealed secret gets its new form, and an open form of the
// page stays valid.
func TestRewrite(t *testing.T) {
	a := start(t, settings.Options[conf]{})
	again := func(v *conf) error { v.Token = settings.NewSecret("new:" + v.Token.Text()); return nil }
	rewrite := func(tx *bolttable.Tx) error { return a.conf.Rewrite(tx, again) }
	if err := a.DB.Update(t.Context(), rewrite); err != nil || a.read(t).Tag != "default" {
		t.Errorf("with the default alone: %v", err)
	}
	v := def
	v.Token = settings.NewSecret("t0ken")
	c := a.save(t, settings.Save{}, v)
	if err := a.DB.Update(t.Context(), rewrite); err != nil {
		t.Fatal(err)
	}
	h, err := a.all.History(t.Context(), a.DB)
	if now := a.read(t); err != nil || now.Value.Token.Text() != "new:t0ken" || now.Tag != c.Tag || len(h) != 1 {
		t.Errorf("rewritten = %q, tag kept %v, %d history entries, %v", now.Value.Token.Text(), now.Tag == c.Tag, len(h), err)
	}
}

func TestHistoryKeeps200(t *testing.T) {
	a := start(t, settings.Options[conf]{})
	v := def
	for i := range 203 {
		v.Words = map[string]int{"n": i + 1}
		a.save(t, settings.Save{}, v)
	}
	h, err := a.all.History(t.Context(), a.DB)
	if err != nil || len(h) != 200 || !strings.Contains(string(h[0].Changes[0].New), "203") {
		t.Errorf("%d entries, %v", len(h), err)
	}
}

// conf2 has one field more, one gone and one in another unit.
type conf2 struct {
	Level   level           `json:"level"`
	Seconds int             `json:"seconds" min:"60" max:"3600"`
	Sites   []site          `json:"sites" max:"3"`
	Words   map[string]int  `json:"words"`
	Token   settings.Secret `json:"token"`
	Colour  string          `json:"colour"`
}

func TestOlderForms(t *testing.T) {
	a := start(t, settings.Options[conf]{})
	v := def
	v.Every, v.Token = 20, settings.NewSecret("t0ken")
	a.save(t, settings.Save{By: "ann"}, v)
	old, err := a.all.Export(t.Context(), a.DB)
	if err != nil {
		t.Fatal(err)
	}
	next := func(step bool) (*bolttable.Schema, *settings.Settings, *settings.Section[conf2]) {
		s := bolttable.Must(bolttable.NewSchema("app"))
		ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
		all := bolttable.Must(settings.New(ns, "app.settings"))
		sec := bolttable.Must(settings.Define(all, "search", settings.Options[conf2]{Default: conf2{Level: "low", Seconds: 900, Colour: "blue"}, Form: 2}))
		if step {
			if err := settings.Step(sec, 1, def, func(c conf) (conf2, error) {
				return conf2{Level: c.Level, Seconds: c.Every * 60, Sites: c.Sites, Words: c.Words, Token: c.Token, Colour: "blue"}, nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		return s, all, sec
	}
	crashed := func() {
		bolttabletest.Crash(t, a.DB)
	}
	crashed()
	s, _, _ := next(false)
	if _, err := bolttable.Open(t.Context(), a.Path, s, bolttable.Options{Name: "app"}); !errors.Is(err, bolttable.ErrUpgradeBlocked) {
		t.Fatalf("a forgotten step = %v, want the file refused", err)
	}
	s, all, sec := next(true)
	db, err := bolttable.Open(t.Context(), a.Path, s, bolttable.Options{Name: "app"})
	if err != nil {
		t.Fatal(err)
	}
	a.DB = db // closed by the kit
	c, err := sec.Read(t.Context(), db)
	if err != nil || c.Value.Seconds != 1200 || c.Value.Token.Text() != "t0ken" || c.Value.Colour != "blue" || c.By != "ann" {
		t.Errorf("after the update = %#v, %v", c, err)
	}
	c.Value.Seconds = 60
	if _, err := sec.Save(t.Context(), db, settings.Save{}, c.Value); err != nil {
		t.Fatal(err)
	}
	if _, err := all.Import(t.Context(), db, "", old, false); err != nil {
		t.Fatal(err)
	}
	if c, err = sec.Read(t.Context(), db); err != nil || c.Value.Seconds != 1200 || c.Value.Token.Text() != "t0ken" {
		t.Errorf("an old export = %#v, %v", c, err)
	}
}

type wider struct {
	conf
	Limit int `json:"limit"`
}

// TestNewFieldHasItsDefault: a field a later version adds needs no step, and
// reads as its default in a stored section and in an old export.
func TestNewFieldHasItsDefault(t *testing.T) {
	a := start(t, settings.Options[conf]{})
	v := def
	v.Every = 20
	a.save(t, settings.Save{}, v)
	old, _ := a.all.Export(t.Context(), a.DB)
	bolttabletest.Crash(t, a.DB)
	s := bolttable.Must(bolttable.NewSchema("app"))
	ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	all := bolttable.Must(settings.New(ns, "app.settings"))
	sec := bolttable.Must(settings.Define(all, "search", settings.Options[wider]{Default: wider{conf: def, Limit: 7}}))
	db, err := bolttable.Open(t.Context(), a.Path, s, bolttable.Options{Name: "app"})
	if err != nil {
		t.Fatal(err)
	}
	a.DB = db
	if c, err := sec.Read(t.Context(), db); err != nil || c.Value.Limit != 7 || c.Value.Every != 20 {
		t.Errorf("= %+v, %v", c, err)
	}
	if _, err := all.Import(t.Context(), db, "", old, false); err != nil {
		t.Error(err)
	}
	if c, err := sec.Read(t.Context(), db); err != nil || c.Value.Limit != 7 {
		t.Errorf("after an old export = %+v, %v", c, err)
	}
}

func TestDescription(t *testing.T) {
	_, all, _ := declare(t, settings.Options[conf]{})
	d := all.Sections()
	if len(d) != 1 || d[0].Edit != "settings.edit" {
		t.Fatalf("Sections = %+v", d)
	}
	b, _ := json.Marshal(d[0].Fields)
	for _, want := range []string{
		`{"path":"level","kind":"choice","allowed":["low","high"],"default":"low"}`,
		`{"path":"every","kind":"minutes","min":1,"max":60,"default":15}`,
		`{"path":"sites","kind":"list","max":3,"default":[]}`, `{"path":"sites[].url","kind":"address"}`,
		`{"path":"sites[].key","kind":"secret","for":["url"]}`, `{"path":"proxy","kind":"text","default":"none","restart":true}`,
	} {
		if !strings.Contains(string(b), want) {
			t.Errorf("the description lacks %s:\n%s", want, b)
		}
	}
}

func TestDefineRefuses(t *testing.T) {
	s := bolttable.Must(bolttable.NewSchema("app"))
	all := bolttable.Must(settings.New(bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"})), "app.settings"))
	type omits struct {
		A int `json:"a,omitempty"`
	}
	type points struct {
		A settings.Secret `json:"a" for:"b"`
	}
	type limited struct {
		A int `json:"a" min:"1"`
	}
	type circles struct {
		A settings.Secret `json:"a" for:"a"`
	}
	_, a := settings.Define(all, "a", settings.Options[omits]{})
	_, b := settings.Define(all, "b", settings.Options[points]{})
	_, c := settings.Define(all, "c", settings.Options[limited]{})
	_, d := settings.Define(all, "d", settings.Options[int]{})
	_, e := settings.Define(all, "e", settings.Options[circles]{})
	for i, err := range []error{a, b, c, d, e} {
		if err == nil {
			t.Errorf("declaration %d passed", i)
		}
	}
	_ = reflect.TypeFor[omits]()
}

// TestSecretsInAMap: a secret that is an element of a map or a list, and no
// field, stays when an answer is sent back; in a list without ids nobody can
// tell which one it was, so it is asked for.
func TestSecretsInAMap(t *testing.T) {
	type tokens struct {
		By   map[string]settings.Secret `json:"by"`
		List []settings.Secret          `json:"list"`
	}
	s := bolttable.Must(bolttable.NewSchema("app"))
	ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	all := bolttable.Must(settings.New(ns, "app.settings"))
	sec := bolttable.Must(settings.Define(all, "tokens", settings.Options[tokens]{About: "Tokens.", Read: "r", Edit: "e"}))
	st := bolttabletest.NewStore(t, s, bolttable.Options{})
	c, err := sec.Save(t.Context(), st.DB, settings.Save{}, tokens{By: map[string]settings.Secret{"a": settings.NewSecret("t0ken")}})
	if err != nil {
		t.Fatal(err)
	}
	back := c.Shown()
	back.By["b"] = settings.NewSecret("other")
	if c, err = sec.Save(t.Context(), st.DB, settings.Save{}, back); err != nil {
		t.Fatal(err)
	}
	if a, b := c.Value.By["a"], c.Value.By["b"]; a.Text() != "t0ken" || b.Text() != "other" {
		t.Errorf("the tokens after a save of what was shown: %q, %q", a.Text(), b.Text())
	}
	back = c.Shown()
	back.List = []settings.Secret{{Set: true}}
	_, err = sec.Save(t.Context(), st.DB, settings.Save{}, back)
	faults(t, err, "list[0] secret_needed")
}

// TestFixedFieldKeepsWhatAPersonSet: what the environment fixes is shown and
// never stored, so the person's own value counts again without it.
func TestFixedFieldKeepsWhatAPersonSet(t *testing.T) {
	fixed := false
	a := start(t, settings.Options[conf]{Fix: func(v *conf) []string {
		if !fixed {
			return nil
		}
		v.Every = 9
		return []string{"every"}
	}})
	v := def
	v.Every = 5
	a.save(t, settings.Save{}, v)
	fixed = true
	v = a.read(t).Value
	v.Proxy = "changed"
	if c := a.save(t, settings.Save{}, v); c.Value.Every != 9 || c.Value.Proxy != "changed" {
		t.Errorf("under the environment: %+v", c.Value)
	}
	fixed = false
	if c := a.read(t); c.Value.Every != 5 || c.Value.Proxy != "changed" {
		t.Errorf("without the environment: every %d, proxy %q; want 5 and changed", c.Value.Every, c.Value.Proxy)
	}
}

// TestFromCopy: the settings of a copy come back as they were, secrets and
// all, in one save with its history, and nothing else does.
func TestFromCopy(t *testing.T) {
	refuse, fixed := error(nil), false
	declare2 := func() (*bolttable.Schema, *settings.Settings, *settings.Section[conf], *settings.Section[conf], *bolttable.Table[uint64, site]) {
		s, all, sec := declare(t, settings.Options[conf]{
			Within: func(context.Context, *bolttable.Tx, *conf, *conf) error { return refuse },
			Fix: func(v *conf) []string {
				if !fixed {
					return nil
				}
				v.Every = 9
				return []string{"every"}
			},
		})
		more := bolttable.Must(settings.Define(all, "more", settings.Options[conf]{Default: def}))
		ns := bolttable.Must(s.Namespace("data", bolttable.NamespaceOptions{ID: "app.data"}))
		return s, all, sec, more, bolttable.Must(bolttable.DefineTable(ns, "data", bolttable.Uint64Key{}, bolttable.JSON[site](), bolttable.TableOptions{ID: "app.rows"}))
	}
	put := func(st *bolttabletest.Store, data *bolttable.Table[uint64, site], name string) {
		t.Helper()
		if err := st.DB.Update(t.Context(), func(tx *bolttable.Tx) error { return data.Put(tx, 1, &site{Name: name}) }); err != nil {
			t.Fatal(err)
		}
	}
	s, _, sec, _, data := declare2()
	st := bolttabletest.NewStore(t, s, bolttable.Options{})
	v := def
	v.Every, v.Token = 20, settings.NewSecret("t0ken")
	v.Sites = []site{{Name: "one", URL: "http://one", Key: settings.NewSecret("k1")}}
	if _, err := sec.Save(t.Context(), st.DB, settings.Save{By: "ann"}, v); err != nil {
		t.Fatal(err)
	}
	put(st, data, "of then")
	cp := filepath.Join(t.TempDir(), "copy.db")
	c, err := st.DB.CopyTo(t.Context(), cp)
	if err != nil {
		t.Fatal(err)
	}
	saved := []string{}
	for _, x := range c.Tables {
		if x.Records > 0 {
			saved = append(saved, x.ID)
		}
	}
	if !slices.Equal(saved, []string{"app.rows", "app.settings.history", "app.settings.search"}) {
		t.Errorf("the copy holds records of %q", saved)
	}

	// A new machine with settings of its own.
	s, all, sec, more, data := declare2()
	st = bolttabletest.NewStore(t, s, bolttable.Options{})
	put(st, data, "of now")
	now := def
	now.Every, now.Proxy, now.Sites = 30, "mine", []site{{Name: "two", URL: "http://two", Key: settings.NewSecret("k2")}}
	if _, err = sec.Save(t.Context(), st.DB, settings.Save{By: "bob"}, now); err != nil {
		t.Fatal(err)
	}
	if _, err = more.Save(t.Context(), st.DB, settings.Save{By: "bob"}, now); err != nil {
		t.Fatal(err)
	}
	dry, err := all.FromCopy(t.Context(), st.DB, "cem", cp, true)
	if err != nil || len(dry.Changes) == 0 || len(dry.Missing) != 0 {
		t.Fatalf("a dry run = %+v, %v", dry, err)
	}
	if raw, _ := json.Marshal(dry); strings.Contains(string(raw), "t0ken") || strings.Contains(string(raw), "k1") {
		t.Errorf("the answer shows a secret: %s", raw)
	}
	refuse = errors.New("the rule")
	if _, err = all.FromCopy(t.Context(), st.DB, "cem", cp, false); !errors.Is(err, refuse) {
		t.Errorf("FromCopy = %v, want the refusal of Within", err)
	}
	refuse = nil
	if got, err := sec.Read(t.Context(), st.DB); err != nil || got.Value.Every != 30 {
		t.Errorf("after a dry run and a refusal: %+v, %v", got.Value, err)
	}
	fixed = true
	if _, err = all.FromCopy(t.Context(), st.DB, "cem", cp, false); err != nil {
		t.Fatal(err)
	}
	if got, err := sec.Read(t.Context(), st.DB); err != nil || got.Value.Every != 9 {
		t.Errorf("under the environment: every %d, %v; want 9", got.Value.Every, err)
	}
	fixed = false
	got, err := sec.Read(t.Context(), st.DB)
	if err != nil || got.By != "cem" || got.Value.Every != 20 || got.Value.Proxy != "none" || got.Value.Token.Text() != "t0ken" || len(got.Value.Sites) != 1 || got.Value.Sites[0].Key.Text() != "k1" {
		t.Errorf("the section = %+v by %s, %v; want it as in the copy", got.Value, got.By, err)
	}
	if other, err := more.Read(t.Context(), st.DB); err != nil || other.By != "bob" || other.Value.Every != 30 {
		t.Errorf("a section the copy has no record of = %+v by %s, %v; want it left alone", other.Value, other.By, err)
	}
	if h, err := all.History(t.Context(), st.DB); err != nil || len(h) != 3 || h[0].By != "cem" || h[0].Section != "search" {
		t.Errorf("history = %+v, %v; want one more entry", h, err)
	}
	if err := st.DB.View(t.Context(), func(r *bolttable.ReadTx) error {
		x, _, err := data.Get(r, 1)
		if x.Name != "of now" {
			t.Errorf("the app's own record = %q, want it left alone", x.Name)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if again, err := all.FromCopy(t.Context(), st.DB, "cem", cp, false); err != nil || len(again.Changes) != 0 {
		t.Errorf("once more = %+v, %v; want nothing to change", again, err)
	}
}

// TestFromAnOlderCopy: a copy of an earlier form goes through its steps.
func TestFromAnOlderCopy(t *testing.T) {
	a := start(t, settings.Options[conf]{})
	v := def
	v.Every, v.Token = 20, settings.NewSecret("t0ken")
	a.save(t, settings.Save{By: "ann"}, v)
	cp := filepath.Join(t.TempDir(), "copy.db")
	if _, err := a.DB.CopyTo(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	s := bolttable.Must(bolttable.NewSchema("app"))
	ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	all := bolttable.Must(settings.New(ns, "app.settings"))
	sec := bolttable.Must(settings.Define(all, "search", settings.Options[conf2]{Default: conf2{Level: "low", Seconds: 900, Colour: "blue"}, Form: 2}))
	if err := settings.Step(sec, 1, def, func(c conf) (conf2, error) {
		return conf2{Level: c.Level, Seconds: c.Every * 60, Token: c.Token, Colour: "red"}, nil
	}); err != nil {
		t.Fatal(err)
	}
	st := bolttabletest.NewStore(t, s, bolttable.Options{})
	if _, err := all.FromCopy(t.Context(), st.DB, "", cp, false); err != nil {
		t.Fatal(err)
	}
	if c, err := sec.Read(t.Context(), st.DB); err != nil || c.Value.Seconds != 1200 || c.Value.Token.Text() != "t0ken" || c.Value.Colour != "red" {
		t.Errorf("after the older copy = %+v, %v", c.Value, err)
	}
}

// TestFirstSaveOfTheDefault: whoever is content with the default has decided
// so, which the section says from then on; nothing changed, so the history has
// no entry, and later saves without a change write nothing.
func TestFirstSaveOfTheDefault(t *testing.T) {
	a := start(t, settings.Options[conf]{})
	c := a.read(t)
	if c.Tag != "default" || c.By != "" {
		t.Errorf("before: tag %q by %q", c.Tag, c.By)
	}
	first := a.save(t, settings.Save{By: "ann", Tag: c.Tag}, c.Shown())
	if first.By != "ann" || first.At.IsZero() || first.Tag == "default" {
		t.Errorf("after the first save: by %q at %v, tag %q", first.By, first.At, first.Tag)
	}
	if again := a.save(t, settings.Save{By: "bob"}, first.Shown()); again.By != "ann" || again.Tag != first.Tag {
		t.Errorf("after a save without a change: by %q, tag %q", again.By, again.Tag)
	}
	if h, err := a.all.History(t.Context(), a.DB); err != nil || len(h) != 0 {
		t.Errorf("history = %+v, %v; want none", h, err)
	}
	v := first.Value
	v.Every = 0
	_, err := a.conf.Save(t.Context(), a.DB, settings.Save{}, v)
	faults(t, err, "every out_of_range")
}

// TestSecretForASecretAddress: a key can belong to an address that is a secret
// itself, in an entry of a list as well. It stays while the address does, and is
// asked for as soon as somebody types another address, which nobody can see.
func TestSecretForASecretAddress(t *testing.T) {
	// The key stands before and after the address it is for.
	type way struct {
		ID      string          `json:"id"`
		Before  settings.Secret `json:"before" for:"address"`
		Address settings.Secret `json:"address"`
		After   settings.Secret `json:"after" for:"address"`
	}
	type ways struct {
		To []way `json:"to"`
	}
	s := bolttable.Must(bolttable.NewSchema("app"))
	ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	all := bolttable.Must(settings.New(ns, "app.settings"))
	sec := bolttable.Must(settings.Define(all, "ways", settings.Options[ways]{About: "Where to.", Read: "r", Edit: "e"}))
	st := bolttabletest.NewStore(t, s, bolttable.Options{})
	c, err := sec.Save(t.Context(), st.DB, settings.Save{}, ways{To: []way{{Address: settings.NewSecret("https://one/key"), Before: settings.NewSecret("k1"), After: settings.NewSecret("k2")}}})
	if err != nil {
		t.Fatal(err)
	}
	whole := func(c settings.Current[ways], address string) {
		t.Helper()
		if w := c.Value.To[0]; w.Address.Text() != address || w.Before.Text() != "k1" || w.After.Text() != "k2" {
			t.Errorf("the way = %q, %q, %q; want %q with its keys", w.Address.Text(), w.Before.Text(), w.After.Text(), address)
		}
	}
	for name, change := range map[string]func(*way){
		"as it was shown":        func(*way) {},
		"left out":               func(w *way) { w.Address, w.Before, w.After = settings.Secret{}, settings.Secret{}, settings.Secret{} },
		"the same address typed": func(w *way) { w.Address = settings.NewSecret("https://one/key") },
	} {
		back := c.Shown()
		change(&back.To[0])
		got, err := sec.Save(t.Context(), st.DB, settings.Save{}, back)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		whole(got, "https://one/key")
	}
	for name, address := range map[string]settings.Secret{"another": settings.NewSecret("https://evil"), "none": {Clear: true}} {
		back := c.Shown()
		back.To[0].Address = address
		_, err := sec.Save(t.Context(), st.DB, settings.Save{}, back)
		faults(t, err, "to[0].before secret_needed", "to[0].after secret_needed")
		if _, err = sec.Try(t.Context(), st.DB, settings.Save{}, back); err == nil {
			t.Errorf("a try with %s address got the stored keys", name)
		}
	}
	back := c.Shown()
	back.To[0].Address, back.To[0].Before, back.To[0].After = settings.NewSecret("https://two"), settings.NewSecret("k1"), settings.NewSecret("k2")
	if c, err = sec.Save(t.Context(), st.DB, settings.Save{}, back); err != nil {
		t.Fatal(err)
	}
	whole(c, "https://two")
}

// TestTryOfItsOwn: Options.Try runs in a try, with the stored secrets and what
// was stored, and only for a value that Check lets through; a save never runs it.
func TestTryOfItsOwn(t *testing.T) {
	type seen struct{ old, next, key string }
	var tried []seen
	var no []settings.Fault
	checks := 0
	a := start(t, settings.Options[conf]{
		Check: func(_ context.Context, _, next *conf) []settings.Fault {
			checks++
			if next.Proxy == "dead" {
				return []settings.Fault{{Path: "proxy", Code: "no_answer"}}
			}
			return nil
		},
		Try: func(_ context.Context, old, next *conf) []settings.Fault {
			tried = append(tried, seen{old.Proxy, next.Proxy, next.Token.Text()})
			return no
		},
	})
	v := def
	v.Token = settings.NewSecret("t0ken")
	c := a.save(t, settings.Save{}, v)
	next := c.Shown()
	next.Proxy = "new"
	got, err := a.conf.Try(t.Context(), a.DB, settings.Save{}, next)
	if err != nil || got.Token.Text() != "t0ken" || len(tried) != 1 || tried[0] != (seen{"none", "new", "t0ken"}) {
		t.Errorf("Try = %+v, %v, and Options.Try saw %+v", got, err, tried)
	}
	no = []settings.Fault{{Path: "token", Code: "key_refused"}}
	_, err = a.conf.Try(t.Context(), a.DB, settings.Save{}, next)
	faults(t, err, "token key_refused")
	next.Proxy = "dead"
	_, err = a.conf.Try(t.Context(), a.DB, settings.Save{}, next)
	faults(t, err, "proxy no_answer")
	next.Proxy = "new"
	if c = a.save(t, settings.Save{}, next); c.Value.Proxy != "new" {
		t.Errorf("a save that a try would refuse = %+v", c.Value)
	}
	if len(tried) != 2 || checks != 5 {
		t.Errorf("Options.Try ran %d times and Check %d times, want 2 and 5", len(tried), checks)
	}
}
