package snapshot

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
)

// resolveWant is what Resolve leaves of a blocked case.
type resolveWant struct {
	// after is each part's files after, where they change.
	after map[string]string
	// kept are the parts the kept record names; nil: no kept record.
	kept []string
	// parts are the parts whose files Resolve finished.
	parts []string
	// blocked, when set, are the paths the case's state still names, with
	// the tree unchanged.
	blocked []string
}

// newData is the data part finished: the new file live, the old one kept.
var newData = map[string]string{partData: "new data/-/old data"}

// resolveWants is Resolve's result for each blocked case.
var resolveWants = map[string]resolveWant{
	"stray pre-import":                          {kept: []string{partData}},
	"stray pre-import beside staging":           {kept: []string{partSettings}},
	"stray pre-import beside a kept record":     {kept: []string{partSettings, partData}},
	"marker not JSON":                           {after: newData, kept: []string{partData}, parts: []string{partData}},
	"marker cut short":                          {after: newData, kept: []string{partData}, parts: []string{partData}},
	"marker over 64 KiB":                        {after: newData, kept: []string{partData}, parts: []string{partData}},
	"marker with an unknown member":             {after: newData, kept: []string{partData}, parts: []string{partData}},
	"marker of another format":                  {after: newData, kept: []string{partData}, parts: []string{partData}},
	"marker of an unknown operation":            {after: newData, kept: []string{partData}, parts: []string{partData}},
	"marker whose files are not its parts":      {after: newData, kept: []string{partData}, parts: []string{partData}},
	"marker without an id":                      {after: newData, kept: []string{partData}, parts: []string{partData}},
	"import marker naming a kept generation":    {after: newData, kept: []string{partData}, parts: []string{partData}},
	"marker not JSON beside a kept file":        {blocked: []string{"data.pre-import"}},
	"kept record not JSON":                      {kept: []string{partData}},
	"revert marker naming no kept generation":   {kept: []string{partData}},
	"keep marker with a file nothing set aside": {kept: []string{partData}},
	"kept record of a revert":                   {kept: []string{partData}},
	"unmatched live file": {
		after: map[string]string{partSettings: "new settings/-/old settings"},
		kept:  []string{partSettings}, parts: []string{partSettings},
	},
	"live file gone with its staged file":       {blocked: []string{"data.import"}},
	"kept file beside a staged file of no live": {blocked: []string{"data.pre-import"}},
	"finish onto an existing kept file":         {blocked: []string{"data.pre-import"}},
	"finish onto an existing live file":         {blocked: []string{"data"}},
	"path outside Paths":                        {blocked: []string{"data.import"}},
	"kept record outside Paths":                 {},
	"kept record of another operation":          {after: newData, kept: []string{partData}, parts: []string{partData}},
	"unchosen part's pre-import beside a marker": {
		after: map[string]string{partSettings: "new settings/-/old settings"},
		kept:  []string{partSettings, partData}, parts: []string{partSettings},
	},
	"unchosen part's staged file beside a marker": {
		after: map[string]string{partSettings: "new settings/-/old settings"},
		kept:  []string{partSettings}, parts: []string{partSettings},
	},
	"revert marker of another kept generation":              {kept: []string{partData}},
	"keep marker naming other files than its generation":    {kept: []string{partSettings, partData}},
	"staged file beside a revert marker":                    {kept: []string{partData}},
	"unnamed pre-import beside a keep marker":               {kept: []string{partSettings, partData}},
	"reverted file with neither its kept nor its live file": {},
}

// blockedPath is a resolveWant.blocked name as a path: "data" is the data
// file, "data.pre-import" its kept file.
func (f *stateFixture) blockedPath(name string) string {
	switch name {
	case partData:
		return f.resolved.Data
	case "data.pre-import":
		return preImportName(f.resolved.Data)
	case "data.import":
		return stagedName(f.resolved.Data)
	}
	panic("unknown blocked path " + name)
}

// newestPreImport is the newest modification time of the kept files
// present.
func (f *stateFixture) newestPreImport(t *testing.T) time.Time {
	t.Helper()
	var newest time.Time
	for _, part := range partOrder {
		info, err := os.Lstat(preImportName(f.resolved.live(part)))
		if err != nil {
			continue
		}
		if info.ModTime().After(newest) {
			newest = info.ModTime()
		}
	}
	return newest
}

// wantResolveRecord fails t unless the kept record is Resolve's naming
// kept, or absent for nil, and Kept() names the same generation.
func (f *stateFixture) wantResolveRecord(t *testing.T, files *Files, kept []string) {
	t.Helper()
	k, ok := files.Kept()
	if kept == nil {
		assertAbsent(t, f.resolved.Kept)
		if ok {
			t.Errorf("Kept() = %+v, want none", k)
		}
		return
	}
	raw, err := os.ReadFile(f.resolved.Kept)
	if err != nil {
		t.Fatalf("the kept record: %v", err)
	}
	m, err := parseMarker(raw)
	if err != nil {
		t.Fatalf("the kept record does not parse: %v", err)
	}
	started := f.newestPreImport(t)
	if m.Op != opImport || m.Kind != kindResolve || !slices.Equal(m.Parts, kept) || !m.Started.Equal(started) {
		t.Errorf("the kept record = %+v, want a resolve's naming %q, started %v", m, kept, started)
	}
	if !f.resolved.names(m) {
		t.Errorf("the kept record names other paths: %+v", m.Files)
	}
	if !ok || k.Op != kindResolve || !slices.Equal(k.Parts, kept) || !k.Started.Equal(started) || len(k.Missing) > 0 {
		t.Errorf("Kept() = %+v, %v; want a resolve's naming %q", k, ok, kept)
	}
}

func TestResolveFromEachBlockedState(t *testing.T) {
	for name, c := range blockedCases {
		want, ok := resolveWants[name]
		if !ok {
			t.Errorf("no resolve result for the blocked case %q", name)
			continue
		}
		t.Run(name, func(t *testing.T) {
			f := newStateFixture(t)
			c.setup(t, f)
			before := map[string]string{}
			for _, part := range partOrder {
				before[part] = f.state(t, part)
			}
			tree := scanTree(t, f.dir)
			files := recoverFixture(t, f.paths)

			o, err := files.Resolve()
			if err != nil {
				t.Fatalf("Resolve = %v", err)
			}
			if want.blocked != nil {
				paths := make([]string, 0, len(want.blocked))
				for _, n := range want.blocked {
					paths = append(paths, f.blockedPath(n))
				}
				if o.Blocked == nil || o.Blocked.State != c.state || !slices.Equal(o.Blocked.Paths, paths) {
					t.Errorf("Outcome = %+v, want %s still blocked naming %q", o, c.state, paths)
				}
				if after := scanTree(t, f.dir); !maps.Equal(tree, after) {
					t.Errorf("Resolve touched the tree of a finish it cannot make:\nbefore %v\nafter  %v", tree, after)
				}
				if err := files.Close(); err != nil {
					t.Fatal(err)
				}
				again := recoverFixture(t, f.paths)
				if b := again.Outcome().Blocked; b == nil || b.State != c.state {
					t.Errorf("the next start's Blocked = %v, want %s", b, c.state)
				}
				if after := scanTree(t, f.dir); !maps.Equal(tree, after) {
					t.Errorf("the next start touched the tree:\nbefore %v\nafter  %v", tree, after)
				}
				return
			}
			if o.Blocked != nil || o.Op != opResolve || !o.Committed || o.Started.IsZero() || !slices.Equal(o.Parts, want.parts) {
				t.Errorf("Outcome = %+v, want a resolve finishing %q", o, want.parts)
			}
			if got := files.Outcome(); got.Blocked != nil || got.Op != opResolve {
				t.Errorf("Files.Outcome() = %+v, want the resolve", got)
			}
			for _, part := range partOrder {
				w, changed := want.after[part]
				if !changed {
					w = before[part]
				}
				if got := f.state(t, part); got != w {
					t.Errorf("the %s files are %s, want %s", part, got, w)
				}
			}
			assertAbsent(t, f.resolved.Marker)
			f.wantResolveRecord(t, files, want.kept)
			for _, part := range partOrder {
				assertLocked(t, f.paths.live(part))
			}

			if err := files.Close(); err != nil {
				t.Fatal(err)
			}
			again := recoverFixture(t, f.paths)
			if b := again.Outcome().Blocked; b != nil {
				t.Errorf("the next start is blocked: %v", b)
			}
			k, ok := again.Kept()
			if ok != (want.kept != nil) || !slices.Equal(k.Parts, want.kept) {
				t.Errorf("the next start's Kept() = %+v, %v; want %q", k, ok, want.kept)
			}
		})
	}
}

func TestResolveRemovesOrphanLocks(t *testing.T) {
	f := newStateFixture(t)
	put(t, f.resolved.Data, "live data")
	pre := preImportName(f.resolved.Data)
	put(t, pre, "old data")
	put(t, lockName(pre), "")
	orphanStaged := lockName(stagedName(f.resolved.Settings))
	orphanKept := lockName(preImportName(f.resolved.Accounts))
	put(t, orphanStaged, "")
	put(t, orphanKept, "")
	staged := stagedName(f.resolved.Accounts)
	put(t, staged, "staged accounts")
	put(t, lockName(staged), "")
	files := recoverFixture(t, f.paths)
	if b := files.Outcome().Blocked; b == nil || b.State != stateStrayPreImport {
		t.Fatalf("Outcome().Blocked = %v, want stray_pre_import", b)
	}

	if _, err := files.Resolve(); err != nil {
		t.Fatal(err)
	}
	assertAbsent(t, orphanStaged, orphanKept)
	assertPresent(t, lockName(pre), staged, lockName(staged))
	for _, part := range partOrder {
		assertPresent(t, lockName(f.resolved.live(part)))
	}
}

func TestResolveFinishFailedAtStart(t *testing.T) {
	t.Run("a rename fault fixed", func(t *testing.T) {
		f := newStateFixture(t)
		all := []string{partAccounts, partSettings, partData}
		raw := f.afterMarker(t, all)
		var stuck atomic.Bool
		stuck.Store(true)
		files, err := recoverFiles(&f.paths, &hookFS{fail: failEvery(errStuck, func(c fsCall) bool {
			return stuck.Load() && c.op == "rename" && c.paths[0] == stagedName(f.resolved.Settings)
		})})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = files.Close() })
		if b := files.Outcome().Blocked; b == nil || b.State != stateFinishFailed {
			t.Fatalf("Outcome().Blocked = %v, want finish_failed", b)
		}
		stuck.Store(false)

		o, err := files.Resolve()
		if err != nil {
			t.Fatal(err)
		}
		if o.Blocked != nil || o.Op != opImport || !o.Committed || !slices.Equal(o.Parts, all) {
			t.Errorf("Outcome = %+v, want the committed import finished", o)
		}
		for _, part := range all {
			if got, want := f.state(t, part), "new "+part+"/-/old "+part; got != want {
				t.Errorf("the %s files are %s, want %s", part, got, want)
			}
		}
		if got, err := os.ReadFile(f.resolved.Kept); err != nil || string(got) != string(raw) {
			t.Errorf("the kept record = %q, %v; want the import's marker", got, err)
		}
		if k, ok := files.Kept(); !ok || k.Op != kindImport || !slices.Equal(k.Parts, all) {
			t.Errorf("Kept() = %+v, %v; want the import's generation", k, ok)
		}
		assertAbsent(t, f.resolved.Marker)
	})
	t.Run("a parent directory it could not make", func(t *testing.T) {
		f := newFixture(t)
		p := f.paths
		grandparent := filepath.Join(f.dir, "absent")
		p.Data = filepath.Join(grandparent, "data", "product.db")
		files := recoverFixture(t, p)
		if b := files.Outcome().Blocked; b == nil || b.State != stateFinishFailed {
			t.Fatalf("Outcome().Blocked = %v, want finish_failed", b)
		}
		if err := os.Mkdir(grandparent, 0o700); err != nil {
			t.Fatal(err)
		}

		o, err := files.Resolve()
		if err != nil {
			t.Fatal(err)
		}
		if o.Blocked != nil {
			t.Errorf("Outcome = %+v, want nothing blocked", o)
		}
		if files.Lock(partData) == nil {
			t.Error("Lock(data) is still nil")
		}
		assertLocked(t, p.Data)
		info, err := os.Lstat(filepath.Dir(p.Data))
		if err != nil || info.Mode().Perm() != 0o700 {
			t.Errorf("the data directory = %v, %v; want it made at 0700", info, err)
		}
	})
	t.Run("a lock another process holds", func(t *testing.T) {
		f := newFixture(t)
		p := f.paths
		grandparent := filepath.Join(f.dir, "absent")
		p.Data = filepath.Join(grandparent, "data", "product.db")
		files := recoverFixture(t, p)
		if err := os.MkdirAll(filepath.Dir(p.Data), 0o700); err != nil {
			t.Fatal(err)
		}
		holder, err := bolttable.LockPath(p.Data, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = holder.Release() })
		before := files.Outcome()

		_, err = files.Resolve()
		if !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("Resolve = %v, want ErrLocked", err)
		}
		if o := files.Outcome(); o.Blocked == nil || o.Blocked.State != before.Blocked.State {
			t.Errorf("Outcome = %+v, want the state unchanged", o)
		}
		if files.Lock(partData) != nil {
			t.Error("Lock(data) was set")
		}
	})
}

func TestResolveWithNothingBlocked(t *testing.T) {
	f := newFixture(t)
	files := recoverFixture(t, f.paths)
	if o, err := files.Resolve(); err != nil || o.Op != "" || o.Blocked != nil {
		t.Errorf("Resolve = %+v, %v; want nothing done", o, err)
	}
	lf := importFixture(t, liveOptions{})
	if o, err := lf.s.resolve(t.Context()); err != nil || o.Op != "" || o.Blocked != nil {
		t.Errorf("resolve = %+v, %v; want nothing done", o, err)
	}
	if o, err := lf.files.Resolve(); err != nil || o.Op != "" || o.Blocked != nil {
		t.Errorf("Files.Resolve = %+v, %v; want nothing done", o, err)
	}
}

func TestResolveBusy(t *testing.T) {
	lf := importFixture(t, liveOptions{})
	lf.s.op.Lock()
	defer lf.s.op.Unlock()
	_, err := lf.s.resolve(t.Context())
	wantRefusal(t, err, codeBusy)
	_, err = lf.files.Resolve()
	wantRefusal(t, err, codeBusy)
}

// dbContents are the contents of every database file present: each part's
// live, staged and kept file.
func (f *stateFixture) dbContents(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, part := range partOrder {
		live := f.resolved.live(part)
		for _, path := range []string{live, stagedName(live), preImportName(live)} {
			if b, err := os.ReadFile(path); err == nil {
				out = append(out, string(b))
			}
		}
	}
	slices.Sort(out)
	return out
}

// uncommittedStaging are the blocked cases' staged files no commit names,
// which the start after Resolve deletes as the state table says.
var uncommittedStaging = map[string]string{
	"stray pre-import beside staging":             "staged data",
	"unchosen part's staged file beside a marker": "staged data",
	"staged file beside a revert marker":          "staged data",
}

func TestResolveNeverDeletesDatabaseFile(t *testing.T) {
	for name, c := range blockedCases {
		t.Run(name, func(t *testing.T) {
			f := newStateFixture(t)
			c.setup(t, f)
			before := f.dbContents(t)
			files := recoverFixture(t, f.paths)
			if _, err := files.Resolve(); err != nil {
				t.Fatal(err)
			}
			if after := f.dbContents(t); !slices.Equal(before, after) {
				t.Errorf("the database files hold\n%q\nafter Resolve, want\n%q", after, before)
			}
			if err := files.Close(); err != nil {
				t.Fatal(err)
			}
			recoverFixture(t, f.paths)
			want := slices.DeleteFunc(slices.Clone(before), func(content string) bool { return content == uncommittedStaging[name] })
			if after := f.dbContents(t); !slices.Equal(want, after) {
				t.Errorf("the database files hold\n%q\nafter the next start, want\n%q", after, want)
			}
		})
	}
	t.Run("finish_failed", func(t *testing.T) {
		f := newStateFixture(t)
		f.afterMarker(t, []string{partSettings, partData})
		before := f.dbContents(t)
		var stuck atomic.Bool
		stuck.Store(true)
		files, err := recoverFiles(&f.paths, &hookFS{fail: failEvery(errStuck, func(c fsCall) bool {
			return stuck.Load() && c.op == "rename" && c.paths[0] == stagedName(f.resolved.Data)
		})})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = files.Close() })
		stuck.Store(false)
		if _, err := files.Resolve(); err != nil {
			t.Fatal(err)
		}
		if after := f.dbContents(t); !slices.Equal(before, after) {
			t.Errorf("the database files hold\n%q\nafter Resolve, want\n%q", after, before)
		}
	})
}

// putDB writes at path a part's file whose row 1, for the data and the
// accounts part, is tagged tag.
func putDB(t *testing.T, part, path, tag string) {
	t.Helper()
	tmp := filepath.Join(t.TempDir(), "file.db")
	db, err := bolttable.Open(tmp, schemaOf(part), bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(t.Context(), func(tx *bolttable.Tx) error {
		switch part {
		case partData:
			return productItems.Put(tx, 1, &item{Name: tag})
		case partAccounts:
			return accountRows.Put(tx, 1, &account{Login: tag})
		}
		return nil
	})
	if cerr := db.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(tmp)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// tagOf is the tag of row 1 of part's file through l, "" for none.
func tagOf(t *testing.T, l *bolttable.Live, part string) string {
	t.Helper()
	var tag string
	err := l.View(t.Context(), func(tx *bolttable.ReadTx) error {
		switch part {
		case partData:
			v, _, err := productItems.Get(tx, 1)
			tag = v.Name
			return err
		case partAccounts:
			v, _, err := accountRows.Get(tx, 1)
			tag = v.Login
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("read the %s file: %v", part, err)
	}
	return tag
}

// process is a running process over a state fixture: Recover's locks,
// each part's handle under its lock, never opened, and a Snapshot.
type process struct {
	*stateFixture
	files *Files
	c     *engineConfig
	s     *Snapshot
}

// newProcess starts a process over f through fsy, nil for the operating
// system's, with a handle on each part when handles.
func newProcess(t *testing.T, f *stateFixture, fsy fsys, handles bool) *process {
	t.Helper()
	if fsy == nil {
		fsy = osFS{}
	}
	files, err := recoverFiles(&f.paths, fsy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = files.Close() })
	c := &engineConfig{
		paths:          f.paths,
		files:          files,
		fs:             fsy,
		keys:           fakeKeys{},
		app:            "media_app",
		appVersion:     "3.2.0",
		spoolDir:       f.spool,
		accountsSchema: AccountsSchema{Store: 4, Codec: 1},
	}
	for _, part := range partOrder {
		pf := file{schema: schemaOf(part), version: 1}
		if handles {
			l, err := bolttable.NewLive(f.paths.live(part), schemaOf(part), bolttable.Options{Lock: files.Lock(part)})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = l.Close() })
			pf.live = l
		}
		*c.part(part) = pf
	}
	s, err := newSnapshot(c)
	if err != nil {
		t.Fatal(err)
	}
	return &process{stateFixture: f, files: files, c: c, s: s}
}

// engineState is a blocked start over real files: setup writes it and
// answers the fsys Recover reads it through, nil for the operating
// system's, and a fix ending the fault it injects.
type engineState struct {
	setup func(t *testing.T, f *stateFixture) (fsy fsys, fix func())
	// tags are each part's row tag after Resolve.
	tags map[string]string
	kept []string
}

var engineStates = map[string]engineState{
	stateStrayPreImport: {
		setup: func(t *testing.T, f *stateFixture) (fsys, func()) {
			putDB(t, partData, f.resolved.Data, "live")
			putDB(t, partData, preImportName(f.resolved.Data), "old")
			return nil, func() {}
		},
		tags: map[string]string{partData: "live"},
		kept: []string{partData},
	},
	stateMarkerUnreadable: {
		setup: func(t *testing.T, f *stateFixture) (fsys, func()) {
			putDB(t, partData, f.resolved.Data, "old")
			putDB(t, partData, stagedName(f.resolved.Data), "new")
			put(t, f.resolved.Marker, "not a marker")
			return nil, func() {}
		},
		tags: map[string]string{partData: "new"},
		kept: []string{partData},
	},
	stateMarkerMismatch: {
		setup: func(t *testing.T, f *stateFixture) (fsys, func()) {
			putDB(t, partAccounts, f.resolved.Accounts, "old")
			putDB(t, partAccounts, stagedName(f.resolved.Accounts), "new")
			putDB(t, partData, f.resolved.Data, "old")
			writeRecord(t, f.resolved.Marker, f.markerOf([]string{partAccounts, partData}))
			return nil, func() {}
		},
		tags: map[string]string{partAccounts: "new", partData: "old"},
		kept: []string{partAccounts},
	},
	stateFinishFailed: {
		setup: func(t *testing.T, f *stateFixture) (fsys, func()) {
			putDB(t, partData, f.resolved.Data, "old")
			putDB(t, partData, stagedName(f.resolved.Data), "new")
			writeRecord(t, f.resolved.Marker, f.markerOf([]string{partData}))
			var stuck atomic.Bool
			stuck.Store(true)
			return &hookFS{fail: failEvery(errStuck, func(c fsCall) bool {
				return stuck.Load() && c.op == "rename" && c.paths[0] == stagedName(f.resolved.Data)
			})}, func() { stuck.Store(false) }
		},
		tags: map[string]string{partData: "new"},
		kept: []string{partData},
	},
}

// blockedProcess is a running process whose start is blocked in state.
func blockedProcess(t *testing.T, state string) (*process, func()) {
	t.Helper()
	es := engineStates[state]
	f := newStateFixture(t)
	fsy, fix := es.setup(t, f)
	p := newProcess(t, f, fsy, true)
	if b := p.files.Outcome().Blocked; b == nil || b.State != state {
		t.Fatalf("Outcome().Blocked = %v, want %s", b, state)
	}
	return p, fix
}

func TestBlockedStartRefusesHandles(t *testing.T) {
	for state := range engineStates {
		t.Run(state, func(t *testing.T) {
			p, _ := blockedProcess(t, state)
			for _, part := range partOrder {
				l := p.c.part(part).live
				err := l.Err()
				b, ok := errors.AsType[*Blocked](err)
				if !ok || b.State != state {
					t.Errorf("the %s handle's Err = %v, want the blocked state %s", part, err, state)
				}
				if class, ok := bolttable.OpenFailure(err); class != "unreadable" || !ok {
					t.Errorf("OpenFailure(the %s handle's Err) = %q, %v; want unreadable", part, class, ok)
				}
				err = l.View(t.Context(), func(*bolttable.ReadTx) error { return nil })
				if _, ok := errors.AsType[*Blocked](err); !ok || !errors.Is(err, bolttable.ErrClosed) {
					t.Errorf("a View on the %s handle = %v, want ErrClosed wrapping the blocked state", part, err)
				}
			}
		})
	}
}

func TestBlockedRefusesOtherOperations(t *testing.T) {
	for state := range engineStates {
		t.Run(state, func(t *testing.T) {
			p, _ := blockedProcess(t, state)
			archive := sourceArchive(t, partData)
			ops := map[string]func() error{
				"import": func() error {
					_, err := p.s.importArchive(t.Context(), &importRequest{
						archive: bytes.NewReader(archive), size: int64(len(archive)), parts: []string{partData},
					})
					return err
				},
				"keep":   func() error { _, err := p.s.keep(t.Context()); return err },
				"revert": func() error { _, err := p.s.revert(t.Context()); return err },
				"export": func() error { return p.s.Export(t.Context(), []string{partData}, io.Discard) },
				"restore": func() error {
					_, err := p.s.restore(t.Context(), &restoreRequest{
						archive: bytes.NewReader(archive), size: int64(len(archive)), part: partData,
					})
					return err
				},
				"restore_from_copy": func() error {
					_, err := p.s.restore(t.Context(), &restoreRequest{part: partSettings, fromCopy: true})
					return err
				},
				"reset": func() error { _, err := p.s.reset(t.Context(), partData); return err },
			}
			for name, op := range ops {
				r := wantRefusal(t, op(), codeBlocked)
				if r.Detail["state"] != state || len(r.Detail) != 1 {
					t.Errorf("%s: Detail = %v, want the state %s alone", name, r.Detail, state)
				}
			}
		})
	}
}

func TestResolveBlockedStartOpensHandles(t *testing.T) {
	for state, es := range engineStates {
		for _, via := range []string{"row", "Files"} {
			t.Run(state+" through "+via, func(t *testing.T) {
				p, fix := blockedProcess(t, state)
				fix()
				var o Outcome
				var err error
				if via == "row" {
					o, err = p.s.resolve(t.Context())
				} else {
					o, err = p.files.Resolve()
				}
				if err != nil || o.Blocked != nil {
					t.Fatalf("resolve = %+v, %v; want the state resolved", o, err)
				}
				for _, part := range partOrder {
					l := p.c.part(part).live
					if err := l.Err(); err != nil {
						t.Errorf("the %s handle's Err = %v, want it open", part, err)
						continue
					}
					if want, ok := es.tags[part]; ok {
						if got := tagOf(t, l, part); got != want {
							t.Errorf("the %s file's row is %q, want %q", part, got, want)
						}
					}
				}
				if k, ok := p.files.Kept(); !ok || !slices.Equal(k.Parts, es.kept) {
					t.Errorf("Kept() = %+v, %v; want %q", k, ok, es.kept)
				}
				archive := sourceArchive(t, partData)
				_, err = p.s.importArchive(t.Context(), &importRequest{
					archive: bytes.NewReader(archive), size: int64(len(archive)), parts: []string{partData}, dryRun: true,
				})
				wantRefusal(t, err, codeKept)
			})
		}
	}
}

func TestResolveBlockedStartFailingAgain(t *testing.T) {
	errAgain := errors.New("injected: failed again")
	f := newStateFixture(t)
	all := []string{partSettings, partData}
	f.afterMarker(t, all)
	var attempts atomic.Int32
	files, err := recoverFiles(&f.paths, &hookFS{fail: func(_ []fsCall, c fsCall) error {
		if c.op != "rename" || c.paths[0] != stagedName(f.resolved.Settings) {
			return nil
		}
		switch attempts.Add(1) {
		case 1:
			return errStuck
		case 2:
			return errAgain
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = files.Close() })

	o, err := files.Resolve()
	if err != nil {
		t.Fatalf("Resolve = %v, want the state in Outcome", err)
	}
	b := o.Blocked
	if b == nil || b.State != stateFinishFailed || b.Live || !errors.Is(b.Err, errAgain) || errors.Is(b.Err, errStuck) {
		t.Fatalf("Outcome = %+v, want finish_failed with the new error", o)
	}
	if !slices.Equal(b.Paths, []string{f.resolved.Settings}) {
		t.Errorf("Blocked.Paths = %v, want the settings file", b.Paths)
	}
	o, err = files.Resolve()
	if err != nil || o.Blocked != nil || o.Op != opImport || !o.Committed {
		t.Errorf("the second Resolve = %+v, %v; want the import finished", o, err)
	}
}

func TestResolveLiveFinishFailedInPlace(t *testing.T) {
	errHook := errors.New("the reopen's hook failed")
	var failing atomic.Bool
	var ev events
	var afterParts []string
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		quietWith(c, &ev, "api")
		c.afterImport = func(_ context.Context, o Outcome) {
			ev.add("after import")
			afterParts = o.Parts
		}
		c.data.live.OnOpen(func(*bolttable.DB) error {
			if failing.Load() {
				return errHook
			}
			return nil
		})
	}})
	archive := sourceArchive(t, partData)
	failing.Store(true)
	_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
	lf.wantUnfinished(t, err, "swap", errHook, lf.paths.Data)
	n := len(ev.list())
	failing.Store(false)

	o, err := lf.s.resolve(t.Context())
	if err != nil {
		t.Fatalf("resolve = %v", err)
	}
	if o.Blocked != nil || o.Op != opImport || !o.Committed || !slices.Equal(o.Parts, []string{partData}) {
		t.Errorf("Outcome = %+v, want the import finished", o)
	}
	if got := lf.files.Outcome(); got.Blocked != nil || got.Op != opImport {
		t.Errorf("Files.Outcome() = %+v, want the import finished", got)
	}
	if got, want := ev.list()[n:], []string{"api resume all", "after import", "api resume writes"}; !slices.Equal(got, want) {
		t.Errorf("events after the failure = %q, want %q", got, want)
	}
	if !slices.Equal(afterParts, []string{partData}) {
		t.Errorf("AfterImport parts = %q", afterParts)
	}
	if err := lf.c.data.live.Err(); err != nil {
		t.Fatalf("the data handle's Err = %v, want it open", err)
	}
	if !maps.Equal(lf.content(t, partData), archivePart(t, archive, partData)) {
		t.Error("the data file is not the archive's part")
	}
	if k, ok := lf.files.Kept(); !ok || k.Op != kindImport || !slices.Equal(k.Parts, []string{partData}) {
		t.Errorf("Kept() = %+v, %v; want the import's generation", k, ok)
	}
	if rec := lf.keptRecord(t); rec["op"] != opImport {
		t.Errorf("the kept record = %v, want the import's", rec)
	}
	lf.assertNoStaging(t)
	_, err = lf.run(t.Context(), archive, []string{partData}, true, false)
	wantRefusal(t, err, codeKept)
	if err := lf.s.Export(t.Context(), []string{partData}, io.Discard); err != nil {
		t.Errorf("an export after resolve = %v", err)
	}
}

func TestResolveRenameFailureLiveInPlace(t *testing.T) {
	for _, at := range []string{"set_aside", "set_aside_sync", "staged_to_live"} {
		t.Run(at, func(t *testing.T) {
			var ev events
			var lf *liveFixture
			lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
				quietWith(c, &ev, "api")
				c.fs = &hookFS{fail: failOnce(errInjected, func(prev []fsCall, call fsCall) bool {
					live := lf.paths.Settings
					switch at {
					case "set_aside":
						return call.op == "rename" && call.paths[0] == live
					case "set_aside_sync":
						return call.op == "syncDir" && lastIs(prev, "rename", live)
					}
					return call.op == "rename" && call.paths[0] == stagedName(live)
				})}
			}})
			all := []string{partAccounts, partSettings, partData}
			archive := sourceArchive(t, all...)
			_, err := lf.run(t.Context(), archive, all, false, false)
			lf.wantUnfinished(t, err, "swap", errInjected, lf.paths.Settings)
			n := len(ev.list())

			o, err := lf.s.resolve(t.Context())
			if err != nil {
				t.Fatalf("resolve = %v", err)
			}
			if o.Blocked != nil || o.Op != opImport || !o.Committed || !slices.Equal(o.Parts, all) {
				t.Errorf("Outcome = %+v, want the import finished", o)
			}
			for _, part := range all {
				if err := lf.c.part(part).live.Err(); err != nil {
					t.Errorf("the %s handle's Err = %v, want it open", part, err)
					continue
				}
				if !maps.Equal(lf.content(t, part), archivePart(t, archive, part)) {
					t.Errorf("the %s file is not the archive's part", part)
				}
			}
			if got, want := ev.list()[n:], []string{"api resume all", "api resume writes"}; !slices.Equal(got, want) {
				t.Errorf("events after the failure = %q, want %q", got, want)
			}
			if k, ok := lf.files.Kept(); !ok || !slices.Equal(k.Parts, all) {
				t.Errorf("Kept() = %+v, %v; want every part", k, ok)
			}
			lf.assertNoStaging(t)
		})
	}
}

func TestResolveFailingAgainStaysBlocked(t *testing.T) {
	errAgain := errors.New("injected: failed again")
	var ev events
	var lf *liveFixture
	var attempts atomic.Int32
	lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
		quietWith(c, &ev, "api")
		c.fs = &hookFS{fail: func(_ []fsCall, call fsCall) error {
			if call.op != "rename" || call.paths[0] != stagedName(lf.paths.Settings) {
				return nil
			}
			switch attempts.Add(1) {
			case 1:
				return errInjected
			case 2:
				return errAgain
			}
			return nil
		}}
	}})
	all := []string{partSettings, partData}
	archive := sourceArchive(t, all...)
	_, err := lf.run(t.Context(), archive, all, false, false)
	lf.wantUnfinished(t, err, "swap", errInjected, lf.paths.Settings)
	n := len(ev.list())

	_, err = lf.s.resolve(t.Context())
	lf.wantUnfinished(t, err, "swap", errAgain, lf.paths.Settings)
	if b := lf.files.Outcome().Blocked; errors.Is(b.Err, errInjected) {
		t.Errorf("Blocked.Err = %v, want only the new error", b.Err)
	}
	resumedSince(t, &ev, n)

	o, err := lf.s.resolve(t.Context())
	if err != nil || o.Blocked != nil || o.Op != opImport {
		t.Fatalf("the second resolve = %+v, %v; want the import finished", o, err)
	}
	for _, part := range all {
		if !maps.Equal(lf.content(t, part), archivePart(t, archive, part)) {
			t.Errorf("the %s file is not the archive's part", part)
		}
	}
	if got, want := ev.list()[n:], []string{"api resume all", "api resume writes"}; !slices.Equal(got, want) {
		t.Errorf("events after the failure = %q, want %q", got, want)
	}
}

func TestResolveQuietAllPastBoundInPlace(t *testing.T) {
	orig := quietAllWait
	quietAllWait = 100 * time.Millisecond
	t.Cleanup(func() { quietAllWait = orig })
	var ev events
	var stall atomic.Bool
	stall.Store(true)
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		rs := quietWith(c, &ev, "api", "jobs")
		rs[1].hooks[quietAll] = func(ctx context.Context) error {
			if stall.Load() {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}
	}})
	archive := sourceArchive(t, partData)
	_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
	lf.wantUnfinished(t, err, "quiet", context.DeadlineExceeded, lf.s.c.paths.Marker)
	stall.Store(false)
	n := len(ev.list())

	if _, err := lf.s.resolve(t.Context()); err != nil {
		t.Fatalf("resolve = %v", err)
	}
	want := []string{"jobs all", "jobs resume all", "api resume all", "jobs resume writes", "api resume writes"}
	if got := ev.list()[n:]; !slices.Equal(got, want) {
		t.Errorf("events after the failure = %q, want %q: each quiescer quieted once", got, want)
	}
	if !maps.Equal(lf.content(t, partData), archivePart(t, archive, partData)) {
		t.Error("the data file is not the archive's part")
	}
}

func TestResolveDrainPastDeadlineInPlace(t *testing.T) {
	orig := swapDrain
	swapDrain = 100 * time.Millisecond
	t.Cleanup(func() { swapDrain = orig })
	var ev events
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) { quietWith(c, &ev, "api") }})
	archive := sourceArchive(t, partData)
	entered, release := make(chan struct{}), make(chan struct{})
	held := make(chan error, 1)
	go func() {
		held <- lf.c.data.live.View(context.WithoutCancel(t.Context()), func(*bolttable.ReadTx) error {
			close(entered)
			<-release
			return nil
		})
	}()
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }
	t.Cleanup(free)
	waitClosed(t, entered, "the internal writer's call")
	// A swap that ignored its deadline would wait for the call and succeed.
	time.AfterFunc(5*time.Second, free)
	_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
	lf.wantUnfinished(t, err, "swap", context.DeadlineExceeded, lf.paths.Data)
	free()
	if err := <-held; err != nil {
		t.Fatalf("the held call = %v", err)
	}
	n := len(ev.list())

	o, err := lf.s.resolve(t.Context())
	if err != nil {
		t.Fatalf("resolve = %v", err)
	}
	if o.Blocked != nil || o.Op != opImport || !o.Committed || !slices.Equal(o.Parts, []string{partData}) {
		t.Errorf("Outcome = %+v, want the import finished", o)
	}
	if got, want := ev.list()[n:], []string{"api resume all", "api resume writes"}; !slices.Equal(got, want) {
		t.Errorf("events after the failure = %q, want %q", got, want)
	}
	if err := lf.c.data.live.Err(); err != nil {
		t.Fatalf("the data handle's Err = %v, want it open", err)
	}
	if !maps.Equal(lf.content(t, partData), archivePart(t, archive, partData)) {
		t.Error("the data handle does not serve the archive's part")
	}
	assertPresent(t, preImportName(lf.paths.Data))
	if k, ok := lf.files.Kept(); !ok || !slices.Equal(k.Parts, []string{partData}) {
		t.Errorf("Kept() = %+v, %v; want the import's generation", k, ok)
	}
	lf.assertNoStaging(t)
}

func TestRestartFinishesLiveFinishFailed(t *testing.T) {
	errHook := errors.New("the reopen's hook failed")
	var failing atomic.Bool
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		c.data.live.OnOpen(func(*bolttable.DB) error {
			if failing.Load() {
				return errHook
			}
			return nil
		})
	}})
	archive := sourceArchive(t, partData)
	failing.Store(true)
	_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
	lf.wantUnfinished(t, err, "swap", errHook, lf.paths.Data)
	raw, err := os.ReadFile(lf.s.c.paths.Marker)
	if err != nil {
		t.Fatal(err)
	}

	files := lf.restart(t)
	if o := files.Outcome(); o.Blocked != nil || o.Op != opImport || !o.Committed || !slices.Equal(o.Parts, []string{partData}) {
		t.Errorf("the next start's Outcome = %+v, want the import finished", o)
	}
	if got, err := os.ReadFile(lf.s.c.paths.Kept); err != nil || string(got) != string(raw) {
		t.Errorf("the kept record = %q, %v; want the marker's content", got, err)
	}
	assertAbsent(t, lf.s.c.paths.Marker, stagedName(lf.paths.Data), lockName(stagedName(lf.paths.Data)))
	assertPresent(t, preImportName(lf.paths.Data))
	l, err := bolttable.NewLive(lf.paths.Data, productSchema, bolttable.Options{Lock: files.Lock(partData)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	if err := l.Open(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "copy.db")
	if err := l.Backup(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(walkFile(t, path), archivePart(t, archive, partData)) {
		t.Error("the data file is not the archive's part")
	}
}

func TestResolveThenRevertDiscardsImport(t *testing.T) {
	t.Run("live", func(t *testing.T) {
		var lf *liveFixture
		lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
			c.fs = &hookFS{fail: failOnce(errInjected, func(_ []fsCall, call fsCall) bool {
				return call.op == "rename" && call.paths[0] == stagedName(lf.paths.Data)
			})}
		}})
		before := lf.liveSums(t)
		parts := []string{partAccounts, partData}
		_, err := lf.run(t.Context(), sourceArchive(t, parts...), parts, false, false)
		lf.wantUnfinished(t, err, "swap", errInjected, lf.paths.Data)
		if _, err := lf.s.resolve(t.Context()); err != nil {
			t.Fatalf("resolve = %v", err)
		}
		if _, err := lf.s.revert(t.Context()); err != nil {
			t.Fatalf("revert = %v", err)
		}
		if after := lf.liveSums(t); !maps.Equal(before, after) {
			t.Errorf("the live files after resolve and revert = %v, want %v", after, before)
		}
		if !lf.itemFound(t, targetItem) || !lf.accountFound(t, targetAccount) {
			t.Error("the handles do not serve the files from before the import")
		}
		lf.assertDecided(t)
	})
	t.Run("blocked start", func(t *testing.T) {
		f := newStateFixture(t)
		f.afterMarker(t, []string{partData})
		put(t, f.resolved.Marker, "not a marker")
		p := newProcess(t, f, nil, false)
		if _, err := p.s.resolve(t.Context()); err != nil {
			t.Fatalf("resolve = %v", err)
		}
		if got := f.state(t, partData); got != "new data/-/old data" {
			t.Fatalf("the data files after resolve are %s", got)
		}
		if _, err := p.s.revert(t.Context()); err != nil {
			t.Fatalf("revert = %v", err)
		}
		if got := f.state(t, partData); got != "old data/-/-" {
			t.Errorf("the data files after revert are %s, want old data/-/-", got)
		}
		if k, ok := p.files.Kept(); ok {
			t.Errorf("Kept() = %+v, want none", k)
		}
		assertAbsent(t, f.resolved.Kept, f.resolved.Marker)
	})
}

func TestResolveLiveUntrustedMarker(t *testing.T) {
	var ev events
	var lf *liveFixture
	var afterParts []string
	lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
		quietWith(c, &ev, "api")
		c.afterImport = func(_ context.Context, o Outcome) { afterParts = o.Parts }
		c.fs = &hookFS{fail: failOnce(errInjected, func(_ []fsCall, call fsCall) bool {
			return call.op == "rename" && call.paths[0] == stagedName(lf.paths.Data)
		})}
	}})
	archive := sourceArchive(t, partData)
	_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
	lf.wantUnfinished(t, err, "swap", errInjected, lf.paths.Data)
	put(t, lf.s.c.paths.Marker, "not a marker")
	// A file at the live path leaves no free name to finish the staged
	// file into.
	put(t, lf.paths.Data, "someone's file")
	n := len(ev.list())

	_, err = lf.s.resolve(t.Context())
	r := wantRefusal(t, err, codeBlocked)
	b := lf.files.Outcome().Blocked
	if b == nil || b.State != stateMarkerUnreadable || !b.Live || !slices.Equal(b.Paths, []string{preImportName(lf.paths.Data)}) {
		t.Errorf("Blocked = %+v, want a live marker_unreadable naming the kept file", b)
	}
	if r.Detail["state"] != stateMarkerUnreadable {
		t.Errorf("Detail = %v, want the state", r.Detail)
	}
	if o, err := lf.files.Resolve(); err != nil || o.Blocked == nil {
		t.Errorf("Files.Resolve = %+v, %v; want the state in Outcome and no error", o, err)
	}
	resumedSince(t, &ev, n)

	if err := os.Remove(lf.paths.Data); err != nil {
		t.Fatal(err)
	}
	o, err := lf.s.resolve(t.Context())
	if err != nil {
		t.Fatalf("resolve = %v", err)
	}
	if o.Blocked != nil || o.Op != opResolve || !slices.Equal(o.Parts, []string{partData}) {
		t.Errorf("Outcome = %+v, want a resolve finishing the data part", o)
	}
	if err := lf.c.data.live.Err(); err != nil {
		t.Fatalf("the data handle's Err = %v, want it open", err)
	}
	if !maps.Equal(lf.content(t, partData), archivePart(t, archive, partData)) {
		t.Error("the data file is not the archive's part")
	}
	if k, ok := lf.files.Kept(); !ok || k.Op != kindResolve || !slices.Equal(k.Parts, []string{partData}) {
		t.Errorf("Kept() = %+v, %v; want a resolve's naming the data part", k, ok)
	}
	if !slices.Equal(afterParts, []string{partData}) {
		t.Errorf("AfterImport parts = %q, want the data part", afterParts)
	}
	if got, want := ev.list()[n:], []string{"api resume all", "api resume writes"}; !slices.Equal(got, want) {
		t.Errorf("events after the failure = %q, want %q", got, want)
	}
	lf.assertNoStaging(t)
}

// messages is each record's message.
func (l *logRecords) messages() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.records))
	for _, r := range l.records {
		out = append(out, r.Message)
	}
	return out
}

// TestResolveLogsThroughInjectedLogger swaps the default logger, so it runs
// serially.
func TestResolveLogsThroughInjectedLogger(t *testing.T) {
	t.Run("live_finish_failed", func(t *testing.T) {
		injected := &logRecords{}
		var lf *liveFixture
		lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
			c.logger = slog.New(injected)
			c.fs = &hookFS{fail: failOnce(errInjected, func(_ []fsCall, call fsCall) bool {
				return call.op == "rename" && call.paths[0] == stagedName(lf.paths.Data)
			})}
		}})
		archive := sourceArchive(t, partData)
		_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
		lf.wantUnfinished(t, err, stepSwap, errInjected, lf.paths.Data)
		def := captureLogs(t)
		if _, err := lf.s.resolve(t.Context()); err != nil {
			t.Fatalf("resolve = %v", err)
		}
		if got := injected.messages(); !slices.Contains(got, "snapshot: finished a committed operation") {
			t.Errorf("the injected logger got %q, want the finish", got)
		}
		if got := def.messages(); len(got) > 0 {
			t.Errorf("the default logger got %q, want nothing", got)
		}
	})
	t.Run("blocked_start", func(t *testing.T) {
		p, _ := blockedProcess(t, stateStrayPreImport)
		injected := &logRecords{}
		p.s.c.logger = slog.New(injected)
		def := captureLogs(t)
		if _, err := p.s.resolve(t.Context()); err != nil {
			t.Fatalf("resolve = %v", err)
		}
		if got := injected.messages(); !slices.Contains(got, "snapshot: resolved a blocked state") {
			t.Errorf("the injected logger got %q, want the resolve", got)
		}
		if got := def.messages(); len(got) > 0 {
			t.Errorf("the default logger got %q, want nothing", got)
		}
	})
}
