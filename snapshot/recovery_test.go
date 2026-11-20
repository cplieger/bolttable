package snapshot

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
)

// restoreArchive restores part from archive.
func (lf *liveFixture) restoreArchive(ctx context.Context, archive []byte, part string, dryRun, confirm bool) (*importAnswer, error) {
	return lf.s.restore(ctx, &restoreRequest{
		archive: bytes.NewReader(archive), size: int64(len(archive)), part: part, dryRun: dryRun, confirm: confirm,
	})
}

// restoreCopy restores part from its upgrade copy.
func (lf *liveFixture) restoreCopy(ctx context.Context, part string) (*importAnswer, error) {
	return lf.s.restore(ctx, &restoreRequest{part: part, fromCopy: true})
}

// wantKept fails t unless the kept generation is op's keeping parts, its
// record on disk naming op's kind.
func (lf *liveFixture) wantKept(t *testing.T, op string, parts ...string) {
	t.Helper()
	k, ok := lf.files.Kept()
	if !ok || k.Op != op || !slices.Equal(k.Parts, parts) || len(k.Missing) > 0 {
		t.Errorf("Kept() = %+v, %v; want a %s keeping %q", k, ok, op, parts)
	}
	if rec := lf.keptRecord(t); rec["kind"] != op || rec["op"] != opImport {
		t.Errorf("the kept record = %v, want an import of kind %s", rec, op)
	}
}

// accountsFile writes a closed accounts file at path holding one account
// login at key 9.
func accountsFile(t *testing.T, path, login string) {
	t.Helper()
	db, err := bolttable.Open(path, accountsSchema, bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		return accountRows.Put(tx, 9, &account{Login: login})
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// emptyFile is the walk of the new file bolttable.Open makes under s.
func emptyFile(t *testing.T, s *bolttable.Schema) map[string]string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "empty.db")
	db, err := bolttable.Open(path, s, bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return walkFile(t, path)
}

// damage replaces the data file by bytes no build opens, its handle not
// yet opened, and answers them.
func damage(t *testing.T, c *engineConfig) []byte {
	t.Helper()
	garbage := bytes.Repeat([]byte("not a database "), 1024)
	if err := os.WriteFile(c.paths.Data, garbage, 0o600); err != nil {
		t.Fatal(err)
	}
	return garbage
}

// mustOpenFail opens l, wanting it to fail as class.
func mustOpenFail(t *testing.T, l *bolttable.Live, class string) {
	t.Helper()
	if got, _ := bolttable.OpenFailure(l.Open()); got != class {
		t.Fatalf("the open's class = %q, want %q", got, class)
	}
}

func TestRestoreIntoAbsentLive(t *testing.T) {
	dir := t.TempDir()
	spool := filepath.Join(dir, "spool")
	for _, d := range []string{spool, filepath.Join(dir, "volume")} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	p := Paths{
		Data:     filepath.Join(dir, "volume", "data", "product.db"),
		Accounts: filepath.Join(dir, "volume", "config", "accounts.db"),
		Settings: filepath.Join(dir, "volume", "config", "settings.db"),
	}
	files := recoverFixture(t, p)
	for _, part := range partOrder {
		fi, err := os.Stat(filepath.Dir(p.live(part)))
		if err != nil || fi.Mode().Perm() != 0o700 {
			t.Fatalf("the %s file's directory: %v, %v; want it made at 0700", part, fi, err)
		}
		assertLocked(t, p.live(part))
	}
	c := &engineConfig{
		paths: p, files: files, keys: fakeKeys{}, app: "media_app", appVersion: "3.2.0",
		spoolDir: spool, accountsSchema: AccountsSchema{Store: 4, Codec: 1},
	}
	for _, part := range partOrder {
		l, err := bolttable.NewLive(p.live(part), schemaOf(part), bolttable.Options{Lock: files.Lock(part)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
		*c.part(part) = file{live: l, schema: schemaOf(part), version: 1}
	}
	s, err := newSnapshot(c)
	if err != nil {
		t.Fatal(err)
	}
	lf := &liveFixture{fixture: &fixture{paths: p, spool: spool, dir: dir}, files: files, c: c, s: s}
	assertAbsent(t, p.Data)
	archive := sourceArchive(t, partData)
	ans, err := lf.restoreArchive(t.Context(), archive, partData, false, false)
	if err != nil {
		t.Fatalf("restore = %v", err)
	}
	if !slices.Equal(ans.parts, []string{partData}) {
		t.Errorf("restored parts = %q, want data", ans.parts)
	}
	if err := c.data.live.Err(); err != nil {
		t.Fatalf("the data handle after the restore: %v", err)
	}
	if !maps.Equal(lf.content(t, partData), archivePart(t, archive, partData)) {
		t.Error("the data file is not the archive's part")
	}
	assertAbsent(t, preImportName(p.Data))
	lf.assertNoStaging(t)
	lf.wantKept(t, kindRestore)
	if rec := lf.keptRecord(t); !strings.Contains(stringOf(rec["files"]), "live_absent:true") {
		t.Errorf("the kept record's files = %v, want the data file live_absent", rec["files"])
	}
	parts, err := lf.s.revert(t.Context())
	if err != nil || len(parts) != 0 {
		t.Fatalf("revert = %q, %v; want nothing put back", parts, err)
	}
	if !maps.Equal(lf.content(t, partData), archivePart(t, archive, partData)) {
		t.Error("the revert removed the restored data file")
	}
	lf.assertDecided(t)
}

// stringOf is v as fmt prints it, members as name:value.
func stringOf(v any) string {
	var b strings.Builder
	var walk func(v any)
	walk = func(v any) {
		switch x := v.(type) {
		case []any:
			for _, e := range x {
				walk(e)
			}
		case map[string]any:
			for _, k := range slices.Sorted(maps.Keys(x)) {
				b.WriteString(k + ":")
				walk(x[k])
				b.WriteString(" ")
			}
		case bool:
			if x {
				b.WriteString("true")
			} else {
				b.WriteString("false")
			}
		case string:
			b.WriteString(x)
		}
	}
	walk(v)
	return b.String()
}

func TestRestoreOverFileThatCannotOpen(t *testing.T) {
	var garbage []byte
	lf := importFixture(t, liveOptions{unopened: []string{partData}, edit: func(c *engineConfig) {
		garbage = damage(t, c)
	}})
	mustOpenFail(t, lf.c.data.live, "damaged")
	archive := sourceArchive(t, partData)
	if _, err := lf.restoreArchive(t.Context(), archive, partData, false, false); err != nil {
		t.Fatalf("restore = %v", err)
	}
	if err := lf.c.data.live.Err(); err != nil {
		t.Fatalf("the data handle after the restore: %v", err)
	}
	if !maps.Equal(lf.content(t, partData), archivePart(t, archive, partData)) {
		t.Error("the data file is not the archive's part")
	}
	if got, err := os.ReadFile(preImportName(lf.paths.Data)); err != nil || !bytes.Equal(got, garbage) {
		t.Errorf("the kept data file = %d bytes, %v; want the damaged file byte-equal", len(got), err)
	}
	lf.wantKept(t, kindRestore, partData)
	lf.assertNoStaging(t)
}

// errKeyID is the accounts file's open failing D18's key check, which
// OpenFailure names unreadable.
var errKeyID = errors.New("the accounts file is sealed under a key this app does not hold")

func TestAccountsRestoreWithUnreadableFile(t *testing.T) {
	var refuse atomic.Bool
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		c.accounts.live.OnOpen(func(db *bolttable.DB) error {
			var own bool
			if err := db.View(context.Background(), func(tx *bolttable.ReadTx) error {
				_, found, err := accountRows.Get(tx, targetAccount)
				own = found
				return err
			}); err != nil {
				return err
			}
			if refuse.Load() && own {
				return errKeyID
			}
			return nil
		})
	}})
	refuse.Store(true)
	if err := lf.c.accounts.live.Swap(t.Context(), func() error { return nil }); !errors.Is(err, errKeyID) {
		t.Fatalf("the accounts reopen = %v, want %v", err, errKeyID)
	}
	if class, _ := bolttable.OpenFailure(lf.c.accounts.live.Err()); class != "unreadable" {
		t.Fatalf("the accounts file's class = %q, want unreadable", class)
	}
	old, err := os.ReadFile(lf.paths.Accounts)
	if err != nil {
		t.Fatal(err)
	}
	archive := sourceArchive(t, partAccounts)
	if _, err := lf.restoreArchive(t.Context(), archive, partAccounts, false, false); err != nil {
		t.Fatalf("restore = %v", err)
	}
	if err := lf.c.accounts.live.Err(); err != nil {
		t.Fatalf("the accounts handle after the restore: %v", err)
	}
	if !maps.Equal(lf.content(t, partAccounts), archivePart(t, archive, partAccounts)) {
		t.Error("the accounts file is not the archive's part")
	}
	if got, err := os.ReadFile(preImportName(lf.paths.Accounts)); err != nil || !bytes.Equal(got, old) {
		t.Errorf("the kept accounts file: %v; want the unreadable file byte-equal", err)
	}
	lf.wantKept(t, kindRestore, partAccounts)
}

func TestRestoreFromCopy(t *testing.T) {
	t.Run("accounts", func(t *testing.T) {
		lf := importFixture(t, liveOptions{})
		cp := lf.paths.Accounts + ".v1"
		accountsFile(t, cp, "copy-row")
		copyBytes, err := os.ReadFile(cp)
		if err != nil {
			t.Fatal(err)
		}
		want := walkFile(t, cp)
		old := fileSum(t, lf.paths.Accounts)
		ans, err := lf.restoreCopy(t.Context(), partAccounts)
		if err != nil {
			t.Fatalf("restore from the copy = %v", err)
		}
		if !slices.Equal(ans.parts, []string{partAccounts}) {
			t.Errorf("restored parts = %q", ans.parts)
		}
		if !maps.Equal(lf.content(t, partAccounts), want) {
			t.Error("the accounts file is not the upgrade copy's content")
		}
		if got := fileSum(t, preImportName(lf.paths.Accounts)); got != old {
			t.Error("the kept accounts file is not the replaced file")
		}
		if got, err := os.ReadFile(cp); err != nil || !bytes.Equal(got, copyBytes) {
			t.Errorf("the upgrade copy changed: %v", err)
		}
		lf.wantKept(t, kindRestore, partAccounts)
		lf.assertNoStaging(t)
		wantNoSpoolDirs(t, lf.spool)
	})
	t.Run("settings", func(t *testing.T) {
		var checked string
		lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
			c.settings.validate = func(_ context.Context, db *bolttable.DB) ([]fieldError, error) {
				checked = db.Path()
				return nil, nil
			}
		}})
		cp := lf.paths.Settings + ".v1"
		db, err := bolttable.Open(cp, schemaOf(partSettings), bolttable.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		old := fileSum(t, lf.paths.Settings)
		if _, err := lf.restoreCopy(t.Context(), partSettings); err != nil {
			t.Fatalf("restore from the copy = %v", err)
		}
		if checked != stagedName(lf.paths.Settings) {
			t.Errorf("the settings check ran on %q, want the staged file", checked)
		}
		if err := lf.c.settings.live.Err(); err != nil {
			t.Errorf("the settings handle after the restore: %v", err)
		}
		if got := fileSum(t, preImportName(lf.paths.Settings)); got != old {
			t.Error("the kept settings file is not the replaced file")
		}
		lf.wantKept(t, kindRestore, partSettings)
	})
	notFoundCases := map[string]struct {
		edit func(t *testing.T, lf *liveFixture)
		part string
	}{
		"no_copy": {part: partSettings},
		"older_copy_only": {part: partAccounts, edit: func(t *testing.T, lf *liveFixture) {
			accountsFile(t, lf.paths.Accounts+".v0", "older")
		}},
		"data": {part: partData, edit: func(t *testing.T, lf *liveFixture) {
			db, err := bolttable.Open(lf.paths.Data+".v1", productSchema, bolttable.Options{})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for name, c := range notFoundCases {
		t.Run(name, func(t *testing.T) {
			lf := importFixture(t, liveOptions{})
			if c.edit != nil {
				c.edit(t, lf)
			}
			before := scanTree(t, lf.dir)
			_, err := lf.restoreCopy(t.Context(), c.part)
			wantRefusal(t, err, codeNotFound, c.part)
			lf.assertUntouched(t, before)
		})
	}
	t.Run("damaged_copy", func(t *testing.T) {
		lf := importFixture(t, liveOptions{})
		if err := os.WriteFile(lf.paths.Accounts+".v1", bytes.Repeat([]byte("x"), 8192), 0o600); err != nil {
			t.Fatal(err)
		}
		before := scanTree(t, lf.dir)
		_, err := lf.restoreCopy(t.Context(), partAccounts)
		wantRefusal(t, err, codeInvalid, partAccounts)
		lf.assertUntouched(t, before)
	})
}

// wantNoSpoolDirs fails t when an export's or a restore's directory is
// left in spool.
func wantNoSpoolDirs(t *testing.T, spool string) {
	t.Helper()
	entries, err := os.ReadDir(spool)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), copyDirPrefix) || strings.HasPrefix(e.Name(), exportDirPrefix) {
			t.Errorf("%s is left in the spool directory", e.Name())
		}
	}
}

func TestRestoreDryRunAndConfirm(t *testing.T) {
	widen := fieldError{Path: "library.ceiling", Code: "widens", Message: "raises the hosts' ceiling"}
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		c.settings.validate = func(context.Context, *bolttable.DB) ([]fieldError, error) {
			return []fieldError{widen}, nil
		}
	}})
	archive := sourceArchive(t, partSettings)
	before := scanTree(t, lf.dir)
	ans, err := lf.restoreArchive(t.Context(), archive, partSettings, true, false)
	if err != nil || len(ans.warnings) != 1 || ans.warnings[0] != widen {
		t.Errorf("dry run = %+v, %v; want the warning", ans, err)
	}
	lf.assertUntouched(t, before)
	_, err = lf.restoreArchive(t.Context(), archive, partSettings, false, false)
	if r := wantRefusal(t, err, codeConfirmRequired, widen.Path); len(r.Fields) != 1 || r.Fields[0] != widen {
		t.Errorf("fields = %+v, want the warning", r.Fields)
	}
	lf.assertUntouched(t, before)
	if _, err := lf.restoreArchive(t.Context(), archive, partSettings, false, true); err != nil {
		t.Fatalf("confirmed restore = %v", err)
	}
	lf.wantKept(t, kindRestore, partSettings)
}

func TestRestoreRefusesPartMissingFromArchive(t *testing.T) {
	lf := importFixture(t, liveOptions{})
	archive := sourceArchive(t, partSettings)
	before := scanTree(t, lf.dir)
	_, err := lf.restoreArchive(t.Context(), archive, partData, false, false)
	wantRefusal(t, err, codePartMissing, partData)
	lf.assertUntouched(t, before)
}

func TestResetWritesEmptyFile(t *testing.T) {
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		c.data.validate = func(context.Context, *bolttable.DB) ([]fieldError, error) {
			return nil, errors.New("a reset ran the import's check")
		}
	}})
	old := fileSum(t, lf.paths.Data)
	ans, err := lf.s.reset(t.Context(), partData)
	if err != nil {
		t.Fatalf("reset = %v", err)
	}
	if !slices.Equal(ans.parts, []string{partData}) {
		t.Errorf("reset parts = %q", ans.parts)
	}
	if err := lf.c.data.live.Err(); err != nil {
		t.Fatalf("the data handle after the reset: %v", err)
	}
	if !maps.Equal(lf.content(t, partData), emptyFile(t, productSchema)) {
		t.Error("the data file is not a new empty file")
	}
	if lf.itemFound(t, targetItem) {
		t.Error("the reset file holds the old file's item")
	}
	if got := fileSum(t, preImportName(lf.paths.Data)); got != old {
		t.Error("the kept data file is not the replaced file")
	}
	lf.wantKept(t, kindReset, partData)
	lf.assertNoStaging(t)
}

func TestResetRunsPartReset(t *testing.T) {
	const resetItem = 4242
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		c.data.reset = func(ctx context.Context, db *bolttable.DB) error {
			return db.Update(ctx, func(tx *bolttable.Tx) error {
				return productItems.Put(tx, resetItem, &item{Name: "written by the reset"})
			})
		}
	}})
	if _, err := lf.s.reset(t.Context(), partData); err != nil {
		t.Fatalf("reset = %v", err)
	}
	if !lf.itemFound(t, resetItem) || lf.itemFound(t, targetItem) {
		t.Error("the data file is not the reset's file")
	}
	archive := sourceArchive(t, partData)
	if _, err := lf.s.keep(t.Context()); err != nil {
		t.Fatal(err)
	}
	lf.mustImport(t, archive, partData)
	if lf.itemFound(t, resetItem) {
		t.Error("an import ran the part's reset")
	}
}

func TestResetNeverLeavesEmptySettingsFile(t *testing.T) {
	h := &hookFS{}
	var resetAt int
	var resetOn string
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		c.fs = h
		c.settings.validate = func(context.Context, *bolttable.DB) ([]fieldError, error) {
			return nil, errors.New("a reset ran the import's check")
		}
		c.settings.reset = func(_ context.Context, db *bolttable.DB) error {
			resetAt, resetOn = len(h.log()), db.Path()
			return nil
		}
	}})
	if _, err := lf.s.reset(t.Context(), partSettings); err != nil {
		t.Fatalf("reset = %v", err)
	}
	staged := stagedName(lf.paths.Settings)
	if resetOn != staged {
		t.Fatalf("the settings reset ran on %q, want the staged file %q", resetOn, staged)
	}
	log := h.log()
	marker := callIndex(log, 0, "writeAtomic", func(p string) bool { return p == lf.s.c.paths.Marker })
	if marker < 0 || resetAt > marker {
		t.Errorf("the settings reset ran at call %d, the marker written at %d: want the reset before the commit point", resetAt, marker)
	}
	lf.wantKept(t, kindReset, partSettings)
}

func TestResetRefusalLeavesLive(t *testing.T) {
	errReset := errors.New("the reset could not write")
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		c.settings.reset = func(context.Context, *bolttable.DB) error { return errReset }
	}})
	before := scanTree(t, lf.dir)
	if _, err := lf.s.reset(t.Context(), partSettings); !errors.Is(err, errReset) {
		t.Fatalf("reset = %v, want %v", err, errReset)
	}
	lf.assertUntouched(t, before)
}

func TestRestoreAndResetRefusedWhileKeptOrBusy(t *testing.T) {
	lf := importFixture(t, liveOptions{})
	archive := sourceArchive(t, partData)
	ops := map[string]func() error{
		"restore": func() error {
			_, err := lf.restoreArchive(t.Context(), archive, partData, false, false)
			return err
		},
		"restore_from_copy": func() error { _, err := lf.restoreCopy(t.Context(), partAccounts); return err },
		"reset":             func() error { _, err := lf.s.reset(t.Context(), partData); return err },
	}
	accountsFile(t, lf.paths.Accounts+".v1", "copy-row")
	lf.s.op.Lock()
	for name, op := range ops {
		if r := wantRefusal(t, op(), codeBusy); r.Retry != busyRetry {
			t.Errorf("%s: Retry = %v, want %v", name, r.Retry, busyRetry)
		}
	}
	lf.s.op.Unlock()
	lf.mustImport(t, archive, partData)
	before := scanTree(t, lf.dir)
	for name, op := range ops {
		r := wantRefusal(t, op(), codeKept)
		if r.Detail["parts"] == nil {
			t.Errorf("%s: Detail = %v, want the kept generation's parts", name, r.Detail)
		}
	}
	if after := scanTree(t, lf.dir); !maps.Equal(before, after) {
		t.Error("a refused restore or reset changed the tree")
	}
}

func TestResolveFinishesFailedReset(t *testing.T) {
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
	failing.Store(true)
	_, err := lf.s.reset(t.Context(), partData)
	lf.wantUnfinished(t, err, "swap", errHook, lf.paths.Data)
	failing.Store(false)
	o, err := lf.s.resolve(t.Context())
	if err != nil || o.Blocked != nil || o.Op != opImport || !o.Committed {
		t.Fatalf("resolve = %+v, %v; want the reset finished", o, err)
	}
	if !maps.Equal(lf.content(t, partData), emptyFile(t, productSchema)) {
		t.Error("the data file is not the reset's new file")
	}
	lf.wantKept(t, kindReset, partData)
}

func TestRestoreStrandedCopyDirRemoved(t *testing.T) {
	f := newFixture(t)
	stranded := filepath.Join(f.spool, copyDirPrefix+"77")
	if err := os.Mkdir(stranded, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stranded, "settings.db"), []byte("half a copy"), 0o600); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(f.spool, copyDirPrefix+"as-file")
	if err := os.WriteFile(other, []byte("spool"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := newSnapshot(f.config(t)); err != nil {
		t.Fatal(err)
	}
	assertAbsent(t, stranded)
	assertPresent(t, other)
}

func TestStatusNamesClassNotError(t *testing.T) {
	var refuse atomic.Bool
	lf := importFixture(t, liveOptions{unopened: []string{partData}, edit: func(c *engineConfig) {
		damage(t, c)
		c.accounts.live.OnOpen(func(*bolttable.DB) error {
			if refuse.Load() {
				return errKeyID
			}
			return nil
		})
	}})
	mustOpenFail(t, lf.c.data.live, "damaged")
	refuse.Store(true)
	if err := lf.c.accounts.live.Swap(t.Context(), func() error { return nil }); !errors.Is(err, errKeyID) {
		t.Fatalf("the accounts reopen = %v", err)
	}
	st := lf.s.status(t.Context())
	want := map[string]string{partAccounts: "unreadable", partSettings: "", partData: "damaged"}
	if len(st.parts) != len(partOrder) {
		t.Fatalf("status names %d parts, want %d", len(st.parts), len(partOrder))
	}
	for i, ps := range st.parts {
		if ps.part != partOrder[i] || ps.class != want[ps.part] {
			t.Errorf("part %d = %s class %q, want %s class %q", i, ps.part, ps.class, partOrder[i], want[partOrder[i]])
		}
	}
}

func TestStatusNamesUpgradeCopy(t *testing.T) {
	lf := importFixture(t, liveOptions{})
	cp := lf.paths.Settings + ".v1"
	if err := os.WriteFile(cp, []byte("copy"), 0o600); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 11, 3, 9, 30, 0, 0, time.UTC)
	if err := os.Chtimes(cp, at, at); err != nil {
		t.Fatal(err)
	}
	for _, other := range []string{lf.paths.Data + ".v1", lf.paths.Accounts + ".v2"} {
		if err := os.WriteFile(other, []byte("copy"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	st := lf.s.status(t.Context())
	if len(st.parts) != len(partOrder) {
		t.Fatalf("status names %d parts, want %d", len(st.parts), len(partOrder))
	}
	for _, ps := range st.parts {
		switch {
		case ps.part == partSettings:
			if ps.upgradeCopy == nil || ps.upgradeCopy.name != "settings.db.v1" || !ps.upgradeCopy.at.Equal(at) {
				t.Errorf("the settings copy = %+v, want settings.db.v1 at %v", ps.upgradeCopy, at)
			}
		case ps.upgradeCopy != nil:
			t.Errorf("the %s file's copy = %+v, want none: no copy at this build's version", ps.part, ps.upgradeCopy)
		}
	}
}

func TestStatusNewestBackup(t *testing.T) {
	at := time.Date(2026, 11, 18, 2, 0, 0, 0, time.UTC)
	errList := errors.New("the backup directory cannot be read")
	cases := map[string]struct {
		newest func(context.Context) (Backup, bool, error)
		want   *Backup
		warned bool
	}{
		"nil":   {},
		"none":  {newest: func(context.Context) (Backup, bool, error) { return Backup{}, false, nil }},
		"error": {newest: func(context.Context) (Backup, bool, error) { return Backup{}, false, errList }, warned: true},
		"backup": {
			newest: func(context.Context) (Backup, bool, error) {
				return Backup{Name: "media-20261118.tar", At: at}, true, nil
			},
			want: &Backup{Name: "media-20261118.tar", At: at},
		},
		"path": {
			newest: func(context.Context) (Backup, bool, error) {
				return Backup{Name: "/srv/media/backups/media-20261118.tar", At: at}, true, nil
			},
			want: &Backup{Name: "media-20261118.tar", At: at},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer
			lf := importFixture(t, liveOptions{edit: func(cfg *engineConfig) {
				cfg.newestBackup = c.newest
				cfg.logger = slog.New(slog.NewTextHandler(&logs, nil))
			}})
			st := lf.s.status(t.Context())
			switch {
			case c.want == nil && st.backup != nil:
				t.Errorf("backup = %+v, want none", st.backup)
			case c.want != nil && (st.backup == nil || *st.backup != *c.want):
				t.Errorf("backup = %+v, want %+v", st.backup, c.want)
			}
			warned := strings.Contains(logs.String(), "level=WARN") && strings.Contains(logs.String(), errList.Error())
			if warned != c.warned {
				t.Errorf("logged %q; want a WARN naming the error: %v", logs.String(), c.warned)
			}
		})
	}
}

func TestStatusSizeAndFreeSpace(t *testing.T) {
	var garbage []byte
	lf := importFixture(t, liveOptions{unopened: []string{partData}, edit: func(c *engineConfig) {
		garbage = damage(t, c)
	}})
	mustOpenFail(t, lf.c.data.live, "damaged")
	byPart := func(st *recoveryStatus) map[string]partStatus {
		out := map[string]partStatus{}
		for _, ps := range st.parts {
			out[ps.part] = ps
		}
		return out
	}
	parts := byPart(lf.s.status(t.Context()))
	d := parts[partData]
	if d.size == nil || *d.size != int64(len(garbage)) {
		t.Errorf("the data file's size = %v, want %d", d.size, len(garbage))
	}
	if d.free == nil {
		t.Error("the data file's directory has no free bytes")
	}
	for _, part := range []string{partAccounts, partSettings} {
		if ps := parts[part]; ps.size != nil || ps.free != nil {
			t.Errorf("the open %s file has size %v free %v, want neither", part, ps.size, ps.free)
		}
	}
	t.Run("unsupported_platform", func(t *testing.T) {
		saved := diskFree
		diskFree = func(string) (uint64, error) { return 0, errors.ErrUnsupported }
		t.Cleanup(func() { diskFree = saved })
		d := byPart(lf.s.status(t.Context()))[partData]
		if d.free != nil || d.size == nil {
			t.Errorf("size %v free %v, want the size alone", d.size, d.free)
		}
	})
}

func TestStatusOutcomeAndKept(t *testing.T) {
	lf := importFixture(t, liveOptions{})
	if st := lf.s.status(t.Context()); st.kept != nil || st.outcome.Op != "" {
		t.Errorf("status before an import: kept %+v outcome %+v, want neither", st.kept, st.outcome)
	}
	lf.mustImport(t, sourceArchive(t, partData), partData)
	st := lf.s.status(t.Context())
	if st.kept == nil || st.kept.Op != kindImport || !slices.Equal(st.kept.Parts, []string{partData}) {
		t.Errorf("status kept = %+v, want the import keeping data", st.kept)
	}
}

func TestResetOverFileThatCannotOpen(t *testing.T) {
	var garbage []byte
	lf := importFixture(t, liveOptions{unopened: []string{partData}, edit: func(c *engineConfig) {
		garbage = damage(t, c)
	}})
	mustOpenFail(t, lf.c.data.live, "damaged")
	if _, err := lf.s.reset(t.Context(), partData); err != nil {
		t.Fatalf("reset = %v", err)
	}
	if err := lf.c.data.live.Err(); err != nil {
		t.Fatalf("the data handle after the reset: %v", err)
	}
	if !maps.Equal(lf.content(t, partData), emptyFile(t, productSchema)) {
		t.Error("the data file is not a new empty file")
	}
	if got, err := os.ReadFile(preImportName(lf.paths.Data)); err != nil || !bytes.Equal(got, garbage) {
		t.Errorf("the kept data file = %d bytes, %v; want the damaged file byte-equal", len(got), err)
	}
	lf.wantKept(t, kindReset, partData)
}
