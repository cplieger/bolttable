package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/internal/wirestand"
)

// targetMarker is what a process's own rows hold before an import
// replaces them.
const targetMarker = "target-row-51c0e2"

// The keys of the target's own rows, which the source's rows never use.
const (
	targetItem    = 100
	targetAccount = 7
)

// sourceArchive is an archive of parts exported by another process of the
// app, whose files hold the export tests' rows and settings secret.
func sourceArchive(t *testing.T, parts ...string) []byte {
	t.Helper()
	_, s := exportFixture(t)
	return exportBytes(t, s, parts...)
}

// liveOptions shape an importFixture.
type liveOptions struct {
	// edit changes the config before the handles open.
	edit func(c *engineConfig)
	// data replaces the data part's schema and open checks.
	data *dataFile
	// unopened are parts whose handle stays closed, their file absent.
	unopened []string
}

// dataFile is a data part's schema and its handle's open checks.
type dataFile struct {
	schema  *bolttable.Schema
	inspect func(*bolttable.ReadTx) error
	reset   bolttable.ResetPolicy
}

// liveFixture is a running process over a fresh fixture: Recover's locks,
// each part's handle open under its lock, the process's own product and
// account rows, and a Snapshot over it.
type liveFixture struct {
	*fixture
	files *Files
	c     *engineConfig
	s     *Snapshot
}

func importFixture(t *testing.T, o liveOptions) *liveFixture {
	t.Helper()
	f := newFixture(t)
	return processOver(t, f, recoverFixture(t, f.paths), o)
}

// processOver is a process over f's files after files' Recover: its
// handles, its own rows and its Snapshot.
func processOver(t *testing.T, f *fixture, files *Files, o liveOptions) *liveFixture {
	t.Helper()
	c := &engineConfig{
		paths:          f.paths,
		files:          files,
		keys:           fakeKeys{},
		app:            "media_app",
		appVersion:     "3.2.0",
		spoolDir:       f.spool,
		accountsSchema: AccountsSchema{Store: 4, Codec: 1},
	}
	for _, part := range partOrder {
		schema, opts := schemaOf(part), bolttable.Options{Lock: files.Lock(part)}
		if part == partData && o.data != nil {
			schema, opts.Reset, opts.Inspect = o.data.schema, o.data.reset, o.data.inspect
		}
		l, err := bolttable.NewLive(f.paths.live(part), schema, opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
		*c.part(part) = file{live: l, schema: schema, version: 1}
	}
	if o.edit != nil {
		o.edit(c)
	}
	for _, part := range partOrder {
		if l := c.part(part).live; l != nil && !slices.Contains(o.unopened, part) {
			if err := l.Open(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if l := c.data.live; l != nil && l.Err() == nil && c.data.schema == productSchema {
		mustUpdate(t, l, func(tx *bolttable.Tx) error {
			return productItems.Put(tx, targetItem, &item{Name: targetMarker})
		})
	}
	if l := c.accounts.live; l != nil && l.Err() == nil {
		mustUpdate(t, l, func(tx *bolttable.Tx) error {
			return accountRows.Put(tx, targetAccount, &account{Login: targetMarker})
		})
	}
	s, err := newSnapshot(c)
	if err != nil {
		t.Fatal(err)
	}
	return &liveFixture{fixture: f, files: files, c: c, s: s}
}

func mustUpdate(t *testing.T, l *bolttable.Live, fn func(*bolttable.Tx) error) {
	t.Helper()
	if err := l.Update(t.Context(), fn); err != nil {
		t.Fatal(err)
	}
}

// run imports archive's parts.
func (lf *liveFixture) run(ctx context.Context, archive []byte, parts []string, dryRun, confirm bool) (*importAnswer, error) {
	return lf.s.importArchive(ctx, &importRequest{
		archive: bytes.NewReader(archive), size: int64(len(archive)), parts: parts, dryRun: dryRun, confirm: confirm,
	})
}

// mustImport imports archive's parts, failing t on an error.
func (lf *liveFixture) mustImport(t *testing.T, archive []byte, parts ...string) *importAnswer {
	t.Helper()
	ans, err := lf.run(t.Context(), archive, parts, false, false)
	if err != nil {
		t.Fatalf("import of %q = %v", parts, err)
	}
	return ans
}

// content is the content of part's file through its handle.
func (lf *liveFixture) content(t *testing.T, part string) map[string]string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "copy.db")
	if err := lf.c.part(part).live.Backup(t.Context(), path); err != nil {
		t.Fatalf("backup of the %s file: %v", part, err)
	}
	return walkFile(t, path)
}

// archivePart is the content of part's entry in archive.
func archivePart(t *testing.T, archive []byte, part string) map[string]string {
	t.Helper()
	tr := tar.NewReader(bytes.NewReader(archive))
	for {
		hdr, err := tr.Next()
		if err != nil {
			t.Fatalf("the archive has no %s entry: %v", part, err)
		}
		if hdr.Name != entryName(part) {
			continue
		}
		body, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), entryName(part))
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
		return walkFile(t, path)
	}
}

// fileSum is the SHA-256 of the file at path.
func fileSum(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// assertAbsent fails t for each path that exists.
func assertAbsent(t *testing.T, paths ...string) {
	t.Helper()
	for _, p := range paths {
		if _, err := os.Lstat(p); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s exists (%v)", p, err)
		}
	}
}

// assertPresent fails t for each path that does not exist.
func assertPresent(t *testing.T, paths ...string) {
	t.Helper()
	for _, p := range paths {
		if _, err := os.Lstat(p); err != nil {
			t.Errorf("%s: %v", p, err)
		}
	}
}

// assertNoStaging fails t when a staged file, its lock or the marker
// remains.
func (lf *liveFixture) assertNoStaging(t *testing.T) {
	t.Helper()
	for _, part := range partOrder {
		staged := stagedName(lf.paths.live(part))
		assertAbsent(t, staged, lockName(staged))
	}
	assertAbsent(t, lf.s.c.paths.Marker)
}

// assertUntouched fails t unless the tree is before, the process holds no
// kept generation and no blocked state.
func (lf *liveFixture) assertUntouched(t *testing.T, before map[string]string) {
	t.Helper()
	if after := scanTree(t, lf.dir); !maps.Equal(before, after) {
		t.Errorf("the tree changed:\nbefore %v\nafter  %v", before, after)
	}
	if k, ok := lf.files.Kept(); ok {
		t.Errorf("Kept = %+v, want none", k)
	}
	if b := lf.files.Outcome().Blocked; b != nil {
		t.Errorf("Blocked = %v, want none", b)
	}
}

// keptRecord is the kept record on disk, decoded.
func (lf *liveFixture) keptRecord(t *testing.T) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(lf.s.c.paths.Kept)
	if err != nil {
		t.Fatalf("the kept record: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("the kept record %s: %v", raw, err)
	}
	return m
}

// quietWith sets c's quiescers to recorders over ev, one per name.
func quietWith(c *engineConfig, ev *events, names ...string) []*recorder {
	rs := make([]*recorder, 0, len(names))
	c.quiet = nil
	for _, n := range names {
		r := &recorder{ev: ev, name: n, hooks: map[quiet]func(context.Context) error{}}
		rs = append(rs, r)
		c.quiet = append(c.quiet, r)
	}
	return rs
}

// itemFound reports whether the product file holds the item at key.
func (lf *liveFixture) itemFound(t *testing.T, key uint64) bool {
	t.Helper()
	var found bool
	if err := lf.c.data.live.View(t.Context(), func(tx *bolttable.ReadTx) error {
		var err error
		_, found, err = productItems.Get(tx, key)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

// accountFound reports whether the accounts file holds the account at key.
func (lf *liveFixture) accountFound(t *testing.T, key uint64) bool {
	t.Helper()
	var found bool
	if err := lf.c.accounts.live.View(t.Context(), func(tx *bolttable.ReadTx) error {
		var err error
		_, found, err = accountRows.Get(tx, key)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

func TestImportReplacesParts(t *testing.T) {
	for _, mix := range exportMixes {
		t.Run(strings.Join(mix, "_"), func(t *testing.T) {
			archive := sourceArchive(t, mix...)
			lf := importFixture(t, liveOptions{})
			before := map[string]map[string]string{}
			for _, part := range partOrder {
				before[part] = lf.content(t, part)
			}
			ans := lf.mustImport(t, archive, mix...)
			want, _ := swapOrder(mix)
			if !slices.Equal(ans.parts, want) {
				t.Errorf("parts = %q, want %q", ans.parts, want)
			}
			for _, part := range partOrder {
				live := lf.paths.live(part)
				got := lf.content(t, part)
				if !slices.Contains(mix, part) {
					if !maps.Equal(got, before[part]) {
						t.Errorf("the %s file changed, not chosen", part)
					}
					assertAbsent(t, preImportName(live))
					continue
				}
				if !maps.Equal(got, archivePart(t, archive, part)) {
					t.Errorf("the %s file is not the archive's part", part)
				}
				if kept := walkFile(t, preImportName(live)); !maps.Equal(kept, before[part]) {
					t.Errorf("the %s file's .pre-import is not the file it replaced", part)
				}
			}
			if slices.Contains(mix, partData) && (lf.itemFound(t, targetItem) || !lf.itemFound(t, 1)) {
				t.Error("the product file holds the replaced file's row, or not the archive's")
			}
			if slices.Contains(mix, partAccounts) && (lf.accountFound(t, targetAccount) || !lf.accountFound(t, 1)) {
				t.Error("the accounts file holds the replaced file's row, or not the archive's")
			}
			lf.assertNoStaging(t)
			k, ok := lf.files.Kept()
			if !ok || k.Op != kindImport || !slices.Equal(k.Parts, want) || k.Started.IsZero() {
				t.Errorf("Kept = %+v, %v, want an import of %q", k, ok, want)
			}
			rec := lf.keptRecord(t)
			if files, _ := rec["files"].([]any); rec["op"] != opImport || rec["kind"] != kindImport || len(files) != len(want) {
				t.Errorf("kept record = %v", rec)
			}
			if b := lf.files.Outcome().Blocked; b != nil {
				t.Errorf("Blocked = %v", b)
			}
		})
	}
}

func TestDryRunLeavesFilesByteEqual(t *testing.T) {
	all := []string{partData, partSettings, partAccounts}
	archive := sourceArchive(t, all...)
	var ev events
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) { quietWith(c, &ev, "api") }})
	before := scanTree(t, lf.dir)
	ans, err := lf.run(t.Context(), archive, all, true, false)
	if err != nil {
		t.Fatalf("dry run = %v", err)
	}
	if want, _ := swapOrder(all); !slices.Equal(ans.parts, want) || len(ans.warnings) != 0 {
		t.Errorf("answer = %+v, want parts %q and no warnings", ans, want)
	}
	lf.assertUntouched(t, before)
	if got := ev.list(); len(got) != 0 {
		t.Errorf("a dry run quiesced: %q", got)
	}
}

func TestImportConfirmRequired(t *testing.T) {
	warn := []fieldError{{Path: "hosts.0.limit", Code: "widens", Message: "raises the host's limit"}}
	var ev events
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		quietWith(c, &ev, "api")
		c.settings.validate = func(context.Context, *bolttable.DB) ([]fieldError, error) { return warn, nil }
	}})
	parts := []string{partSettings, partData}
	archive := sourceArchive(t, parts...)
	t.Run("without_confirm", func(t *testing.T) {
		before := scanTree(t, lf.dir)
		_, err := lf.run(t.Context(), archive, parts, false, false)
		r := wantRefusal(t, err, codeConfirmRequired, "hosts.0.limit")
		if !slices.Equal(r.Fields, warn) {
			t.Errorf("fields = %v, want %v", r.Fields, warn)
		}
		lf.assertUntouched(t, before)
		if got, want := ev.list(), []string{"api writes", "api resume writes"}; !slices.Equal(got, want) {
			t.Errorf("events = %q, want %q", got, want)
		}
	})
	t.Run("dry_run", func(t *testing.T) {
		before := scanTree(t, lf.dir)
		ans, err := lf.run(t.Context(), archive, parts, true, false)
		if err != nil {
			t.Fatalf("dry run = %v", err)
		}
		if !slices.Equal(ans.warnings, warn) {
			t.Errorf("warnings = %v, want %v", ans.warnings, warn)
		}
		lf.assertUntouched(t, before)
	})
	t.Run("confirmed", func(t *testing.T) {
		ans, err := lf.run(t.Context(), archive, parts, false, true)
		if err != nil {
			t.Fatalf("confirmed import = %v", err)
		}
		if !slices.Equal(ans.warnings, warn) {
			t.Errorf("warnings = %v, want %v", ans.warnings, warn)
		}
		if !maps.Equal(lf.content(t, partSettings), archivePart(t, archive, partSettings)) {
			t.Error("the settings file is not the archive's part")
		}
	})
}

func TestSecondImportBusy(t *testing.T) {
	archive := sourceArchive(t, partData)
	entered, release := make(chan struct{}), make(chan struct{})
	var ev events
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		r := quietWith(c, &ev, "api")[0]
		r.hooks[quietWrites] = func(context.Context) error {
			close(entered)
			<-release
			return nil
		}
	}})
	first := make(chan error, 1)
	go func() {
		_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
		first <- err
	}()
	waitClosed(t, entered, "the first import's maintenance")
	for _, dry := range []bool{false, true} {
		_, err := lf.run(t.Context(), archive, []string{partData}, dry, false)
		if r := wantRefusal(t, err, codeBusy); r.Retry != 5*time.Second {
			t.Errorf("dry run %v: retry = %v, want 5s", dry, r.Retry)
		}
	}
	close(release)
	if err := <-first; err != nil {
		t.Errorf("the first import = %v", err)
	}
}

func TestImportAfterImportKept(t *testing.T) {
	parts := []string{partData, partSettings}
	archive := sourceArchive(t, parts...)
	lf := importFixture(t, liveOptions{})
	lf.mustImport(t, archive, parts...)
	k, _ := lf.files.Kept()
	before := scanTree(t, lf.dir)
	for _, dry := range []bool{false, true} {
		_, err := lf.run(t.Context(), archive, parts, dry, false)
		r := wantRefusal(t, err, codeKept)
		if got, _ := r.Detail["started"].(time.Time); !got.Equal(k.Started) {
			t.Errorf("started = %v, want %v", r.Detail["started"], k.Started)
		}
		if got, _ := r.Detail["parts"].([]string); !slices.Equal(got, []string{partSettings, partData}) {
			t.Errorf("parts = %v", r.Detail["parts"])
		}
	}
	if after := scanTree(t, lf.dir); !maps.Equal(before, after) {
		t.Error("a refused import changed the tree")
	}
}

func TestImportRefusedWhileBlocked(t *testing.T) {
	archive := sourceArchive(t, partData)
	lf := importFixture(t, liveOptions{})
	lf.files.outcome.Blocked = &Blocked{State: stateFinishFailed, Paths: []string{lf.paths.Data}, Err: errors.New("rename failed")}
	before := scanTree(t, lf.dir)
	_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
	r := wantRefusal(t, err, codeBlocked)
	if r.Detail["state"] != stateFinishFailed || len(r.Detail) != 1 {
		t.Errorf("detail = %v", r.Detail)
	}
	if after := scanTree(t, lf.dir); !maps.Equal(before, after) {
		t.Error("a refused import changed the tree")
	}
}

func TestValidateRefusalLeavesLive(t *testing.T) {
	errCheck := errors.New("the app's check failed")
	for _, tc := range []struct {
		edit  func(c *engineConfig)
		check func(t *testing.T, err error)
		name  string
		// garbage puts bytes that are no database in the data part.
		garbage bool
	}{
		{
			name: "app_refusal",
			edit: func(c *engineConfig) {
				c.settings.validate = func(context.Context, *bolttable.DB) ([]fieldError, error) {
					return nil, &wirestand.Error{Code: "settings_invalid", Fields: []fieldError{{Path: "arr.url", Code: "invalid", Message: "no scheme"}}}
				}
			},
			check: func(t *testing.T, err error) { wantRefusal(t, err, "settings_invalid", "arr.url") },
		},
		{
			name: "schema_mismatch_named_by_part",
			edit: func(c *engineConfig) {
				c.accounts.validate = func(context.Context, *bolttable.DB) ([]fieldError, error) {
					return nil, &wirestand.Error{Code: codeSchemaMismatch, Fields: []fieldError{{Path: "security", Code: "schema", Message: "archive 2, this app 3"}}}
				}
			},
			check: func(t *testing.T, err error) {
				r := wantRefusal(t, err, codeSchemaMismatch, partAccounts)
				if len(r.Fields) == 1 && r.Fields[0].Message != "archive 2, this app 3" {
					t.Errorf("message = %q", r.Fields[0].Message)
				}
			},
		},
		{
			name: "second_part_refused",
			edit: func(c *engineConfig) {
				c.data.validate = func(context.Context, *bolttable.DB) ([]fieldError, error) {
					return nil, &wirestand.Error{Code: "items_invalid", Fields: []fieldError{{Path: "items.3", Code: "invalid"}}}
				}
			},
			check: func(t *testing.T, err error) { wantRefusal(t, err, "items_invalid", "items.3") },
		},
		{
			name: "check_error",
			edit: func(c *engineConfig) {
				c.data.validate = func(context.Context, *bolttable.DB) ([]fieldError, error) { return nil, errCheck }
			},
			check: func(t *testing.T, err error) {
				if !errors.Is(err, errCheck) {
					t.Errorf("err = %v, want the check's error", err)
				}
				if _, ok := errors.AsType[*refusal](err); ok {
					t.Errorf("err = %v, a refusal", err)
				}
			},
		},
		{
			name:    "file_does_not_open",
			garbage: true,
			check:   func(t *testing.T, err error) { wantInvalid(t, err, partData, "does not open", "damaged") },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ev events
			lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
				quietWith(c, &ev, "api")
				if tc.edit != nil {
					tc.edit(c)
				}
			}})
			parts := []string{partData, partSettings, partAccounts}
			archive := sourceArchive(t, parts...)
			if tc.garbage {
				archive = rawTar(sealedEntries(t, lf.s, testParts(partData), nil)...)
				parts = []string{partData}
			}
			before := scanTree(t, lf.dir)
			_, err := lf.run(t.Context(), archive, parts, false, true)
			tc.check(t, err)
			lf.assertUntouched(t, before)
			if got, want := ev.list(), []string{"api writes", "api resume writes"}; !slices.Equal(got, want) {
				t.Errorf("events = %q, want %q", got, want)
			}
		})
	}
}

func TestStageHashMismatchDeletesStaged(t *testing.T) {
	parts := []string{partSettings, partData}
	archive := slices.Clone(sourceArchive(t, parts...))
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		r := quietWith(c, &events{}, "api")[0]
		r.hooks[quietWrites] = func(context.Context) error {
			// The spool changes after the archive was verified.
			archive[bytes.LastIndex(archive, []byte(productMarker))] ^= 0xff
			return nil
		}
	}})
	before := scanTree(t, lf.dir)
	_, err := lf.run(t.Context(), archive, parts, false, false)
	wantInvalid(t, err, partData, "sha256")
	lf.assertUntouched(t, before)
}

func TestImportDisconnectBeforeCommitStagesNothing(t *testing.T) {
	for _, at := range []string{"maintenance", "staging", "validation"} {
		t.Run(at, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var ev events
			lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
				r := quietWith(c, &ev, "api")[0]
				switch at {
				case "maintenance":
					r.hooks[quietWrites] = func(context.Context) error { cancel(); return nil }
				case "staging":
					c.fs = &hookFS{fail: func(prev []fsCall, call fsCall) error {
						if call.op == "create" {
							cancel()
						}
						return nil
					}}
				case "validation":
					c.data.validate = func(context.Context, *bolttable.DB) ([]fieldError, error) { cancel(); return nil, nil }
				}
			}})
			parts := []string{partSettings, partData}
			archive := sourceArchive(t, parts...)
			before := scanTree(t, lf.dir)
			_, err := lf.run(ctx, archive, parts, false, false)
			if !errors.Is(err, context.Canceled) {
				t.Errorf("err = %v, want context.Canceled", err)
			}
			lf.assertUntouched(t, before)
			if got, want := ev.list(), []string{"api writes", "api resume writes"}; !slices.Equal(got, want) {
				t.Errorf("events = %q, want %q", got, want)
			}
		})
	}
}

func TestImportDisconnectAfterCommitFinishes(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var ev events
	var afterErr atomic.Value
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		r := quietWith(c, &ev, "api")[0]
		r.hooks[quietAll] = func(context.Context) error { cancel(); return nil }
		c.afterImport = func(ctx context.Context, _ Outcome) {
			if err := ctx.Err(); err != nil {
				afterErr.Store(err)
			}
		}
	}})
	archive := sourceArchive(t, partData)
	if _, err := lf.run(ctx, archive, []string{partData}, false, false); err != nil {
		t.Fatalf("import cancelled after its commit = %v", err)
	}
	if ctx.Err() == nil {
		t.Fatal("the request's context was not cancelled")
	}
	if lf.itemFound(t, targetItem) || !lf.itemFound(t, 1) {
		t.Error("the product file is not the archive's part")
	}
	want := []string{"api writes", "api all", "api resume all", "api resume writes"}
	if got := ev.list(); !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}
	if v := afterErr.Load(); v != nil {
		t.Errorf("AfterImport ran on a cancelled context: %v", v)
	}
	lf.assertNoStaging(t)
}

func TestSwapOrderAccountsSettingsData(t *testing.T) {
	hfs := &hookFS{}
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) { c.fs = hfs }})
	all := []string{partData, partSettings, partAccounts}
	lf.mustImport(t, sourceArchive(t, all...), all...)
	// The renames and directory syncs from the first rename to the kept
	// record's write.
	var got []string
	for _, c := range hfs.log() {
		if c.op == "writeAtomic" && c.paths[0] == lf.s.c.paths.Kept {
			break
		}
		if (c.op == "rename" || c.op == "syncDir") && (len(got) > 0 || c.op == "rename") {
			got = append(got, c.String())
		}
	}
	var want []string
	for _, part := range partOrder {
		live := lf.paths.live(part)
		want = append(want,
			"rename "+live+" -> "+preImportName(live),
			"syncDir "+filepath.Dir(live),
			"rename "+stagedName(live)+" -> "+live,
		)
	}
	// S3: each renamed entry's directory once, in swap order.
	want = append(want, "syncDir "+filepath.Dir(lf.paths.Accounts), "syncDir "+filepath.Dir(lf.paths.Data))
	if !slices.Equal(got, want) {
		t.Errorf("renames =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestStagedEntriesDurableBeforeCommit(t *testing.T) {
	hfs := &hookFS{}
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) { c.fs = hfs }})
	all := []string{partData, partSettings, partAccounts}
	lf.mustImport(t, sourceArchive(t, all...), all...)
	log := hfs.log()
	at := func(op, path string) int {
		return slices.IndexFunc(log, func(c fsCall) bool { return c.op == op && c.paths[0] == path })
	}
	marker := lf.s.c.paths.Marker
	commit := at("writeAtomic", marker)
	firstRename := slices.IndexFunc(log, func(c fsCall) bool { return c.op == "rename" })
	if commit < 0 || firstRename < 0 {
		t.Fatalf("no marker write or no rename in %v", log)
	}
	for _, part := range partOrder {
		staged := stagedName(lf.paths.live(part))
		created, synced := at("create", staged), at("fileSync", staged)
		dirSynced := slices.IndexFunc(log[max(synced, 0):], func(c fsCall) bool {
			return c.op == "syncDir" && c.paths[0] == filepath.Dir(staged)
		})
		if created < 0 || synced < created || dirSynced < 0 || synced+dirSynced > commit {
			t.Errorf("the staged %s file: created at %d, synced at %d, its directory synced %d later, the marker written at %d", part, created, synced, dirSynced, commit)
		}
	}
	markerSynced := slices.IndexFunc(log[commit:], func(c fsCall) bool {
		return c.op == "syncDir" && c.paths[0] == filepath.Dir(marker)
	})
	if markerSynced < 0 || commit+markerSynced > firstRename {
		t.Errorf("the marker's directory synced %d after its write at %d, the first rename at %d", markerSynced, commit, firstRename)
	}
}

func TestQuiescedInOrderResumedInReverse(t *testing.T) {
	var ev events
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		quietWith(c, &ev, "settings", "api", "jobs")
		c.afterImport = func(context.Context, Outcome) { ev.add("after import") }
	}})
	lf.mustImport(t, sourceArchive(t, partData), partData)
	want := []string{
		"settings writes", "api writes", "jobs writes",
		"settings all", "api all", "jobs all",
		"jobs resume all", "api resume all", "settings resume all",
		"after import",
		"jobs resume writes", "api resume writes", "settings resume writes",
	}
	if got := ev.list(); !slices.Equal(got, want) {
		t.Errorf("events =\n%q\nwant\n%q", got, want)
	}
}

func TestQuiesceRefusalStagesNothing(t *testing.T) {
	errQuiet := errors.New("the api cannot quiet")
	var ev events
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		rs := quietWith(c, &ev, "settings", "api", "jobs")
		rs[1].hooks[quietWrites] = func(context.Context) error { return errQuiet }
	}})
	archive := sourceArchive(t, partData)
	before := scanTree(t, lf.dir)
	_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
	if !errors.Is(err, errQuiet) {
		t.Errorf("err = %v, want the quiescer's error", err)
	}
	lf.assertUntouched(t, before)
	want := []string{"settings writes", "api writes", "settings resume writes"}
	if got := ev.list(); !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}
}

func TestAfterImportBeforeWritesResume(t *testing.T) {
	var ev events
	var lf *liveFixture
	var gotParts []string
	var servedImport bool
	lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
		quietWith(c, &ev, "api")
		c.afterImport = func(_ context.Context, o Outcome) {
			ev.add("after import")
			gotParts = o.Parts
			servedImport = lf.itemFound(t, 1) && !lf.itemFound(t, targetItem)
		}
	}})
	parts := []string{partData, partSettings}
	lf.mustImport(t, sourceArchive(t, parts...), parts...)
	want := []string{"api writes", "api all", "api resume all", "after import", "api resume writes"}
	if got := ev.list(); !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}
	if !slices.Equal(gotParts, []string{partSettings, partData}) {
		t.Errorf("AfterImport parts = %q", gotParts)
	}
	if !servedImport {
		t.Error("AfterImport ran before the imported file was served")
	}
}

func TestScheduledExportCancelledAtSwap(t *testing.T) {
	for _, name := range []string{"schedule", "request"} {
		t.Run(name, func(t *testing.T) {
			archive := sourceArchive(t, partData)
			hfs := &hookFS{}
			lf := importFixture(t, liveOptions{edit: func(c *engineConfig) { c.fs = hfs }})
			var bc blockingCopy
			bc.install(t)
			ctx := context.WithoutCancel(t.Context())
			if name == "request" {
				ctx = t.Context()
			}
			done := make(chan error, 1)
			go func() { done <- lf.s.Export(ctx, []string{partSettings}, io.Discard) }()
			waitClosed(t, bc.entered, "the export's copy to start")
			var copyReturned atomic.Bool
			hfs.fail = func(_ []fsCall, c fsCall) error {
				if c.op == "rename" && c.paths[0] == lf.paths.Data {
					copyReturned.Store(bc.returned.Load())
				}
				return nil
			}
			lf.mustImport(t, archive, partData)
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Errorf("the export = %v, want context.Canceled", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the export still runs 10 s after the import")
			}
			if !copyReturned.Load() {
				t.Error("the swap ran while the export's copy read the file")
			}
			var out bytes.Buffer
			if err := lf.s.Export(t.Context(), []string{partData}, &out); err != nil {
				t.Errorf("an export after the import = %v", err)
			}
		})
	}
}

// wantUnfinished fails t unless err is snapshot_unfinished at step and the
// process holds a live finish_failed of an import naming paths and
// wrapping cause.
func (lf *liveFixture) wantUnfinished(t *testing.T, err error, step string, cause error, paths ...string) {
	t.Helper()
	lf.wantUnfinishedOp(t, err, opImport, step, cause, paths...)
}

// wantUnfinishedOp is wantUnfinished of the operation op.
func (lf *liveFixture) wantUnfinishedOp(t *testing.T, err error, op, step string, cause error, paths ...string) {
	t.Helper()
	r := wantRefusal(t, err, codeUnfinished)
	if r.Detail["step"] != step {
		t.Errorf("step = %v, want %s", r.Detail["step"], step)
	}
	if members := slices.Sorted(maps.Keys(r.Detail)); !slices.Equal(members, []string{"step"}) {
		t.Errorf("detail members = %q, want the step alone", members)
	}
	o := lf.files.Outcome()
	b := o.Blocked
	if b == nil {
		t.Fatal("no blocked state")
	}
	if b.State != stateFinishFailed || !b.Live || !slices.Equal(b.Paths, paths) {
		t.Errorf("Blocked = %+v, want a live finish_failed naming %q", b, paths)
	}
	if !errors.Is(b.Err, cause) {
		t.Errorf("Blocked.Err = %v, want %v", b.Err, cause)
	}
	if o.Op != op || !o.Committed || o.Started.IsZero() {
		t.Errorf("Outcome = %+v, want a committed %s", o, op)
	}
	archive := sourceArchive(t, partData)
	_, err = lf.run(t.Context(), archive, []string{partData}, true, false)
	wantRefusal(t, err, codeBlocked)
	err = lf.s.Export(t.Context(), []string{partData}, io.Discard)
	wantRefusal(t, err, codeBlocked)
}

// noResume fails t when the events show maintenance ending.
func noResume(t *testing.T, ev *events) {
	t.Helper()
	for _, e := range ev.list() {
		if strings.Contains(e, "resume") {
			t.Errorf("maintenance ended (%q) after an unfinished commit", ev.list())
			return
		}
	}
}

var errInjected = errors.New("injected file system failure")

func TestRenameFailureAfterCommitIsLiveFinishFailed(t *testing.T) {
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
			all := []string{partData, partSettings, partAccounts}
			archive := sourceArchive(t, all...)
			_, err := lf.run(t.Context(), archive, all, false, false)
			lf.wantUnfinished(t, err, "swap", errInjected, lf.paths.Settings)
			if !errors.Is(lf.c.settings.live.Err(), errInjected) {
				t.Errorf("the settings handle's Err = %v, want the failure", lf.c.settings.live.Err())
			}
			if !maps.Equal(lf.content(t, partAccounts), archivePart(t, archive, partAccounts)) {
				t.Error("the accounts file, swapped first, is not the archive's part")
			}
			if !lf.itemFound(t, targetItem) {
				t.Error("the product file was swapped after the settings swap failed")
			}
			assertPresent(t, lf.s.c.paths.Marker, stagedName(lf.paths.Data))
			noResume(t, &ev)
		})
	}
}

func TestReopenFailureAfterCommitIsLiveFinishFailed(t *testing.T) {
	errHook := errors.New("the reopen's hook failed")
	var failing atomic.Bool
	var ev events
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		quietWith(c, &ev, "api")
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
	if !errors.Is(lf.c.data.live.Err(), errHook) {
		t.Errorf("the data handle's Err = %v, want the hook's error", lf.c.data.live.Err())
	}
	assertPresent(t, preImportName(lf.paths.Data), lf.paths.Data, lf.s.c.paths.Marker)
	noResume(t, &ev)
}

func TestCallPastDrainDeadlineIsFinishFailed(t *testing.T) {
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
	waitClosed(t, entered, "the internal writer's call")
	// A swap that ignored its deadline would wait for the call and succeed.
	time.AfterFunc(5*time.Second, func() { close(release) })
	start := time.Now()
	_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
	if waited := time.Since(start); waited > 5*time.Second {
		t.Errorf("the import waited %v for the call", waited)
	}
	lf.wantUnfinished(t, err, "swap", context.DeadlineExceeded, lf.paths.Data)
	if err := <-held; err != nil {
		t.Errorf("the held call = %v", err)
	}
	if !lf.itemFound(t, targetItem) {
		t.Error("the handle does not serve its file after the swap gave up")
	}
	assertAbsent(t, preImportName(lf.paths.Data))
	noResume(t, &ev)
}

func TestQuietAllPastBoundIsFinishFailed(t *testing.T) {
	orig := quietAllWait
	quietAllWait = 100 * time.Millisecond
	t.Cleanup(func() { quietAllWait = orig })
	var ev events
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		r := quietWith(c, &ev, "api")[0]
		r.hooks[quietAll] = func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
				return nil
			}
		}
	}})
	archive := sourceArchive(t, partData)
	_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
	lf.wantUnfinished(t, err, "quiet", context.DeadlineExceeded, lf.s.c.paths.Marker)
	if !lf.itemFound(t, targetItem) {
		t.Error("the product file was swapped past the quiet bound")
	}
	assertPresent(t, stagedName(lf.paths.Data))
	noResume(t, &ev)
}

func TestRecordFailureAfterCommitIsLiveFinishFailed(t *testing.T) {
	for _, tc := range []struct {
		match func(lf *liveFixture, prev []fsCall, c fsCall) bool
		path  func(lf *liveFixture) string
		name  string
		step  string
	}{
		{
			name: "sync_directories",
			step: "sync",
			match: func(lf *liveFixture, prev []fsCall, c fsCall) bool {
				return c.op == "syncDir" && lastIs(prev, "rename", stagedName(lf.paths.Data))
			},
			path: func(lf *liveFixture) string { return filepath.Dir(lf.paths.Data) },
		},
		{
			name: "kept_record",
			step: "keep",
			match: func(lf *liveFixture, _ []fsCall, c fsCall) bool {
				return c.op == "writeAtomic" && c.paths[0] == lf.s.c.paths.Kept
			},
			path: func(lf *liveFixture) string { return lf.s.c.paths.Kept },
		},
		{
			name: "kept_record_sync",
			step: "keep",
			match: func(lf *liveFixture, prev []fsCall, c fsCall) bool {
				return c.op == "syncDir" && lastIs(prev, "writeAtomic", lf.s.c.paths.Kept)
			},
			path: func(lf *liveFixture) string { return lf.s.c.paths.Kept },
		},
		{
			name: "staged_lock",
			step: "finish",
			match: func(lf *liveFixture, _ []fsCall, c fsCall) bool {
				return c.op == "remove" && c.paths[0] == lockName(stagedName(lf.paths.Data))
			},
			path: func(lf *liveFixture) string { return lf.s.c.paths.Marker },
		},
		{
			name: "staged_lock_sync",
			step: "finish",
			match: func(lf *liveFixture, prev []fsCall, c fsCall) bool {
				return c.op == "syncDir" && lastIs(prev, "remove", lockName(stagedName(lf.paths.Data)))
			},
			path: func(lf *liveFixture) string { return lf.s.c.paths.Marker },
		},
		{
			name: "marker",
			step: "finish",
			match: func(lf *liveFixture, _ []fsCall, c fsCall) bool {
				return c.op == "remove" && c.paths[0] == lf.s.c.paths.Marker
			},
			path: func(lf *liveFixture) string { return lf.s.c.paths.Marker },
		},
		{
			name: "marker_sync",
			step: "finish",
			match: func(lf *liveFixture, prev []fsCall, c fsCall) bool {
				return c.op == "syncDir" && lastIs(prev, "remove", lf.s.c.paths.Marker)
			},
			path: func(lf *liveFixture) string { return lf.s.c.paths.Marker },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ev events
			var lf *liveFixture
			lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
				quietWith(c, &ev, "api")
				c.fs = &hookFS{fail: failOnce(errInjected, func(prev []fsCall, call fsCall) bool { return tc.match(lf, prev, call) })}
			}})
			archive := sourceArchive(t, partData)
			_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
			lf.wantUnfinished(t, err, tc.step, errInjected, tc.path(lf))
			if lf.itemFound(t, targetItem) {
				t.Error("the product file is not the archive's part")
			}
			noResume(t, &ev)
		})
	}
}

func TestCommitFailureBacksOut(t *testing.T) {
	for _, at := range []string{"marker", "marker_sync"} {
		t.Run(at, func(t *testing.T) {
			var ev events
			var lf *liveFixture
			lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
				quietWith(c, &ev, "api")
				c.fs = &hookFS{fail: failOnce(errInjected, func(prev []fsCall, call fsCall) bool {
					if at == "marker" {
						return call.op == "writeAtomic" && call.paths[0] == lf.s.c.paths.Marker
					}
					return call.op == "syncDir" && lastIs(prev, "writeAtomic", lf.s.c.paths.Marker)
				})}
			}})
			parts := []string{partSettings, partData}
			archive := sourceArchive(t, parts...)
			before := scanTree(t, lf.dir)
			_, err := lf.run(t.Context(), archive, parts, false, false)
			if !errors.Is(err, errInjected) {
				t.Errorf("err = %v, want the failure", err)
			}
			if _, ok := errors.AsType[*refusal](err); ok {
				t.Errorf("err = %v, a refusal", err)
			}
			lf.assertUntouched(t, before)
			if got, want := ev.list(), []string{"api writes", "api resume writes"}; !slices.Equal(got, want) {
				t.Errorf("events = %q, want %q", got, want)
			}
			lf.mustImport(t, archive, parts...)
		})
	}
}

func TestCommitBackoutFailureIsFinishFailed(t *testing.T) {
	var ev events
	var lf *liveFixture
	lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
		quietWith(c, &ev, "api")
		syncFail := failOnce(errInjected, func(prev []fsCall, call fsCall) bool {
			return call.op == "syncDir" && lastIs(prev, "writeAtomic", lf.s.c.paths.Marker)
		})
		removeFail := failOnce(errInjected, func(_ []fsCall, call fsCall) bool {
			return call.op == "remove" && call.paths[0] == lf.s.c.paths.Marker
		})
		c.fs = &hookFS{fail: func(prev []fsCall, call fsCall) error {
			return errors.Join(syncFail(prev, call), removeFail(prev, call))
		}}
	}})
	archive := sourceArchive(t, partData)
	_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
	lf.wantUnfinished(t, err, "commit", errInjected, lf.s.c.paths.Marker)
	assertPresent(t, lf.s.c.paths.Marker, stagedName(lf.paths.Data))
	if !lf.itemFound(t, targetItem) {
		t.Error("the product file was swapped after a commit whose marker is in doubt")
	}
	noResume(t, &ev)
}

func TestStagedLocksGoLiveLockStays(t *testing.T) {
	lf := importFixture(t, liveOptions{})
	all := []string{partData, partSettings, partAccounts}
	lf.mustImport(t, sourceArchive(t, all...), all...)
	for _, part := range partOrder {
		live := lf.paths.live(part)
		assertAbsent(t, lockName(stagedName(live)))
		assertPresent(t, lockName(live))
		assertLocked(t, live)
	}
	for _, part := range partOrder {
		if err := lf.c.part(part).live.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := lf.files.Close(); err != nil {
		t.Fatal(err)
	}
	for _, part := range partOrder {
		assertPresent(t, lockName(lf.paths.live(part)))
	}
}

func TestDataOnlyImportLeavesSettingsFile(t *testing.T) {
	lf := importFixture(t, liveOptions{})
	archive := sourceArchive(t, partData)
	var kept []string
	for _, part := range []string{partSettings, partAccounts} {
		live := lf.paths.live(part)
		kept = append(kept, fileSum(t, live), fileSum(t, lockName(live)))
	}
	lf.mustImport(t, archive, partData)
	var after []string
	for _, part := range []string{partSettings, partAccounts} {
		live := lf.paths.live(part)
		after = append(after, fileSum(t, live), fileSum(t, lockName(live)))
		assertAbsent(t, preImportName(live), stagedName(live))
	}
	if !slices.Equal(kept, after) {
		t.Error("a data-only import changed the settings or accounts file")
	}
	if lf.itemFound(t, targetItem) {
		t.Error("the product file is not the archive's part")
	}
}

func TestSettingsOnlyImportLeavesOtherFiles(t *testing.T) {
	var checked []string
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		c.settings.validate = func(_ context.Context, db *bolttable.DB) ([]fieldError, error) {
			checked = append(checked, db.Path())
			return nil, nil
		}
	}})
	archive := sourceArchive(t, partSettings)
	sums := map[string]string{}
	for _, part := range []string{partData, partAccounts} {
		sums[part] = fileSum(t, lf.paths.live(part))
	}
	lf.mustImport(t, archive, partSettings)
	for part, sum := range sums {
		if fileSum(t, lf.paths.live(part)) != sum {
			t.Errorf("a settings-only import changed the %s file", part)
		}
		assertAbsent(t, preImportName(lf.paths.live(part)))
	}
	if !slices.Equal(checked, []string{stagedName(lf.paths.Settings)}) {
		t.Errorf("the settings check ran on %q, want the staged file once", checked)
	}
	if !maps.Equal(lf.content(t, partSettings), archivePart(t, archive, partSettings)) {
		t.Error("the settings file is not the archive's part")
	}
}

func TestImportIntoAbsentLive(t *testing.T) {
	lf := importFixture(t, liveOptions{unopened: []string{partData}})
	assertAbsent(t, lf.paths.Data)
	archive := sourceArchive(t, partData)
	lf.mustImport(t, archive, partData)
	if err := lf.c.data.live.Err(); err != nil {
		t.Fatalf("the data handle after the import: %v", err)
	}
	if !maps.Equal(lf.content(t, partData), archivePart(t, archive, partData)) {
		t.Error("the product file is not the archive's part")
	}
	assertAbsent(t, preImportName(lf.paths.Data))
	k, ok := lf.files.Kept()
	if !ok || len(k.Parts) != 0 {
		t.Errorf("Kept = %+v, %v, want a generation with nothing to put back", k, ok)
	}
	files, _ := lf.keptRecord(t)["files"].([]any)
	if len(files) != 1 || files[0].(map[string]any)["live_absent"] != true {
		t.Errorf("kept record files = %v, want the data file live_absent", files)
	}
	lf.assertNoStaging(t)
}

func TestImportWithoutHandle(t *testing.T) {
	archive := sourceArchive(t, partData, partAccounts)
	f, s, _ := cliFixture(t)
	before := map[string]map[string]string{}
	for _, part := range partOrder {
		before[part] = walkFile(t, f.paths.live(part))
	}
	if _, err := s.importArchive(t.Context(), &importRequest{
		archive: bytes.NewReader(archive), size: int64(len(archive)), parts: []string{partData},
	}); err != nil {
		t.Fatalf("import without a handle = %v", err)
	}
	if !maps.Equal(walkFile(t, f.paths.Data), archivePart(t, archive, partData)) {
		t.Error("the product file is not the archive's part")
	}
	if !maps.Equal(walkFile(t, preImportName(f.paths.Data)), before[partData]) {
		t.Error("the replaced product file is not kept")
	}
	for _, part := range []string{partSettings, partAccounts} {
		if !maps.Equal(walkFile(t, f.paths.live(part)), before[part]) {
			t.Errorf("the %s file changed", part)
		}
	}
	assertLocked(t, f.paths.Data)
	assertAbsent(t, stagedName(f.paths.Data), lockName(stagedName(f.paths.Data)), s.c.paths.Marker)
}

func TestImportReplacesStaleStagedFile(t *testing.T) {
	lf := importFixture(t, liveOptions{})
	staged := stagedName(lf.paths.Data)
	put(t, staged, "staging no commit names")
	put(t, lockName(staged), "")
	archive := sourceArchive(t, partData)
	lf.mustImport(t, archive, partData)
	if !maps.Equal(lf.content(t, partData), archivePart(t, archive, partData)) {
		t.Error("the data file is not the archive's part")
	}
	lf.assertNoStaging(t)
}
