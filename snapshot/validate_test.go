package snapshot

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/internal/wirestand"
)

// requestKey carries a value of the request's context to a part's check.
type requestKey struct{}

// otherKeyLogin is the account login a staged accounts file holds when the
// fake accounts check reads it as made under another key file.
const otherKeyLogin = "made-under-another-key"

// accountsKeyCheck is an accounts validate answering ErrKeyMismatch when
// the staged file's account at key 9 is otherKeyLogin.
func accountsKeyCheck(_ context.Context, db *bolttable.DB) ([]fieldError, error) {
	var got account
	if err := db.View(context.Background(), func(tx *bolttable.ReadTx) error {
		var err error
		got, _, err = accountRows.Get(tx, 9)
		return err
	}); err != nil {
		return nil, err
	}
	if got.Login == otherKeyLogin {
		return nil, fmt.Errorf("%w: the file records key id 1f2e", ErrKeyMismatch)
	}
	return nil, nil
}

func TestPartCheckKeyMismatch(t *testing.T) {
	t.Run("restore_from_copy", func(t *testing.T) {
		lf := importFixture(t, liveOptions{edit: func(c *engineConfig) { c.accounts.validate = accountsKeyCheck }})
		accountsFile(t, lf.paths.Accounts+".v1", otherKeyLogin)
		before := scanTree(t, lf.dir)
		_, err := lf.restoreCopy(t.Context(), partAccounts)
		r := wantRefusal(t, err, codeKeyMismatch, partAccounts)
		if len(r.Fields) == 1 && !strings.Contains(r.Fields[0].Message, "another key") {
			t.Errorf("message = %q, want it to name another key file", r.Fields[0].Message)
		}
		lf.assertUntouched(t, before)
	})
	t.Run("restore_from_copy_same_key", func(t *testing.T) {
		lf := importFixture(t, liveOptions{edit: func(c *engineConfig) { c.accounts.validate = accountsKeyCheck }})
		accountsFile(t, lf.paths.Accounts+".v1", "copy-row")
		if _, err := lf.restoreCopy(t.Context(), partAccounts); err != nil {
			t.Fatalf("restore from a copy under this key = %v", err)
		}
	})
	t.Run("reset", func(t *testing.T) {
		lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
			c.accounts.reset = func(context.Context, *bolttable.DB) error {
				return fmt.Errorf("record the key id: %w", ErrKeyMismatch)
			}
		}})
		before := scanTree(t, lf.dir)
		_, err := lf.s.reset(t.Context(), partAccounts)
		wantRefusal(t, err, codeKeyMismatch, partAccounts)
		lf.assertUntouched(t, before)
	})
}

// writeAccount writes login at key into db and answers the request
// context's value it read.
func writeAccount(ctx context.Context, db *bolttable.DB, key uint64, login string) (string, error) {
	v, _ := ctx.Value(requestKey{}).(string)
	return v, db.Update(ctx, func(tx *bolttable.Tx) error {
		return accountRows.Put(tx, key, &account{Login: login})
	})
}

func TestPartCheckWritesStagedFile(t *testing.T) {
	const written = 42
	ctx := context.WithValue(t.Context(), requestKey{}, "request-7")
	t.Run("validate", func(t *testing.T) {
		var seen string
		lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
			c.accounts.validate = func(ctx context.Context, db *bolttable.DB) ([]fieldError, error) {
				var err error
				seen, err = writeAccount(ctx, db, written, "replaced by request-7")
				return nil, err
			}
		}})
		archive := sourceArchive(t, partAccounts)
		if _, err := lf.run(ctx, archive, []string{partAccounts}, false, false); err != nil {
			t.Fatalf("import = %v", err)
		}
		if seen != "request-7" {
			t.Errorf("validate read %q from its context, want the request's", seen)
		}
		if !lf.accountFound(t, written) {
			t.Error("the entry validate wrote is not in the imported file")
		}
	})
	t.Run("refused_validate", func(t *testing.T) {
		lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
			c.accounts.validate = func(ctx context.Context, db *bolttable.DB) ([]fieldError, error) {
				if _, err := writeAccount(ctx, db, written, "replaced"); err != nil {
					return nil, err
				}
				return nil, &wirestand.Error{Code: "accounts_invalid", Fields: []fieldError{{Path: "users", Code: "invalid"}}}
			}
		}})
		archive := sourceArchive(t, partAccounts)
		before := scanTree(t, lf.dir)
		_, err := lf.run(ctx, archive, []string{partAccounts}, false, false)
		wantRefusal(t, err, "accounts_invalid", "users")
		lf.assertUntouched(t, before)
		if lf.accountFound(t, written) {
			t.Error("a refused validate's entry reached the live file")
		}
	})
	t.Run("reset", func(t *testing.T) {
		var seen string
		lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
			c.accounts.reset = func(ctx context.Context, db *bolttable.DB) error {
				var err error
				seen, err = writeAccount(ctx, db, written, "reset by request-7")
				return err
			}
		}})
		if _, err := lf.s.reset(ctx, partAccounts); err != nil {
			t.Fatalf("reset = %v", err)
		}
		if seen != "request-7" {
			t.Errorf("reset read %q from its context, want the request's", seen)
		}
		if !lf.accountFound(t, written) {
			t.Error("the entry reset wrote is not in the new file")
		}
	})
}

// layered is a product schema with a derived namespace, view, beside the
// product rows, each table's codec at its own version.
type layered struct {
	schema *bolttable.Schema
	items  *bolttable.Table[uint64, item]
	counts *bolttable.Table[uint64, item]
}

func newLayered(product, view uint32) layered {
	s := bolttable.NewSchema("product")
	return layered{
		schema: s,
		items:  bolttable.Must(bolttable.Define(bolttable.Must(s.Namespace("product")), 1, "items", bolttable.Uint64Key{}, bolttable.JSON[item](product), bolttable.TableOptions{})),
		counts: bolttable.Must(bolttable.Define(bolttable.Must(s.Namespace("view")), 2, "counts", bolttable.Uint64Key{}, bolttable.JSON[item](view), bolttable.TableOptions{})),
	}
}

// layeredFile is a data file's bytes under l, one item and one view row.
func layeredFile(t *testing.T, l layered) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source.db")
	db, err := bolttable.Open(path, l.schema, bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		if err := l.items.Put(tx, 3, &item{Name: "archived item"}); err != nil {
			return err
		}
		return l.counts.Put(tx, 3, &item{Name: "archived count"})
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// derivedOnly resets the view namespace alone.
var derivedOnly = bolttable.ResetPolicy{Allow: func(n bolttable.NamespaceDigest) bool { return n.Name == "view" }, Keep: 2}

// rowFound reports whether table holds key in the data part's live file.
func (lf *liveFixture) rowFound(t *testing.T, table *bolttable.Table[uint64, item], key uint64) bool {
	t.Helper()
	var found bool
	if err := lf.c.data.live.View(t.Context(), func(tx *bolttable.ReadTx) error {
		var err error
		_, found, err = table.Get(tx, key)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

// oldCopies is every .old file under dir, which a reset with Keep above 0
// leaves.
func oldCopies(t *testing.T, dir string) []string {
	t.Helper()
	var found []string
	for name := range scanTree(t, dir) {
		if strings.HasSuffix(name, ".old") {
			found = append(found, name)
		}
	}
	return found
}

func TestStagedOpenUsesPartResetPolicy(t *testing.T) {
	t.Run("derived_namespace_reset", func(t *testing.T) {
		running := newLayered(1, 2)
		lf := importFixture(t, liveOptions{data: &dataFile{schema: running.schema, reset: derivedOnly}})
		archive := rawTar(sealedEntries(t, lf.s, map[string][]byte{partData: layeredFile(t, newLayered(1, 1))}, nil)...)
		ans, err := lf.run(t.Context(), archive, []string{partData}, false, false)
		if err != nil {
			t.Fatalf("import of a file differing in a derived namespace = %v", err)
		}
		if want := viewReset(); !maps.EqualFunc(ans.reset, want, slices.Equal) {
			t.Errorf("the answer's reset = %v, want %v", ans.reset, want)
		}
		if !lf.rowFound(t, running.items, 3) {
			t.Error("the archive's product row is gone")
		}
		if lf.rowFound(t, running.counts, 3) {
			t.Error("the derived namespace was not reset")
		}
		if got := oldCopies(t, lf.dir); len(got) > 0 {
			t.Errorf("the staged open kept copies %q", got)
		}
		lf.assertNoStaging(t)
	})
	t.Run("product_namespace_refused", func(t *testing.T) {
		lf := importFixture(t, liveOptions{data: &dataFile{schema: newLayered(2, 1).schema, reset: derivedOnly}})
		archive := rawTar(sealedEntries(t, lf.s, map[string][]byte{partData: layeredFile(t, newLayered(1, 1))}, nil)...)
		before := scanTree(t, lf.dir)
		_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
		wantInvalid(t, err, partData, "does not open", "format")
		lf.assertUntouched(t, before)
	})
	t.Run("refused_after_reset", func(t *testing.T) {
		lf := importFixture(t, liveOptions{data: &dataFile{schema: newLayered(1, 2).schema, reset: derivedOnly}, edit: func(c *engineConfig) {
			c.data.validate = func(context.Context, *bolttable.DB) ([]fieldError, error) {
				return nil, &wirestand.Error{Code: "items_invalid", Fields: []fieldError{{Path: "items.3", Code: "invalid"}}}
			}
		}})
		archive := rawTar(sealedEntries(t, lf.s, map[string][]byte{partData: layeredFile(t, newLayered(1, 1))}, nil)...)
		before := scanTree(t, lf.dir)
		_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
		wantRefusal(t, err, "items_invalid", "items.3")
		lf.assertUntouched(t, before)
	})
}

// viewReset is the Reset of an import whose data file's view namespace was
// reset.
func viewReset() map[string][]string { return map[string][]string{partData: {"view"}} }

// recordOutcomes is an afterImport appending each Outcome it is handed.
func recordOutcomes(got *[]Outcome) func(context.Context, Outcome) {
	return func(_ context.Context, o Outcome) { *got = append(*got, o) }
}

// wantImportOutcome fails t unless got is one committed import of data
// whose staged open reset the view namespace.
func wantImportOutcome(t *testing.T, got []Outcome) {
	t.Helper()
	if len(got) != 1 {
		t.Fatalf("afterImport ran %d times, want once", len(got))
	}
	o := got[0]
	if o.Op != opImport || !o.Committed || !slices.Equal(o.Parts, []string{partData}) || o.Blocked != nil {
		t.Errorf("afterImport's Outcome = %+v, want a committed import of [data]", o)
	}
	if !maps.EqualFunc(o.Reset, viewReset(), slices.Equal) {
		t.Errorf("afterImport's Reset = %v, want %v", o.Reset, viewReset())
	}
}

func TestImportResetReachesAfterImport(t *testing.T) {
	data := &dataFile{schema: newLayered(1, 2).schema, reset: derivedOnly}
	t.Run("live", func(t *testing.T) {
		var got []Outcome
		lf := importFixture(t, liveOptions{data: data, edit: func(c *engineConfig) { c.afterImport = recordOutcomes(&got) }})
		archive := rawTar(sealedEntries(t, lf.s, map[string][]byte{partData: layeredFile(t, newLayered(1, 1))}, nil)...)
		lf.mustImport(t, archive, partData)
		wantImportOutcome(t, got)
	})
	t.Run("finished_at_start", func(t *testing.T) {
		var got []Outcome
		var lf *liveFixture
		lf = importFixture(t, liveOptions{data: data, edit: func(c *engineConfig) {
			c.afterImport = recordOutcomes(&got)
			c.fs = &hookFS{fail: failOnce(errInjected, func(_ []fsCall, call fsCall) bool {
				return call.op == "rename" && call.paths[0] == stagedName(lf.paths.Data)
			})}
		}})
		archive := rawTar(sealedEntries(t, lf.s, map[string][]byte{partData: layeredFile(t, newLayered(1, 1))}, nil)...)
		if _, err := lf.run(t.Context(), archive, []string{partData}, false, false); refusalCode(err) != codeUnfinished {
			t.Fatalf("import = %v, want %s", err, codeUnfinished)
		}
		if len(got) != 0 {
			t.Fatalf("afterImport ran for an unfinished import: %+v", got)
		}
		files := lf.restart(t)
		start := files.Outcome()
		if !maps.EqualFunc(start.Reset, viewReset(), slices.Equal) || !slices.Equal(start.Parts, []string{partData}) {
			t.Fatalf("the start's Outcome = %+v, want an import of [data] resetting %v", start, viewReset())
		}
		start.Parts[0], start.Reset[partData][0] = "changed", "changed"
		if again := files.Outcome(); again.Parts[0] != partData || again.Reset[partData][0] != "view" {
			t.Errorf("Outcome after the caller's edit = %+v, want a copy", again)
		}
		running := newLayered(1, 2)
		next := processOver(t, lf.fixture, files, liveOptions{data: &dataFile{schema: running.schema, reset: derivedOnly}, edit: func(c *engineConfig) {
			c.afterImport = recordOutcomes(&got)
		}})
		wantImportOutcome(t, got)
		if !next.rowFound(t, running.items, 3) {
			t.Error("the finished import's product row is not in the data file")
		}
	})
}

func TestStagedOpenWithoutHandle(t *testing.T) {
	running := newLayered(1, 2)
	f, s := handlelessFixture(t, file{schema: running.schema, version: 1, resetPolicy: derivedOnly})
	files := s.c.files
	db, err := bolttable.Open(f.paths.Data, running.schema, bolttable.Options{Lock: files.Lock(partData)})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	archive := rawTar(sealedEntries(t, s, map[string][]byte{partData: layeredFile(t, newLayered(1, 1))}, nil)...)
	ans, err := s.restore(t.Context(), &restoreRequest{archive: bytes.NewReader(archive), size: int64(len(archive)), part: partData})
	if err != nil {
		t.Fatalf("restore without a handle of a file differing in a derived namespace = %v", err)
	}
	if !maps.EqualFunc(ans.reset, viewReset(), slices.Equal) {
		t.Errorf("the answer's reset = %v, want %v", ans.reset, viewReset())
	}
	db, err = bolttable.Open(f.paths.Data, running.schema, bolttable.Options{Lock: files.Lock(partData)})
	if err != nil {
		t.Fatalf("open the restored file as the app does: %v", err)
	}
	defer func() { _ = db.Close() }()
	if r := db.OpenReport(); len(r.Reset) > 0 {
		t.Errorf("the restored file still needed a reset: %v", r.Reset)
	}
	if err := db.View(t.Context(), func(tx *bolttable.ReadTx) error {
		if _, found, err := running.items.Get(tx, 3); err != nil || !found {
			t.Errorf("the archive's product row: found %v, %v", found, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestExportWithoutHandleOpensAsTheApp(t *testing.T) {
	running := newLayered(1, 2)
	f, s := handlelessFixture(t, file{schema: running.schema, version: 1, resetPolicy: derivedOnly})
	if err := os.WriteFile(f.paths.Data, layeredFile(t, newLayered(1, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	if err := s.Export(t.Context(), []string{partData}, &archive); err != nil {
		t.Fatalf("export without a handle of a file the app's open resets = %v", err)
	}
	if got := archivePart(t, archive.Bytes(), partData); len(got) == 0 {
		t.Error("the archive's data part is empty")
	}
	if got := oldCopies(t, f.dir); len(got) != 1 {
		t.Errorf("copies kept = %q, want the one the app's policy keeps", got)
	}
}

// newerStamp refuses a data file holding the archived item, as a store's
// Inspect refuses a file a newer build stamped.
func newerStamp(l layered) func(*bolttable.ReadTx) error {
	return func(tx *bolttable.ReadTx) error {
		if _, found, err := l.items.Get(tx, 3); err != nil || found {
			return errors.Join(err, fmt.Errorf("stamped by store 9: %w", bolttable.ErrNewerBuild))
		}
		return nil
	}
}

// handlelessFixture is a Snapshot of a process that opens no handle, its
// data part's file data.
func handlelessFixture(t *testing.T, data file) (*fixture, *Snapshot) {
	t.Helper()
	f := newFixture(t)
	files := recoverFixture(t, f.paths)
	c := &engineConfig{
		paths: f.paths, files: files, keys: fakeKeys{}, app: "media_app", appVersion: "3.2.0",
		spoolDir: f.spool, accountsSchema: AccountsSchema{Store: 4, Codec: 1},
	}
	for _, part := range partOrder {
		*c.part(part) = file{schema: schemaOf(part), version: 1}
	}
	c.data = data
	s, err := newSnapshot(c)
	if err != nil {
		t.Fatal(err)
	}
	return f, s
}

func TestStagedOpenRunsPartInspect(t *testing.T) {
	running := newLayered(1, 1)
	t.Run("handle", func(t *testing.T) {
		lf := importFixture(t, liveOptions{data: &dataFile{schema: running.schema, inspect: newerStamp(running)}})
		archive := rawTar(sealedEntries(t, lf.s, map[string][]byte{partData: layeredFile(t, running)}, nil)...)
		before := scanTree(t, lf.dir)
		_, err := lf.run(t.Context(), archive, []string{partData}, false, false)
		wantInvalid(t, err, partData, "does not open", "newer")
		lf.assertUntouched(t, before)
		if err := lf.c.data.live.Err(); err != nil {
			t.Errorf("the data handle's Err = %v, want it open", err)
		}
	})
	t.Run("without_handle", func(t *testing.T) {
		f, s := handlelessFixture(t, file{schema: running.schema, version: 1, inspect: newerStamp(running)})
		archive := rawTar(sealedEntries(t, s, map[string][]byte{partData: layeredFile(t, running)}, nil)...)
		before := scanTree(t, f.dir)
		_, err := s.restore(t.Context(), &restoreRequest{archive: bytes.NewReader(archive), size: int64(len(archive)), part: partData})
		wantInvalid(t, err, partData, "does not open", "newer")
		if after := scanTree(t, f.dir); !maps.Equal(before, after) {
			t.Errorf("the tree changed:\nbefore %v\nafter  %v", before, after)
		}
	})
	t.Run("export_without_handle", func(t *testing.T) {
		f, s := handlelessFixture(t, file{schema: running.schema, version: 1, inspect: newerStamp(running)})
		if err := os.WriteFile(f.paths.Data, layeredFile(t, running), 0o600); err != nil {
			t.Fatal(err)
		}
		var archive bytes.Buffer
		err := s.Export(t.Context(), []string{partData}, &archive)
		if !errors.Is(err, bolttable.ErrNewerBuild) {
			t.Errorf("export of a file the app's Inspect refuses = %v, want ErrNewerBuild", err)
		}
		if archive.Len() > 0 {
			t.Errorf("the refused export wrote %d bytes", archive.Len())
		}
	})
}
