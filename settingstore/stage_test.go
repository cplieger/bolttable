package settingstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/internal/wirestand"
)

// stagedUnchanged wants the staged file to hold the bytes it held before
// stage.
func stagedUnchanged(t *testing.T, st *staging) {
	t.Helper()
	got, err := os.ReadFile(st.path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, st.before) {
		t.Error("the staged file changed under a refused stage")
	}
}

// stagedRow reads the staged file's row and audit entries.
func stagedRow(t *testing.T, st *staging) (*row, []Entry) {
	t.Helper()
	raw, found, entries := fileState(t, st.path)
	if !found {
		t.Fatal("the staged file holds no document row")
	}
	r, err := decodeRow(raw)
	if err != nil {
		t.Fatal(err)
	}
	return r, entries
}

// ceilingCheck refuses a library ceiling above 10 and records what it was
// given.
type ceilingCheck struct {
	ctx        context.Context
	next, prev []testDoc
}

func (cc *ceilingCheck) validate(ctx context.Context, _ *bolttable.ReadTx, next, prev *testDoc) []fieldError {
	cc.ctx = ctx
	cc.next, cc.prev = append(cc.next, *next), append(cc.prev, *prev)
	if next.Library.Ceiling > 10 {
		return []fieldError{{Path: "library.ceiling", Code: "range", Message: "above the hosts' ceiling"}}
	}
	return nil
}

func TestStageRefusesWithFieldErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	var cc ceilingCheck
	c.sections[1].validate = cc.validate
	s := openStore(t, c)
	if _, err := saveSection(t, s, "library", libraryBody(8080, 6)); err != nil {
		t.Fatal(err)
	}
	cc = ceilingCheck{}
	live := liveRow(t, c.live)
	ctx := context.WithValue(t.Context(), ctxKey{}, "import")
	st := stageArchive(ctx, t, s, path, archiveOf(t, storedRow(1, libraryDocument(9000, 20), `{}`)))
	fieldsAre(t, wantRefusal(t, st.err, codeInvalid), fieldError{Path: "library.ceiling", Code: "range"})
	stagedUnchanged(t, &st)
	if !bytes.Equal(liveRow(t, c.live), live) {
		t.Error("the live row changed under a refused stage")
	}
	if len(cc.next) != 1 || cc.next[0].Library.Ceiling != 20 || cc.prev[0].Library.Ceiling != 6 {
		t.Errorf("validator given next %+v, prev %+v; want the staged ceiling 20 against the running 6", cc.next, cc.prev)
	}
	if cc.ctx == nil || cc.ctx.Value(ctxKey{}) != "import" {
		t.Error("the validator did not receive stage's context")
	}

	t.Run("every_section_checked", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		c.sections[0].validate = func(_ context.Context, _ *bolttable.ReadTx, next, _ *testDoc) []fieldError {
			if strings.HasPrefix(next.Arr.URL, "http:") {
				return []fieldError{{Path: "arr.url", Code: "scheme", Message: "https only"}}
			}
			return nil
		}
		c.sections[1].validate = (&ceilingCheck{}).validate
		s := openStore(t, c)
		st := stageArchive(t.Context(), t, s, path, archiveOf(t, storedRow(1, libraryDocument(9000, 20), `{}`)))
		fieldsAre(t, wantRefusal(t, st.err, codeInvalid),
			fieldError{Path: "arr.url", Code: "scheme"}, fieldError{Path: "library.ceiling", Code: "range"})
		stagedUnchanged(t, &st)
	})

	t.Run("field_errors_capped", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		s := openStore(t, c)
		c.sections[1].validate = func(context.Context, *bolttable.ReadTx, *testDoc, *testDoc) []fieldError {
			return slices.Repeat([]fieldError{{Path: "library.port", Code: "range", Message: "no"}}, 150)
		}
		st := stageArchive(t.Context(), t, s, path, archiveOf(t, storedRow(1, libraryDocument(9000, 4), `{}`)))
		if r := wantRefusal(t, st.err, codeInvalid); len(r.Fields) != maxFieldErrors {
			t.Errorf("fields = %d, want %d", len(r.Fields), maxFieldErrors)
		}
	})

	t.Run("defaults_as_prev_while_closed", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		putRow(t, path, storedRow(2, defaultDocument, `{}`))
		c, _ := testConfigAt(t, path)
		var cc ceilingCheck
		c.sections[1].validate = cc.validate
		s := openStoreClosed(t, c)
		st := stageArchive(t.Context(), t, s, path, archiveOf(t, storedRow(1, libraryDocument(9000, 6), `{}`)))
		if st.err != nil {
			t.Fatal(st.err)
		}
		if len(cc.prev) != 1 || !reflect.DeepEqual(cc.prev[0], testDefaults()) {
			t.Errorf("prev = %+v, want the defaults", cc.prev)
		}
	})
}

// openStoreClosed starts a store over c whose handle's open is refused.
func openStoreClosed(t *testing.T, c *engineConfig[testDoc]) *Store[testDoc] {
	t.Helper()
	s, err := open(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.live.Open(); err == nil {
		t.Fatal("Open = nil, want the handle closed")
	}
	return s
}

func TestStageRefusesUndecodableDocument(t *testing.T) {
	for name, raw := range map[string]string{
		"not_json":         `{"schema":1,`,
		"no_schema":        `{"revision":1,"sections":{"arr":1,"library":1},"marks":{},"document":` + defaultDocument + `}`,
		"unknown_member":   storedRow(1, `{"arr":{"url":"u","api_key":null,"indexers":[],"extra":1},"library":{"port":1,"ceiling":1}}`, `{}`),
		"case_variant":     storedRow(1, `{"arr":{"URL":"u","api_key":null,"indexers":[]},"library":{"port":1,"ceiling":1}}`, `{}`),
		"duplicate_member": storedRow(1, `{"arr":{"url":"u","url":"v","api_key":null,"indexers":[]},"library":{"port":1,"ceiling":1}}`, `{}`),
		"missing_section":  `{"schema":1,"revision":1,"sections":{"arr":1},"changed":{"arr":"2026-11-01T08:00:00Z"},"marks":{},"components":{},"document":` + defaultDocument + `}`,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			c, _ := testConfigAt(t, path)
			s := openStore(t, c)
			st := stageArchive(t.Context(), t, s, path, archiveOf(t, raw))
			wantRefusal(t, st.err, codeSnapshotInvalid)
			stagedUnchanged(t, &st)
		})
	}

	t.Run("no_row", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		s := openStore(t, c)
		empty := filepath.Join(t.TempDir(), "empty.db")
		db, err := bolttable.Open(empty, FileSchema(), bolttable.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		st := stageArchive(t.Context(), t, s, path, empty)
		wantRefusal(t, st.err, codeSnapshotInvalid)
		stagedUnchanged(t, &st)
	})
}

func TestStageRefusesDocumentOverBound(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	big := `{"arr":{"url":"` + strings.Repeat("a", maxDocument) + `","api_key":null,"indexers":[]},"library":{"port":1,"ceiling":1}}`
	st := stageArchive(t.Context(), t, s, path, archiveOf(t, storedRow(1, big, `{}`)))
	wantRefusal(t, st.err, codeSnapshotInvalid)
	stagedUnchanged(t, &st)
}

func TestStagedSchemaMismatch(t *testing.T) {
	t.Run("newer", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		s := openStore(t, c)
		st := stageArchive(t.Context(), t, s, path, archiveOf(t, storedRow(2, defaultDocument, `{}`)))
		r := wantRefusal(t, st.err, codeSchemaMismatch)
		fieldsAre(t, r, fieldError{Path: "settings", Code: "schema"})
		if len(r.Fields) == 1 && r.Fields[0].Message != "archive 2, this app 1" {
			t.Errorf("message = %q, want both versions", r.Fields[0].Message)
		}
		stagedUnchanged(t, &st)
	})
	t.Run("older_runs_no_step", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		c.version = 2
		steps := 0
		c.upgrades = map[int]func(json.RawMessage) (json.RawMessage, error){1: func(doc json.RawMessage) (json.RawMessage, error) {
			steps++
			return doc, nil
		}}
		s := openStore(t, c)
		st := stageArchive(t.Context(), t, s, path, archiveOf(t, storedRow(1, defaultDocument, `{}`)))
		r := wantRefusal(t, st.err, codeSchemaMismatch)
		fieldsAre(t, r, fieldError{Path: "settings", Code: "schema"})
		if len(r.Fields) == 1 && r.Fields[0].Message != "archive 1, this app 2" {
			t.Errorf("message = %q, want both versions", r.Fields[0].Message)
		}
		if steps != 0 {
			t.Errorf("upgrade steps run = %d, want none", steps)
		}
		stagedUnchanged(t, &st)
	})
}

func TestStageReplacesArchiveMarks(t *testing.T) {
	archived := `{"library.ceiling":"host:h9","arr.url":"host:x"}`
	for name, tc := range map[string]struct {
		marks map[string]string
		paths []string
		port  int
		ceil  int
	}{
		"boot_only":   {port: 9000, ceil: 4, marks: map[string]string{"library.port": "process"}, paths: []string{"library.port"}},
		"pending":     {port: 8080, ceil: 6, marks: map[string]string{"library.ceiling": "host:h1"}, paths: []string{"library.ceiling"}},
		"both":        {port: 9000, ceil: 6, marks: map[string]string{"library.port": "process", "library.ceiling": "host:h1"}, paths: []string{"library.ceiling", "library.port"}},
		"same_values": {port: 8080, ceil: 4, marks: map[string]string{}},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			c, _ := testConfigAt(t, path)
			s := openStore(t, c)
			raw := storedRowAt(7, map[string]int{"arr": 3, "library": 5}, archived, libraryDocument(tc.port, tc.ceil))
			archive := archiveOf(t, raw)
			want, err := decodeRow([]byte(raw))
			if err != nil {
				t.Fatal(err)
			}
			st := stageArchive(t.Context(), t, s, path, archive)
			if st.err != nil {
				t.Fatal(st.err)
			}
			r, entries := stagedRow(t, &st)
			if !maps.Equal(r.Marks, tc.marks) {
				t.Errorf("staged marks = %v, want %v", r.Marks, tc.marks)
			}
			if r.Revision != 7 || !maps.Equal(r.Sections, want.Sections) || *r.Schema != 1 || !bytes.Equal(r.Document, want.Document) {
				t.Errorf("staged row = %+v, want the archive's revisions and document as they are", r)
			}
			if len(entries) != 1 {
				t.Fatalf("staged audit = %+v, want one import entry", entries)
			}
			if e := entries[0]; e.Op != "import" || e.Revision != 7 || !slices.Equal(e.Paths, tc.paths) || e.At.IsZero() {
				t.Errorf("audit entry = %+v, want op import at revision 7 naming %q", e, tc.paths)
			}
		})
	}

	t.Run("environment_path_not_marked", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		c.env = map[string]string{"library.port": "PORT"}
		c.lookup = envOf(map[string]string{"PORT": "7000"})
		s := openStore(t, c)
		st := stageArchive(t.Context(), t, s, path, archiveOf(t, storedRow(1, libraryDocument(9000, 4), archived)))
		if st.err != nil {
			t.Fatal(st.err)
		}
		r, entries := stagedRow(t, &st)
		if len(r.Marks) != 0 {
			t.Errorf("staged marks = %v, want none: the environment sets the port either way", r.Marks)
		}
		if len(entries) != 1 || !slices.Equal(entries[0].Paths, []string{"library.port"}) {
			t.Errorf("audit = %+v, want the stored port's change named", entries)
		}
	})
}

// secretArchive writes a settings file through a store sealing under key,
// its API key hunter2, and answers its path.
func secretArchive(t *testing.T, key string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "archive.db")
	c, seal := testConfigAt(t, path)
	seal.key = key
	s := openStore(t, c)
	if _, err := saveSection(t, s, "arr", `{"url":"http://arr.local","api_key":"hunter2","indexers":[]}`); err != nil {
		t.Fatal(err)
	}
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestStageOpensStagedSecrets(t *testing.T) {
	t.Run("same_key", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		var seen string
		c.sections[0].validate = func(_ context.Context, _ *bolttable.ReadTx, next, _ *testDoc) []fieldError {
			v, _ := next.Arr.APIKey.Value()
			seen = v.Reveal()
			return nil
		}
		s := openStore(t, c)
		if _, err := saveSection(t, s, "arr", `{"url":"http://arr.local","api_key":"hunter2","indexers":[]}`); err != nil {
			t.Fatal(err)
		}
		st := stageArchive(t.Context(), t, s, path, secretArchive(t, "a"))
		if st.err != nil {
			t.Fatal(st.err)
		}
		if seen != "hunter2" {
			t.Errorf("validator read the staged key as %q, want hunter2", seen)
		}
		_, entries := stagedRow(t, &st)
		if last := entries[len(entries)-1]; last.Op != "import" || len(last.Paths) != 0 {
			t.Errorf("last audit entry = %+v, want an import naming no path: the key's plaintext is the same", last)
		}
	})
	t.Run("other_key_kept_unreadable", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		s := openStore(t, c)
		archive := secretArchive(t, "b")
		archived, _, _ := fileState(t, archive)
		want, err := decodeRow(archived)
		if err != nil {
			t.Fatal(err)
		}
		if st := importSettings(t, s, c.live, path, archive); st.err != nil {
			t.Fatal(st.err)
		}
		r, err := decodeRow(liveRow(t, c.live))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(r.Document, want.Document) {
			t.Errorf("document = %s, want the archive's sealed value kept as it is", r.Document)
		}
		if got := s.Unreadable(); !slices.Equal(got, []string{"arr.api_key"}) {
			t.Errorf("Unreadable = %q, want arr.api_key", got)
		}
		a, err := s.read(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if a.Secrets["arr.api_key"] != "unreadable" {
			t.Errorf("secrets = %v, want arr.api_key unreadable", a.Secrets)
		}
	})
}

func TestImportMarksBootOnlyPending(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	if st := importSettings(t, s, c.live, path, archiveOf(t, storedRow(1, libraryDocument(9000, 6), `{}`))); st.err != nil {
		t.Fatal(st.err)
	}
	both := map[string]string{"library.port": "process", "library.ceiling": "host:h1"}
	wantPending(t, s, c.live, both)
	if err := c.live.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, c.live, both)
}

func TestWarnRunsOnImportOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	var warned, validated int
	var gotNext, gotPrev int
	c.sections[1].validate = func(_ context.Context, _ *bolttable.ReadTx, next, _ *testDoc) []fieldError {
		validated++
		if next.Library.Ceiling > 100 {
			return []fieldError{{Path: "library.ceiling", Code: "range", Message: "no"}}
		}
		return nil
	}
	c.sections[1].warn = func(_ context.Context, _ *bolttable.ReadTx, next, prev *testDoc) []fieldError {
		warned++
		gotNext, gotPrev = next.Library.Ceiling, prev.Library.Ceiling
		if next.Library.Ceiling > prev.Library.Ceiling {
			return []fieldError{{Path: "library.ceiling", Code: "widens", Message: "raises the hosts' ceiling"}}
		}
		return nil
	}
	s := openStore(t, c)
	if _, err := saveSection(t, s, "library", libraryBody(8080, 8)); err != nil {
		t.Fatal(err)
	}
	if warned != 0 || validated != 1 {
		t.Errorf("after a save: warn ran %d times, validate %d; want 0 and 1", warned, validated)
	}
	st := stageArchive(t.Context(), t, s, path, archiveOf(t, storedRow(1, libraryDocument(8080, 12), `{}`)))
	if st.err != nil {
		t.Fatal(st.err)
	}
	if len(st.warnings) != 1 || st.warnings[0].Path != "library.ceiling" || st.warnings[0].Code != "widens" {
		t.Errorf("warnings = %+v, want the widened ceiling", st.warnings)
	}
	if warned != 1 || validated != 2 || gotNext != 12 || gotPrev != 8 {
		t.Errorf("stage: warn ran %d times (next %d, prev %d), validate %d; want once with 12 against 8, and validate once more", warned, gotNext, gotPrev, validated)
	}

	t.Run("not_after_a_refusal", func(t *testing.T) {
		warned = 0
		st := stageArchive(t.Context(), t, s, path+"2", archiveOf(t, storedRow(1, libraryDocument(8080, 120), `{}`)))
		wantRefusal(t, st.err, codeInvalid)
		if warned != 0 || len(st.warnings) != 0 {
			t.Errorf("warn ran %d times, warnings %+v; want none beside a refusal", warned, st.warnings)
		}
	})
	t.Run("capped", func(t *testing.T) {
		c.sections[1].warn = func(context.Context, *bolttable.ReadTx, *testDoc, *testDoc) []fieldError {
			return slices.Repeat([]fieldError{{Path: "library.ceiling", Code: "widens", Message: "w"}}, 150)
		}
		st := stageArchive(t.Context(), t, s, path+"3", archiveOf(t, storedRow(1, libraryDocument(8080, 12), `{}`)))
		if st.err != nil || len(st.warnings) != maxFieldErrors {
			t.Errorf("stage = %v with %d warnings, want %d", st.err, len(st.warnings), maxFieldErrors)
		}
	})
}

// deploymentArchive writes a settings file through a store of its own, its
// library section saved at the values given, and answers its path and the
// library's tag under that store's open.
func deploymentArchive(t *testing.T, port, ceiling int) (string, tag) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "archive.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	if _, err := saveSection(t, s, "library", libraryBody(port, ceiling)); err != nil {
		t.Fatal(err)
	}
	if _, err := saveSection(t, s, "library", libraryBody(port, ceiling)); err != nil {
		t.Fatal(err)
	}
	tg := sectionTag(s, "library")
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	return path, tg
}

func TestImportStaleRevisionRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	if _, err := saveSection(t, s, "library", libraryBody(8081, 4)); err != nil {
		t.Fatal(err)
	}
	running := sectionTag(s, "library")
	archive, archived := deploymentArchive(t, 9000, 4)
	if st := importSettings(t, s, c.live, path, archive); st.err != nil {
		t.Fatal(st.err)
	}
	row := liveRow(t, c.live)
	for name, tg := range map[string]tag{
		"archive_tag":           archived,
		"running_tag":           running,
		"archive_revision_then": {open: running.open, rev: archived.rev},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := saveAt(t.Context(), s, "library", libraryBody(9100, 4), tg)
			wantRefusal(t, err, codeStale)
			if !bytes.Equal(liveRow(t, c.live), row) {
				t.Error("the row changed under a stale save")
			}
		})
	}
	t.Run("new_open_saves", func(t *testing.T) {
		tg := tag{open: openToken(c.live.Epoch()), rev: archived.rev}
		if _, err := saveAt(t.Context(), s, "library", libraryBody(9100, 4), tg); err != nil {
			t.Errorf("save at the import's own tag = %v, want it committed", err)
		}
	})
}

// An import of the file the store already serves keeps every revision, so
// only the open moves each section's tag.
func TestImportChangesEverySectionTag(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	if _, err := saveSection(t, s, "library", libraryBody(8081, 4)); err != nil {
		t.Fatal(err)
	}
	before := s.Current().tags
	archive := filepath.Join(t.TempDir(), "archive.db")
	if err := c.live.Backup(t.Context(), archive); err != nil {
		t.Fatal(err)
	}
	if st := importSettings(t, s, c.live, path, archive); st.err != nil {
		t.Fatal(st.err)
	}
	after := s.Current().tags
	for name, body := range map[string]string{"arr": seededArr, "library": libraryBody(9100, 4)} {
		t.Run(name, func(t *testing.T) {
			if after[name] == before[name] || after[name].rev != before[name].rev {
				t.Errorf("tag = %v after the import, %v before; want the revision kept under a new open", after[name], before[name])
			}
			_, err := saveAt(t.Context(), s, name, body, before[name])
			wantRefusal(t, err, codeStale)
		})
	}
}

func TestReimportSameDocumentAfterSaveApplies(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	archive, archived := deploymentArchive(t, 9000, 4)
	if st := importSettings(t, s, c.live, path, archive); st.err != nil {
		t.Fatal(st.err)
	}
	if _, err := saveSection(t, s, "library", libraryBody(9100, 4)); err != nil {
		t.Fatal(err)
	}
	if st := importSettings(t, s, c.live, path, archive); st.err != nil {
		t.Fatal(st.err)
	}
	cur := s.Current()
	if cur.Document.Library.Port != 9000 {
		t.Errorf("port = %d, want the archive's 9000", cur.Document.Library.Port)
	}
	if got := cur.tags["library"]; got.rev != archived.rev || got.open != openToken(c.live.Epoch()) {
		t.Errorf("library tag = %v, want the archive's revision %d under the new open", got, archived.rev)
	}
}

func TestRevertThenSaveRefusesImportedForm(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	archive, _ := deploymentArchive(t, 9000, 4)
	st := stageArchive(t.Context(), t, s, path, archive)
	if st.err != nil {
		t.Fatal(st.err)
	}
	kept := path + ".kept"
	if err := c.live.Swap(t.Context(), func() error {
		if err := os.Rename(path, kept); err != nil {
			return err
		}
		return os.Rename(st.path, path)
	}); err != nil {
		t.Fatal(err)
	}
	form := sectionTag(s, "library")
	if err := c.live.Swap(t.Context(), func() error { return os.Rename(kept, path) }); err != nil {
		t.Fatal(err)
	}
	row := liveRow(t, c.live)
	_, err := saveAt(t.Context(), s, "library", libraryBody(9100, 4), form)
	wantRefusal(t, err, codeStale)
	if !bytes.Equal(liveRow(t, c.live), row) {
		t.Error("the row changed under a stale save")
	}
	if port := s.Current().Document.Library.Port; port != 8080 {
		t.Errorf("port = %d, want the reverted 8080", port)
	}
}

func TestImportServedWithoutRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	archive, archived := deploymentArchive(t, 9000, 6)
	ch := s.Changed()
	if st := importSettings(t, s, c.live, path, archive); st.err != nil {
		t.Fatal(st.err)
	}
	select {
	case <-ch:
	default:
		t.Error("Changed not closed by the import's reopen")
	}
	if lib := s.Current().Document.Library; lib.Port != 9000 || lib.Ceiling != 6 {
		t.Errorf("Current library = %+v, want the imported 9000 and 6", lib)
	}
	a, err := s.read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	sameJSON(t, a.Document, libraryDocument(9000, 6))
	if got := a.Revisions["library"]; got.rev != archived.rev || got.open != openToken(c.live.Epoch()) {
		t.Errorf("read's library tag = %v, want revision %d under the new open", got, archived.rev)
	}
}

func TestOlderBuildRestoresCopy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	v1File(t, path)
	upgraded := ceilingConfig(t, path)
	openStore(t, upgraded)
	if err := upgraded.live.Close(); err != nil {
		t.Fatal(err)
	}
	c, _ := testConfigAt(t, path)
	s, err := open(c)
	if err != nil {
		t.Fatal(err)
	}
	if class, _ := bolttable.OpenFailure(c.live.Open()); class != "newer" {
		t.Fatalf("the rolled-back build's open class = %q, want newer", class)
	}
	if st := importSettings(t, s, c.live, path, path+".v1"); st.err != nil {
		t.Fatal(st.err)
	}
	if err := c.live.Err(); err != nil {
		t.Fatalf("handle after the restore: %v", err)
	}
	if lib := s.Current().Document.Library; lib.Ceiling != 4 {
		t.Errorf("ceiling = %d, want the v1 copy's 4", lib.Ceiling)
	}
	r, err := decodeRow(liveRow(t, c.live))
	if err != nil {
		t.Fatal(err)
	}
	if *r.Schema != 1 {
		t.Errorf("schema = %d, want 1", *r.Schema)
	}
}

func TestStoreStageExported(t *testing.T) {
	t.Run("schema_mismatch", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		s := openStore(t, c)
		st := stageArchiveWith(t.Context(), t, s.Stage, path, archiveOf(t, storedRow(2, defaultDocument, `{}`)))
		e, ok := errors.AsType[*wirestand.Error](st.err)
		if !ok || e.Code != codeSchemaMismatch {
			t.Fatalf("Stage = %v, want a *wirestand.Error %q", st.err, codeSchemaMismatch)
		}
		want := fieldError{Path: "settings", Code: "schema", Message: "archive 2, this app 1"}
		if len(e.Fields) != 1 || e.Fields[0] != want {
			t.Errorf("fields = %+v, want [%+v]", e.Fields, want)
		}
		stagedUnchanged(t, &st)
	})
	t.Run("validator_refuses", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		var cc ceilingCheck
		c.sections[1].validate = cc.validate
		s := openStore(t, c)
		st := stageArchiveWith(t.Context(), t, s.Stage, path, archiveOf(t, storedRow(1, libraryDocument(8080, 20), `{}`)))
		e, ok := errors.AsType[*wirestand.Error](st.err)
		if !ok || e.Code != codeInvalid {
			t.Fatalf("Stage = %v, want a *wirestand.Error %q", st.err, codeInvalid)
		}
		if len(e.Fields) != 1 || e.Fields[0].Path != "library.ceiling" || e.Fields[0].Code != "range" {
			t.Errorf("fields = %+v, want library.ceiling range", e.Fields)
		}
		stagedUnchanged(t, &st)
	})
	t.Run("warns_and_marks", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		c.sections[1].warn = func(_ context.Context, _ *bolttable.ReadTx, next, prev *testDoc) []fieldError {
			if next.Library.Ceiling > prev.Library.Ceiling {
				return []fieldError{{Path: "library.ceiling", Code: "widens", Message: "raises the hosts' ceiling"}}
			}
			return nil
		}
		s := openStore(t, c)
		st := stageArchiveWith(t.Context(), t, s.Stage, path, archiveOf(t, storedRow(1, libraryDocument(8080, 6), `{}`)))
		if st.err != nil {
			t.Fatal(st.err)
		}
		if len(st.warnings) != 1 || st.warnings[0].Code != "widens" {
			t.Errorf("warnings = %+v, want the widened ceiling", st.warnings)
		}
		r, entries := stagedRow(t, &st)
		if want := map[string]string{"library.ceiling": "host:h1"}; !maps.Equal(r.Marks, want) {
			t.Errorf("staged marks = %v, want %v", r.Marks, want)
		}
		if len(entries) != 1 || entries[0].Op != "import" {
			t.Errorf("staged audit = %+v, want one import entry", entries)
		}
	})
	t.Run("closed_file_error_passes_through", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		s := openStore(t, c)
		db, err := bolttable.Open(archiveOf(t, storedRow(1, defaultDocument, `{}`)), FileSchema(), bolttable.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Stage(t.Context(), db); !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("Stage of a closed file = %v, want ErrClosed", err)
		}
	})
}

// stageReset makes a new empty settings file at <path>.import, as a reset
// stages one, runs stage over it and closes it. before holds the staged
// file's bytes ahead of stage.
func stageReset(ctx context.Context, t *testing.T, stage func(context.Context, *bolttable.DB) error, path string) staging {
	t.Helper()
	st := staging{path: path + ".import"}
	db, err := bolttable.Open(st.path, FileSchema(), bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if st.before, err = os.ReadFile(st.path); err != nil {
		t.Fatal(err)
	}
	st.err = stage(ctx, db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestSettingsResetWritesDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	if _, err := saveSection(t, s, "library", libraryBody(9000, 6)); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, c.live, map[string]string{"library.port": "process", "library.ceiling": "host:h1"})
	st := stageReset(t.Context(), t, s.StageDefaults, path)
	if st.err != nil {
		t.Fatalf("StageDefaults = %v", st.err)
	}
	const resetMarks = `{"library.ceiling":"host:h1","library.port":"process"}`
	staged, entries := stagedRow(t, &st)
	marks := map[string]string{"library.port": "process", "library.ceiling": "host:h1"}
	sameRow(t, mustEncode(t, staged), fmt.Sprintf(`{"schema":1,"revision":1,"sections":{"arr":1,"library":1},"changed":%s,"marks":%s,"components":%s,"document":%s}`,
		changedAt("arr", "library"), resetMarks, componentsOf(resetMarks), defaultDocument))
	if len(entries) != 1 || entries[0].Op != "reset" || entries[0].Revision != 1 ||
		!slices.Equal(entries[0].Paths, []string{"library.ceiling", "library.port"}) {
		t.Errorf("staged audit = %+v, want one reset entry naming library.ceiling and library.port at revision 1", entries)
	}
	stagedRaw, _, _ := fileState(t, st.path)
	if err := c.live.Swap(t.Context(), func() error { return os.Rename(st.path, path) }); err != nil {
		t.Fatal(err)
	}
	if doc := s.Current().Document; !reflect.DeepEqual(doc, testDefaults()) {
		t.Errorf("Current = %+v, want the defaults", doc)
	}
	wantPending(t, s, c.live, marks)
	if got := liveRow(t, c.live); !bytes.Equal(got, stagedRaw) {
		t.Errorf("the reopen rewrote the row:\n got %s\nwant %s", got, stagedRaw)
	}
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, after := fileState(t, path); len(after) != 1 {
		t.Errorf("audit after the reopen = %+v, want the reset entry alone", after)
	}
}

func TestSettingsResetOverClosedHandle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	putRow(t, path, storedRow(2, libraryDocument(9000, 6), `{}`))
	c, _ := testConfigAt(t, path)
	s := startStore(t, c)
	if class, _ := bolttable.OpenFailure(c.live.Open()); class != "newer" {
		t.Fatalf("open class = %q, want newer", class)
	}
	st := stageReset(t.Context(), t, s.StageDefaults, path)
	if st.err != nil {
		t.Fatalf("StageDefaults = %v", st.err)
	}
	staged, entries := stagedRow(t, &st)
	if len(staged.Marks) != 0 || *staged.Schema != 1 {
		t.Errorf("staged row schema %d marks %v, want schema 1 and no mark: the closed handle serves the defaults", *staged.Schema, staged.Marks)
	}
	if len(entries) != 1 || entries[0].Op != "reset" || len(entries[0].Paths) != 0 {
		t.Errorf("staged audit = %+v, want one reset entry naming no path", entries)
	}
	if err := c.live.Swap(t.Context(), func() error { return os.Rename(st.path, path) }); err != nil {
		t.Fatal(err)
	}
	if doc := s.Current().Document; !reflect.DeepEqual(doc, testDefaults()) {
		t.Errorf("Current = %+v, want the defaults", doc)
	}
}

func TestStageDefaultsRefusesRow(t *testing.T) {
	for _, opened := range []bool{true, false} {
		t.Run(fmt.Sprintf("handle_open_%v", opened), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			c, _ := testConfigAt(t, path)
			s := startStore(t, c)
			if opened {
				if err := c.live.Open(); err != nil {
					t.Fatal(err)
				}
			}
			st := stageArchiveWith(t.Context(), t, func(ctx context.Context, db *bolttable.DB) ([]fieldError, error) {
				return nil, s.StageDefaults(ctx, db)
			}, path, archiveOf(t, storedRow(1, libraryDocument(9000, 6), `{}`)))
			if !errors.Is(st.err, errStagedDocument) {
				t.Fatalf("StageDefaults over a row = %v, want %v", st.err, errStagedDocument)
			}
			stagedUnchanged(t, &st)
		})
	}
}

// mustEncode is r as the store writes it.
func mustEncode(t *testing.T, r *row) []byte {
	t.Helper()
	raw, err := encodeRow(r)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
