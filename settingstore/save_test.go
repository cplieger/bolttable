package settingstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
)

// saveAt saves section's value with ifMatch as its If-Match tag.
func saveAt(ctx context.Context, s *Store[testDoc], section, value string, ifMatch tag) (readAnswer, error) {
	return s.save(ctx, &saveRequest{Section: section, Value: []byte(value), IfMatch: ifMatch, Credential: "key:test"})
}

// sectionTag is section's tag as the store's last open or write left it.
func sectionTag(s *Store[testDoc], section string) tag { return s.Current().tags[section] }

// wantRefusal fails unless err is a refusal answering code.
func wantRefusal(t *testing.T, err error, code string) *refusal {
	t.Helper()
	r, ok := errors.AsType[*refusal](err)
	if !ok || r.Code != code {
		t.Fatalf("save = %v, want a refusal %q", err, code)
	}
	return r
}

// auditEntries closes live and answers the audit entries of its file.
func auditEntries(t *testing.T, live *bolttable.Live, path string) []Entry {
	t.Helper()
	if err := live.Close(); err != nil {
		t.Fatal(err)
	}
	_, _, entries := fileState(t, path)
	return entries
}

const libraryValue = `{"port":9090,"ceiling":6}`

func TestStaleIfMatchWritesNothing(t *testing.T) {
	for name, stale := range map[string]func(t *testing.T, s *Store[testDoc], live *bolttable.Live) tag{
		"other_open": func(t *testing.T, s *Store[testDoc], live *bolttable.Live) tag {
			old := sectionTag(s, "library")
			if err := live.Swap(t.Context(), func() error { return nil }); err != nil {
				t.Fatal(err)
			}
			return old
		},
		"older_revision": func(t *testing.T, s *Store[testDoc], _ *bolttable.Live) tag {
			old := sectionTag(s, "library")
			if _, err := saveAt(t.Context(), s, "library", `{"port":7070,"ceiling":4}`, old); err != nil {
				t.Fatal(err)
			}
			return old
		},
		"zero_tag": func(*testing.T, *Store[testDoc], *bolttable.Live) tag { return tag{} },
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			c, _ := testConfigAt(t, path)
			s := openStore(t, c)
			ifMatch := stale(t, s, c.live)
			before, cur := liveRow(t, c.live), s.Current()
			_, err := saveAt(t.Context(), s, "library", libraryValue, ifMatch)
			wantRefusal(t, err, codeStale)
			if after := liveRow(t, c.live); !bytes.Equal(after, before) {
				t.Errorf("row = %s, want it left as %s", after, before)
			}
			if got := s.Current(); got.Revision != cur.Revision || !reflect.DeepEqual(got.Document, cur.Document) {
				t.Errorf("Current = revision %d %+v, want it left at %d", got.Revision, got.Document, cur.Revision)
			}
			for _, e := range auditEntries(t, c.live, path) {
				if e.Op == "save" && slices.Contains(e.Paths, "library.ceiling") {
					t.Errorf("audit holds %+v, want no entry of the refused save", e)
				}
			}
		})
	}
}

func TestSaveOneSectionKeepsOtherSectionTag(t *testing.T) {
	c, _ := testConfig(t)
	s := openStore(t, c)
	arr, library := sectionTag(s, "arr"), sectionTag(s, "library")
	answer, err := saveAt(t.Context(), s, "library", libraryValue, library)
	if err != nil {
		t.Fatal(err)
	}
	if got := sectionTag(s, "arr"); got != arr {
		t.Errorf("arr tag after a library save = %v, want %v", got, arr)
	}
	if got, want := sectionTag(s, "library"), (tag{open: library.open, rev: 2}); got != want {
		t.Errorf("library tag = %v, want %v", got, want)
	}
	if answer.Revisions["arr"] != arr || answer.Revision != 2 {
		t.Errorf("answer = revisions %v, revision %d; want arr at %v and revision 2", answer.Revisions, answer.Revision, arr)
	}
	if _, err := saveAt(t.Context(), s, "arr", `{"url":"http://arr.lan","api_key":null,"indexers":[]}`, arr); err != nil {
		t.Errorf("arr save at its tag from before the library save = %v, want it to commit", err)
	}
}

func TestTwoSectionsSameRevisionBothSave(t *testing.T) {
	c, _ := testConfig(t)
	s := openStore(t, c)
	tags := s.Current().tags
	if _, err := saveAt(t.Context(), s, "arr", `{"url":"http://arr.lan","api_key":null,"indexers":[]}`, tags["arr"]); err != nil {
		t.Fatal(err)
	}
	if _, err := saveAt(t.Context(), s, "library", libraryValue, tags["library"]); err != nil {
		t.Fatalf("library save at the revision the arr save also read = %v, want it to commit", err)
	}
	_, err := saveAt(t.Context(), s, "library", `{"port":1,"ceiling":1}`, tags["library"])
	wantRefusal(t, err, codeStale)
	cur := s.Current()
	if cur.Revision != 3 || cur.Document.Arr.URL != "http://arr.lan" || cur.Document.Library.Port != 9090 {
		t.Errorf("Current = revision %d %+v; want 3 with both saves", cur.Revision, cur.Document)
	}
}

func TestConcurrentSavesOfOneTagOneWins(t *testing.T) {
	t.Run("between_commit_and_replace", func(t *testing.T) {
		// A second save started after the first one's commit and before
		// Current follows it must still meet the committed tag.
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		if err := c.live.Close(); err != nil {
			t.Fatal(err)
		}
		var s *Store[testDoc]
		var armed atomic.Bool
		second := make(chan error, 1)
		var ifMatch tag
		c.live = newLiveWith(t, path, bolttable.Options{OnCommit: func(bolttable.Change) {
			if !armed.CompareAndSwap(true, false) {
				return
			}
			go func() {
				_, err := saveAt(context.Background(), s, "library", `{"port":9001,"ceiling":4}`, ifMatch)
				second <- err
			}()
			select {
			case err := <-second:
				second <- err
			case <-time.After(200 * time.Millisecond):
			}
		}})
		s = openStore(t, c)
		ifMatch = sectionTag(s, "library")
		armed.Store(true)
		if _, err := saveAt(t.Context(), s, "library", `{"port":9000,"ceiling":4}`, ifMatch); err != nil {
			t.Fatal(err)
		}
		wantRefusal(t, <-second, codeStale)
		if cur := s.Current(); cur.Revision != 2 || cur.Document.Library.Port != 9000 {
			t.Errorf("Current = revision %d port %d, want the first save's 2 and 9000", cur.Revision, cur.Document.Library.Port)
		}
	})
	t.Run("many_writers", func(t *testing.T) {
		c, _ := testConfig(t)
		s := openStore(t, c)
		for round := range 20 {
			ifMatch := sectionTag(s, "library")
			start := make(chan struct{})
			errs := make([]error, 8)
			var wg sync.WaitGroup
			for i := range errs {
				wg.Go(func() {
					<-start
					_, errs[i] = saveAt(t.Context(), s, "library", fmt.Sprintf(`{"port":%d,"ceiling":4}`, 9000+i), ifMatch)
				})
			}
			close(start)
			wg.Wait()
			won := -1
			for i, err := range errs {
				switch {
				case err == nil && won >= 0:
					t.Fatalf("round %d: saves %d and %d both committed at one tag", round, won, i)
				case err == nil:
					won = i
				default:
					wantRefusal(t, err, codeStale)
				}
			}
			if won < 0 {
				t.Fatalf("round %d: saves = %v, want one to commit", round, errs)
			}
			if cur := s.Current(); cur.Revision != uint64(round)+2 || cur.Document.Library.Port != 9000+won {
				t.Errorf("round %d: Current = revision %d port %d, want %d and the winner's %d", round, cur.Revision, cur.Document.Library.Port, round+2, 9000+won)
			}
		}
	})
}

type ctxKey struct{}

func TestValidatorReceivesRequestContext(t *testing.T) {
	c, _ := testConfig(t)
	var got any
	var next, prev int
	c.sections[1].validate = func(ctx context.Context, _ *bolttable.ReadTx, n, p *testDoc) []fieldError {
		got, next, prev = ctx.Value(ctxKey{}), n.Library.Port, p.Library.Port
		return nil
	}
	s := openStore(t, c)
	ctx := context.WithValue(t.Context(), ctxKey{}, "request")
	if _, err := saveAt(ctx, s, "library", libraryValue, sectionTag(s, "library")); err != nil {
		t.Fatal(err)
	}
	if got != "request" || next != 9090 || prev != 8080 {
		t.Errorf("validator saw context value %v, next %d, prev %d; want the request's, 9090 and 8080", got, next, prev)
	}
}

func TestSaveRunsOnlyItsSectionsValidator(t *testing.T) {
	c, _ := testConfig(t)
	c.sections[0].validate = func(context.Context, *bolttable.ReadTx, *testDoc, *testDoc) []fieldError {
		return []fieldError{{Path: "arr.url", Code: "range"}}
	}
	refuse := []fieldError{{Path: "library.port", Code: "range", Message: "below 1024"}}
	c.sections[1].validate = func(_ context.Context, _ *bolttable.ReadTx, n, _ *testDoc) []fieldError {
		if n.Library.Port < 1024 {
			return refuse
		}
		return nil
	}
	s := openStore(t, c)
	if _, err := saveAt(t.Context(), s, "library", libraryValue, sectionTag(s, "library")); err != nil {
		t.Fatalf("library save = %v, want the arr validator not run", err)
	}
	before := liveRow(t, c.live)
	_, err := saveAt(t.Context(), s, "library", `{"port":80,"ceiling":4}`, sectionTag(s, "library"))
	if r := wantRefusal(t, err, codeInvalid); !slices.Equal(r.Fields, refuse) {
		t.Errorf("fields = %+v, want %+v", r.Fields, refuse)
	}
	if after := liveRow(t, c.live); !bytes.Equal(after, before) {
		t.Errorf("row = %s, want it left as %s", after, before)
	}
}

func TestAuditEntryInSameCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	errFault := errors.New("injected commit fault")
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	c.live = newLiveWith(t, path, bolttable.Options{CommitFault: func(ctx context.Context) error {
		if ctx.Value(ctxKey{}) != nil {
			return errFault
		}
		return nil
	}})
	s := openStore(t, c)
	before, ch := liveRow(t, c.live), s.Changed()
	faulty := context.WithValue(t.Context(), ctxKey{}, "fault")
	_, err := saveAt(faulty, s, "library", libraryValue, sectionTag(s, "library"))
	if !errors.Is(err, bolttable.ErrCommit) || !errors.Is(err, errFault) {
		t.Fatalf("save = %v, want the commit's fault", err)
	}
	if after := liveRow(t, c.live); !bytes.Equal(after, before) {
		t.Errorf("row = %s, want it left as %s", after, before)
	}
	if cur := s.Current(); cur.Revision != 1 || cur.Document.Library.Port != 8080 {
		t.Errorf("Current = revision %d port %d, want the committed 1 and 8080", cur.Revision, cur.Document.Library.Port)
	}
	select {
	case <-ch:
		t.Error("Changed closed by a save that did not commit")
	default:
	}
	if _, err := saveAt(t.Context(), s, "library", libraryValue, sectionTag(s, "library")); err != nil {
		t.Fatal(err)
	}
	entries := auditEntries(t, c.live, path)
	if len(entries) != 2 {
		t.Fatalf("audit = %+v, want the first write's entry and one save", entries)
	}
	e := entries[1]
	if e.Op != "save" || e.Section != "library" || e.Credential != "key:test" || e.Revision != 2 ||
		!slices.Equal(e.Paths, []string{"library.ceiling", "library.port"}) || e.At.IsZero() {
		t.Errorf("save entry = %+v, want save of library by key:test at revision 2 naming both changed paths", e)
	}
}

func TestAuditNamesOnlyChangedPaths(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, seal := testConfigAt(t, path)
	seal.salted = true
	s := openStore(t, c)
	if _, err := saveAt(t.Context(), s, "arr", `{"url":"http://arr.local","api_key":"hunter2","indexers":[{"id":"a","key":null}]}`, sectionTag(s, "arr")); err != nil {
		t.Fatal(err)
	}
	if _, err := saveAt(t.Context(), s, "arr", `{"url":"http://arr.local","api_key":"hunter2","indexers":[{"id":"a","key":null}]}`, sectionTag(s, "arr")); err != nil {
		t.Fatal(err)
	}
	entries := auditEntries(t, c.live, path)
	if len(entries) != 3 {
		t.Fatalf("audit = %+v, want three entries", entries)
	}
	if got := entries[1].Paths; !slices.Equal(got, []string{"arr.api_key", "arr.indexers"}) {
		t.Errorf("first save's paths = %q, want the secret and the list", got)
	}
	if got := entries[2].Paths; len(got) != 0 {
		t.Errorf("an unchanged save's paths = %q, want none", got)
	}
	for _, e := range entries {
		if strings.Contains(fmt.Sprintf("%+v", e), "hunter2") {
			t.Errorf("audit entry %+v holds the plaintext", e)
		}
	}
}

func TestCurrentFollowsSave(t *testing.T) {
	c, _ := testConfig(t)
	s := openStore(t, c)
	ch := s.Changed()
	answer, err := saveAt(t.Context(), s, "library", `{"port":9090}`, sectionTag(s, "library"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch:
	default:
		t.Error("Changed not closed by the save's commit")
	}
	cur := s.Current()
	if want := (librarySection{Port: 9090}); cur.Revision != 2 || cur.Document.Library != want {
		t.Errorf("Current = revision %d library %+v; want 2 and %+v, the section replaced whole", cur.Revision, cur.Document.Library, want)
	}
	if cur.Document.Arr.URL != "http://arr.local" {
		t.Errorf("arr = %+v, want it kept", cur.Document.Arr)
	}
	sameJSON(t, answer.Document, `{"arr":{"url":"http://arr.local","api_key":null,"indexers":[]},"library":{"port":9090,"ceiling":0}}`)
	sameRow(t, liveRow(t, c.live), storedRowAt(2, map[string]int{"arr": 1, "library": 2},
		`{"library.ceiling":"host:h1","library.port":"process"}`,
		`{"arr":{"url":"http://arr.local","api_key":null,"indexers":[]},"library":{"port":9090,"ceiling":0}}`))
}

// storedRowAt is a row at schema 1, the document at revision, each section
// at its own and the restart marks marks.
func storedRowAt(revision int, sections map[string]int, marks, document string) string {
	return fmt.Sprintf(`{"schema":1,"revision":%d,"sections":{"arr":%d,"library":%d},"changed":%s,"marks":%s,"components":%s,"document":%s}`,
		revision, sections["arr"], sections["library"], changedAt("arr", "library"), marks, componentsOf(marks), document)
}

func TestSaveSealsNewSecret(t *testing.T) {
	c, seal := testConfig(t)
	s := openStore(t, c)
	answer, err := saveAt(t.Context(), s, "arr", `{"url":"http://arr.local","api_key":"hunter2","indexers":[]}`, sectionTag(s, "arr"))
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := s.Current().Document.Arr.APIKey.Value(); v.Reveal() != "hunter2" || !ok {
		t.Errorf("APIKey.Value() = %q, %v; want the saved plaintext", v.Reveal(), ok)
	}
	if answer.Secrets["arr.api_key"] != "set" {
		t.Errorf("secrets = %v, want arr.api_key set", answer.Secrets)
	}
	row := liveRow(t, c.live)
	if bytes.Contains(row, []byte("hunter2")) || bytes.Contains(answer.Document, []byte("hunter2")) {
		t.Errorf("row %s or answer %s holds the plaintext", row, answer.Document)
	}
	sealed, err := newFakeSealer("a").SealAtRest(c.purpose(), []byte("hunter2"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(row, []byte(sealed)) || !slices.Contains(seal.seen(), "bolttable/settingstore/settings") {
		t.Errorf("row = %s, want the secret sealed under key a and the store's purpose", row)
	}
}

func TestSaveRefusesMalformedSection(t *testing.T) {
	for name, tc := range map[string]struct {
		section, value, path, code string
	}{
		"unknown_section":   {section: "nope", value: libraryValue, code: codeNotFound},
		"null_value":        {section: "library", value: `null`, path: "library", code: "malformed"},
		"not_json":          {section: "library", value: `{"port":`, path: "library.port", code: "malformed"},
		"wrong_type":        {section: "library", value: `{"port":"80","ceiling":4}`, path: "library.port", code: "malformed"},
		"not_an_object":     {section: "library", value: `[1]`, path: "library", code: "malformed"},
		"unknown_member":    {section: "library", value: `{"port":80,"bogus":1}`, path: "library.bogus", code: "unknown"},
		"case_variant":      {section: "library", value: `{"Port":80}`, path: "library.Port", code: "unknown"},
		"duplicate_member":  {section: "library", value: `{"port":80,"port":81}`, path: "library.port", code: "malformed"},
		"in_list_element":   {section: "arr", value: `{"url":"u","api_key":null,"indexers":[{"id":"a","key":null,"x":1}]}`, path: "arr.indexers[0].x", code: "unknown"},
		"secret_not_string": {section: "arr", value: `{"url":"u","api_key":7,"indexers":[]}`, path: "arr.api_key", code: "malformed"},
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := testConfig(t)
			s := openStore(t, c)
			before := liveRow(t, c.live)
			_, err := saveAt(t.Context(), s, tc.section, tc.value, sectionTag(s, tc.section))
			r := wantRefusal(t, err, map[bool]string{true: codeNotFound, false: codeInvalid}[tc.code == codeNotFound])
			if tc.code != codeNotFound {
				if len(r.Fields) != 1 || r.Fields[0].Path != tc.path || r.Fields[0].Code != tc.code || r.Fields[0].Message == "" {
					t.Errorf("fields = %+v, want one %s at %s with a message", r.Fields, tc.code, tc.path)
				}
			}
			if after := liveRow(t, c.live); !bytes.Equal(after, before) {
				t.Errorf("row = %s, want it left as %s", after, before)
			}
		})
	}
}

func TestSaveBounds(t *testing.T) {
	t.Run("document_over_1_MiB", func(t *testing.T) {
		c, _ := testConfig(t)
		s := openStore(t, c)
		before := liveRow(t, c.live)
		big := strings.Repeat("a", maxDocument)
		_, err := saveAt(t.Context(), s, "arr", `{"url":"`+big+`","api_key":null,"indexers":[]}`, sectionTag(s, "arr"))
		r := wantRefusal(t, err, codeInvalid)
		if len(r.Fields) != 1 || r.Fields[0].Path != "" || r.Fields[0].Code != "range" {
			t.Errorf("fields = %+v, want one range at the document", r.Fields)
		}
		if after := liveRow(t, c.live); !bytes.Equal(after, before) {
			t.Error("row changed by a refused save")
		}
		near := strings.Repeat("a", maxDocument-len(defaultDocument)-64)
		if _, err := saveAt(t.Context(), s, "arr", `{"url":"`+near+`","api_key":null,"indexers":[]}`, sectionTag(s, "arr")); err != nil {
			t.Errorf("save of a document just under 1 MiB = %v, want it to commit", err)
		}
	})
	t.Run("field_errors_at_most_100", func(t *testing.T) {
		c, _ := testConfig(t)
		c.sections[1].validate = func(context.Context, *bolttable.ReadTx, *testDoc, *testDoc) []fieldError {
			fes := make([]fieldError, 150)
			for i := range fes {
				fes[i] = fieldError{Path: fmt.Sprintf("library.n%d", i), Code: "range"}
			}
			return fes
		}
		s := openStore(t, c)
		_, err := saveAt(t.Context(), s, "library", libraryValue, sectionTag(s, "library"))
		r := wantRefusal(t, err, codeInvalid)
		if len(r.Fields) != maxFieldErrors || r.Fields[0].Path != "library.n0" || r.Fields[99].Path != "library.n99" {
			t.Errorf("fields = %d, want the first 100", len(r.Fields))
		}
	})
}

func TestSaveAndReadOnClosedHandle(t *testing.T) {
	c, _ := testConfig(t)
	s := openStore(t, c)
	ifMatch := sectionTag(s, "library")
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := saveAt(t.Context(), s, "library", libraryValue, ifMatch); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("save = %v, want ErrClosed", err)
	}
	if _, err := s.read(t.Context()); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("read = %v, want ErrClosed", err)
	}
}
