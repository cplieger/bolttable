package settingstore

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
)

// wantComponents fails unless the read describes exactly the components its
// restart_pending names, each as want gives it.
func wantComponents(t *testing.T, s *Store[testDoc], want map[string]Component) {
	t.Helper()
	a, err := s.read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	named := map[string]bool{}
	for _, c := range a.RestartPending {
		named[c] = true
	}
	for c := range named {
		if _, ok := a.Components[c]; !ok {
			t.Errorf("restart_pending names %q, which components does not describe: %v", c, a.Components)
		}
	}
	got := map[string]string{}
	for name, c := range a.Components {
		got[name] = c.Label + "/" + string(c.Kind)
	}
	wanted := map[string]string{}
	for name, c := range want {
		wanted[name] = c.Label + "/" + string(c.Kind)
	}
	if !maps.Equal(got, wanted) {
		t.Errorf("components = %v, want %v", got, wanted)
	}
	text, err := json.Marshal(a.Components)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(text), `"Name"`) || strings.Contains(string(text), `"name"`) {
		t.Errorf("components on the wire = %s, want each keyed by its name with only label and kind", text)
	}
}

func TestRestartPendingComponentsDescribed(t *testing.T) {
	process := Component{Label: "Media", Kind: ComponentRestart}
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	wantComponents(t, s, map[string]Component{})
	if _, err := saveSection(t, s, "library", libraryBody(9090, 6)); err != nil {
		t.Fatal(err)
	}
	wantComponents(t, s, map[string]Component{"process": process, "host:h1": hostH1})
	t.Run("kept_by_a_swap", func(t *testing.T) {
		if err := c.live.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		wantComponents(t, s, map[string]Component{"process": process, "host:h1": hostH1})
	})
	t.Run("cleared_with_its_marks", func(t *testing.T) {
		s.ClearPending("host:h1")
		wantComponents(t, s, map[string]Component{"process": process})
		r, err := decodeRow(liveRow(t, c.live))
		if err != nil {
			t.Fatal(err)
		}
		if len(r.Components) != 0 {
			t.Errorf("stored components = %v, want none once host:h1 has no mark", r.Components)
		}
	})
	t.Run("the_next_start", func(t *testing.T) {
		_, s2 := reopenProcess(t, c, path)
		wantComponents(t, s2, map[string]Component{})
	})
}

func TestPendingComponentRefused(t *testing.T) {
	for name, comp := range map[string]Component{
		"no_name":      {Label: "h2", Kind: ComponentHost},
		"process_name": {Name: "process", Label: "h2", Kind: ComponentHost},
		"no_label":     {Name: "host:h2", Kind: ComponentHost},
		"unknown_kind": {Name: "host:h2", Label: "h2", Kind: "reboot"},
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := testConfig(t)
			c.sections[1].pending = func(string) (Component, bool) { return comp, true }
			s := openStore(t, c)
			before := liveRow(t, c.live)
			_, err := saveSection(t, s, "library", libraryBody(8080, 6))
			if err == nil || !strings.Contains(err.Error(), "library.ceiling") {
				t.Fatalf("save = %v, want an error naming the path whose component is invalid", err)
			}
			if _, ok := errors.AsType[*refusal](err); ok {
				t.Errorf("save = %v, want an error of the app's declaration, not a refusal of the body", err)
			}
			if after := liveRow(t, c.live); string(after) != string(before) {
				t.Errorf("row = %s, want it left as %s", after, before)
			}
		})
	}
}

// changedOf reads the changed times of the row live holds.
func changedOf(t *testing.T, live *bolttable.Live) map[string]time.Time {
	t.Helper()
	r, err := decodeRow(liveRow(t, live))
	if err != nil {
		t.Fatal(err)
	}
	return r.Changed
}

func TestSectionChangedTime(t *testing.T) {
	fixture, err := time.Parse(time.RFC3339, fixtureTime)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("first_write", func(t *testing.T) {
		start := time.Now().UTC()
		c, _ := testConfig(t)
		s := openStore(t, c)
		changed := s.Current().Changed
		if len(changed) != 2 || !changed["arr"].Equal(changed["library"]) || changed["arr"].Before(start.Add(-time.Second)) {
			t.Errorf("Changed = %v, want both sections at the first write's time", changed)
		}
		if got := changedOf(t, c.live); !got["arr"].Equal(changed["arr"]) {
			t.Errorf("stored changed = %v, want %v", got, changed)
		}
	})
	t.Run("save_moves_its_section", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		putRow(t, path, storedRow(1, defaultDocument, `{}`))
		c, _ := testConfigAt(t, path)
		s := openStore(t, c)
		before := time.Now()
		if _, err := saveSection(t, s, "library", libraryBody(8080, 4)); err != nil {
			t.Fatal(err)
		}
		changed := s.Current().Changed
		if len(changed) != 2 {
			t.Fatalf("Changed = %v, want both sections", changed)
		}
		if !changed["arr"].Equal(fixture) {
			t.Errorf("arr changed = %v, want it kept at %v", changed["arr"], fixture)
		}
		if lib := changed["library"]; lib.Before(before.Add(-time.Second)) || lib.Location() != time.UTC {
			t.Errorf("library changed = %v, want the save's commit time in UTC", lib)
		}
		if got := changedOf(t, c.live); !got["library"].Equal(changed["library"]) {
			t.Errorf("stored changed = %v, want %v", got, changed)
		}
		changed["arr"] = time.Time{}
		if again := s.Current().Changed; !again["arr"].Equal(fixture) {
			t.Error("Current's Changed is shared with an earlier answer")
		}
	})
	t.Run("import_keeps_the_archive's", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		s := openStore(t, c)
		importSettings(t, s, c.live, path, archiveOf(t, storedRow(1, libraryDocument(9000, 6), `{}`)))
		for section, at := range s.Current().Changed {
			if !at.Equal(fixture) {
				t.Errorf("%s changed = %v after the import, want the archive's %v", section, at, fixture)
			}
		}
	})
	t.Run("run_reads_them", func(t *testing.T) {
		_, p, s := startedDerived(t)
		if _, err := s.save(t.Context(), libraryReq(s, 6)); err != nil {
			t.Fatal(err)
		}
		settle(t, s)
		p.mu.Lock()
		last := p.calls[len(p.calls)-1]
		p.mu.Unlock()
		if want := s.Current().Changed; !maps.EqualFunc(last.changed, want, time.Time.Equal) {
			t.Errorf("run's changed = %v, want the document's %v", last.changed, want)
		}
	})
}

// planOf is a derive result naming the document it was computed from.
type planOf struct {
	Rev     string
	Ceiling int
}

func TestSaveCarriesDerivedResult(t *testing.T) {
	derivedStore := func(t *testing.T, before func(context.Context) error) *Store[testDoc] {
		t.Helper()
		dir := t.TempDir()
		p := newProduct(t, filepath.Join(dir, "data.db"))
		c, _ := testConfigAt(t, filepath.Join(dir, "settings.db"))
		c.derive = deriveOf(p.live, func(ctx context.Context, doc, _ *testDoc, rev tag, _ map[string]time.Time) (planOf, error) {
			if before != nil {
				if err := before(ctx); err != nil {
					return planOf{}, err
				}
			}
			return planOf{Rev: rev.String(), Ceiling: doc.Library.Ceiling}, nil
		}, 300*time.Millisecond)
		c.logger = slog.New(slog.DiscardHandler)
		s := openDerived(t, c, p)
		settle(t, s)
		return s
	}
	t.Run("committed_in_time", func(t *testing.T) {
		s := derivedStore(t, nil)
		a, err := s.save(t.Context(), libraryReq(s, 6))
		if err != nil {
			t.Fatal(err)
		}
		docTag, _ := s.tag()
		if plan, ok := a.derived.(planOf); a.DerivePending || !ok || plan.Ceiling != 6 || plan.Rev != docTag.String() {
			t.Errorf("answer = pending %v, derived %#v; want the plan of the saved document at %s", a.DerivePending, a.derived, docTag)
		}
	})
	t.Run("pending_carries_none", func(t *testing.T) {
		failing := false
		s := derivedStore(t, func(context.Context) error {
			if failing {
				return errors.New("the product file refused")
			}
			return nil
		})
		failing = true
		a, err := s.save(t.Context(), libraryReq(s, 6))
		if err != nil {
			t.Fatal(err)
		}
		if !a.DerivePending || a.derived != nil {
			t.Errorf("answer = pending %v, derived %#v; want pending and no result", a.DerivePending, a.derived)
		}
	})
	t.Run("no_result_type", func(t *testing.T) {
		_, _, s := startedDerived(t)
		a, err := s.save(t.Context(), libraryReq(s, 6))
		if err != nil {
			t.Fatal(err)
		}
		if a.DerivePending || a.derived != nil {
			t.Errorf("answer = pending %v, derived %#v; want committed and no result for struct{}", a.DerivePending, a.derived)
		}
	})
}

// fileRevision reads the document revision of the file tx reads.
func fileRevision(tx *bolttable.ReadTx) uint64 {
	if tx == nil {
		return 0
	}
	raw, found, err := documentTable.Get(tx, documentKey)
	if err != nil || !found {
		return 0
	}
	r, err := decodeRow(raw)
	if err != nil {
		return 0
	}
	return r.Revision
}

func TestValidatorTransaction(t *testing.T) {
	t.Run("stage_reads_the_staged_file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		var saw []uint64
		c.sections[1].validate = func(_ context.Context, tx *bolttable.ReadTx, _, _ *testDoc) []fieldError {
			saw = append(saw, fileRevision(tx))
			return nil
		}
		c.sections[1].warn = func(_ context.Context, tx *bolttable.ReadTx, _, _ *testDoc) []fieldError {
			saw = append(saw, fileRevision(tx))
			return nil
		}
		s := openStore(t, c)
		saw = nil
		st := stageArchive(t.Context(), t, s, path, archiveOf(t, storedRowAt(7, map[string]int{"arr": 3, "library": 5}, `{}`, libraryDocument(9000, 6))))
		if st.err != nil {
			t.Fatal(st.err)
		}
		if len(saw) != 2 || saw[0] != 7 || saw[1] != 7 {
			t.Errorf("validator and warn read revisions %v, want the staged file's 7 twice", saw)
		}
	})
	t.Run("first_write_reads_the_opening_file", func(t *testing.T) {
		c, _ := testConfig(t)
		c.migrate = &Migration[testDoc]{From: "v2", RemoveIn: "v4", Read: func() (testDoc, bool, error) { return testDefaults(), true, nil }}
		calls := 0
		c.sections[1].validate = func(_ context.Context, tx *bolttable.ReadTx, _, _ *testDoc) []fieldError {
			calls++
			if tx == nil || fileRevision(tx) != 0 {
				return []fieldError{{Path: "library", Code: "tx", Message: "no transaction on the empty file"}}
			}
			return nil
		}
		openStore(t, c)
		if calls != 1 {
			t.Errorf("validator ran %d times, want once over the migrated document", calls)
		}
	})
	t.Run("upgrade_reads_the_opening_file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		putRow(t, path, legacyRow(t))
		c := upgradeConfig(t, path)
		var saw []uint64
		c.sections[1].validate = func(_ context.Context, tx *bolttable.ReadTx, _, _ *testDoc) []fieldError {
			if tx == nil {
				return []fieldError{{Path: "library", Code: "tx", Message: "no transaction on the opening file"}}
			}
			saw = append(saw, fileRevision(tx))
			return nil
		}
		openStore(t, c)
		if len(saw) != 1 || saw[0] != 5 {
			t.Errorf("validator read revisions %v, want one read of the opening file at its stored 5", saw)
		}
	})
}
