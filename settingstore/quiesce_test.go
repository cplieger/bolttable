package settingstore

import (
	"bytes"
	"context"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/internal/wirestand"
)

// markedStore opens a store whose library ceiling was saved, so host:h1
// holds a mark.
func markedStore(t *testing.T) (*engineConfig[testDoc], *Store[testDoc], string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	if _, err := saveSection(t, s, "library", libraryBody(8080, 6)); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, c.live, map[string]string{"library.ceiling": "host:h1"})
	return c, s, path
}

func mustQuiesce(t *testing.T, s *Store[testDoc], q quiet) func() {
	t.Helper()
	resume, err := s.quiesce(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	return resume
}

func TestImportDropsHeldClearForChangedSection(t *testing.T) {
	marked := map[string]string{"library.ceiling": "host:h1"}
	t.Run("settings_swap_drops", func(t *testing.T) {
		c, s, path := markedStore(t)
		resumeWrites := mustQuiesce(t, s, quietWrites)
		s.ClearPending("host:h1")
		wantPending(t, s, c.live, marked)
		st := stageArchive(t.Context(), t, s, path, archiveOf(t, storedRow(1, libraryDocument(8080, 8), `{}`)))
		if st.err != nil {
			t.Fatal(st.err)
		}
		resumeAll := mustQuiesce(t, s, quietAll)
		if err := c.live.Swap(t.Context(), func() error { return os.Rename(st.path, path) }); err != nil {
			t.Fatal(err)
		}
		resumeAll()
		wantPending(t, s, c.live, marked)
		resumeWrites()
		wantPending(t, s, c.live, marked)
		if got := s.Current().Document.Library.Ceiling; got != 8 {
			t.Errorf("ceiling = %d, want the imported 8", got)
		}
	})
	t.Run("data_only_import_applies", func(t *testing.T) {
		c, s, _ := markedStore(t)
		data := newLive(t, filepath.Join(t.TempDir(), "data.db"))
		if err := data.Open(); err != nil {
			t.Fatal(err)
		}
		cur := s.Current()
		resumeWrites := mustQuiesce(t, s, quietWrites)
		s.ClearPending("host:h1")
		wantPending(t, s, c.live, marked)
		resumeAll := mustQuiesce(t, s, quietAll)
		if err := data.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		resumeAll()
		wantPending(t, s, c.live, marked)
		resumeWrites()
		wantPending(t, s, c.live, map[string]string{})
		if got := s.Current(); got.Revision != cur.Revision || !maps.Equal(got.tags, cur.tags) {
			t.Errorf("revision %d tags %v after the held clear, want %d %v unmoved", got.Revision, got.tags, cur.Revision, cur.tags)
		}
	})
	t.Run("failed_reopen_drops", func(t *testing.T) {
		c, s, path := markedStore(t)
		var logs bytes.Buffer
		s.logger = slog.New(slog.NewTextHandler(&logs, nil))
		resume := mustQuiesce(t, s, quietWrites)
		s.ClearPending("host:h1")
		putRow(t, path+".import", `{"revision":1}`)
		if err := c.live.Swap(t.Context(), func() error { return os.Rename(path+".import", path) }); err == nil {
			t.Fatal("swap onto a row with no schema succeeded, want its open refused")
		}
		logs.Reset()
		resume()
		if logs.Len() != 0 {
			t.Errorf("log = %q at resume over a handle the swap left closed, want the held clear dropped silently", logs.String())
		}
	})
}

func TestResumeTwiceAppliesOnce(t *testing.T) {
	c, s, _ := markedStore(t)
	resume := mustQuiesce(t, s, quietWrites)
	s.ClearPending("host:h1")
	wantPending(t, s, c.live, map[string]string{"library.ceiling": "host:h1"})
	resume()
	wantPending(t, s, c.live, map[string]string{})
	if _, err := saveSection(t, s, "library", libraryBody(8080, 7)); err != nil {
		t.Fatal(err)
	}
	marked := map[string]string{"library.ceiling": "host:h1"}
	before := liveRow(t, c.live)
	resume()
	wantPending(t, s, c.live, marked)
	if after := liveRow(t, c.live); !bytes.Equal(after, before) {
		t.Errorf("row = %s after a second resume, want it left as %s", after, before)
	}
	next := mustQuiesce(t, s, quietWrites)
	s.ClearPending("host:h1")
	wantPending(t, s, c.live, marked)
	next()
	wantPending(t, s, c.live, map[string]string{})
}

func TestResumeTwiceKeepsOtherHold(t *testing.T) {
	c, s, _ := markedStore(t)
	marked := map[string]string{"library.ceiling": "host:h1"}
	outer := mustQuiesce(t, s, quietWrites)
	inner := mustQuiesce(t, s, quietAll)
	s.ClearPending("host:h1")
	inner()
	inner()
	wantPending(t, s, c.live, marked)
	s.ClearPending("host:h1")
	wantPending(t, s, c.live, marked)
	outer()
	wantPending(t, s, c.live, map[string]string{})
}

func TestNestedQuiesceAppliesAtLastResume(t *testing.T) {
	marked := map[string]string{"library.ceiling": "host:h1"}
	t.Run("applies", func(t *testing.T) {
		c, s, _ := markedStore(t)
		outer := mustQuiesce(t, s, quietWrites)
		inner := mustQuiesce(t, s, quietAll)
		s.ClearPending("host:h1")
		outer()
		wantPending(t, s, c.live, marked)
		inner()
		wantPending(t, s, c.live, map[string]string{})
	})
	t.Run("reopen_before_inner_drops", func(t *testing.T) {
		c, s, _ := markedStore(t)
		outer := mustQuiesce(t, s, quietWrites)
		s.ClearPending("host:h1")
		if err := c.live.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		inner := mustQuiesce(t, s, quietAll)
		inner()
		outer()
		wantPending(t, s, c.live, marked)
	})
}

func TestHeldClearsApplyInOneCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	var commits atomic.Int64
	c.live = newLiveWith(t, path, bolttable.Options{OnCommit: func(bolttable.Change) { commits.Add(1) }})
	c.sections[0].pending = func(p string) (Component, bool) {
		return Component{Name: "host:h2", Label: "h2", Kind: ComponentHost}, p == "arr.url"
	}
	s := openStore(t, c)
	if _, err := saveSection(t, s, "library", libraryBody(9090, 6)); err != nil {
		t.Fatal(err)
	}
	if _, err := saveSection(t, s, "arr", `{"url":"http://arr.lan","api_key":null,"indexers":[]}`); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, c.live, map[string]string{"library.port": "process", "library.ceiling": "host:h1", "arr.url": "host:h2"})
	resume := mustQuiesce(t, s, quietWrites)
	s.ClearPending("host:h1")
	s.ClearPending("host:h2")
	s.ClearPending("host:h1")
	s.ClearPending("host:h3")
	before := commits.Load()
	resume()
	if got := commits.Load() - before; got != 1 {
		t.Errorf("resume made %d commits, want the held clears in 1", got)
	}
	wantPending(t, s, c.live, map[string]string{"library.port": "process"})
}

func TestQuiesceRefusesUnknownLevel(t *testing.T) {
	for _, q := range []quiet{0, quietAll + 1} {
		c, s, _ := markedStore(t)
		if resume, err := s.quiesce(t.Context(), q); err == nil || resume != nil {
			t.Errorf("quiesce(%d) = %v, %v; want an error and no resume", q, resume != nil, err)
		}
		s.ClearPending("host:h1")
		wantPending(t, s, c.live, map[string]string{})
	}
}

func TestQuiesceEndedContextHoldsNothing(t *testing.T) {
	c, s, _ := markedStore(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if resume, err := s.quiesce(ctx, quietWrites); err != context.Canceled || resume != nil {
		t.Errorf("quiesce of an ended context = %v, %v; want context.Canceled and no resume", resume != nil, err)
	}
	s.ClearPending("host:h1")
	wantPending(t, s, c.live, map[string]string{})
}

func TestStoreQuiesceExported(t *testing.T) {
	marked := map[string]string{"library.ceiling": "host:h1"}
	t.Run("held_clear_applies", func(t *testing.T) {
		c, s, _ := markedStore(t)
		resume, err := s.Quiesce(t.Context(), wirestand.QuietWrites)
		if err != nil {
			t.Fatal(err)
		}
		s.ClearPending("host:h1")
		wantPending(t, s, c.live, marked)
		resume()
		wantPending(t, s, c.live, map[string]string{})
	})
	t.Run("settings_swap_drops", func(t *testing.T) {
		c, s, path := markedStore(t)
		resumeWrites, err := s.Quiesce(t.Context(), wirestand.QuietWrites)
		if err != nil {
			t.Fatal(err)
		}
		s.ClearPending("host:h1")
		st := stageArchiveWith(t.Context(), t, s.Stage, path, archiveOf(t, storedRow(1, libraryDocument(8080, 8), `{}`)))
		if st.err != nil {
			t.Fatal(st.err)
		}
		resumeAll, err := s.Quiesce(t.Context(), wirestand.QuietAll)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.live.Swap(t.Context(), func() error { return os.Rename(st.path, path) }); err != nil {
			t.Fatal(err)
		}
		resumeAll()
		resumeWrites()
		wantPending(t, s, c.live, marked)
	})
	t.Run("unknown_level", func(t *testing.T) {
		_, s, _ := markedStore(t)
		if resume, err := s.Quiesce(t.Context(), wirestand.QuietAll+1); err == nil || resume != nil {
			t.Errorf("Quiesce of an unknown level = %v, %v; want an error and no resume", resume != nil, err)
		}
	})
}
