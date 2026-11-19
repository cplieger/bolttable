package settingstore

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cplieger/bolttable"
)

// wantPending fails unless Current's restart marks and the stored row's
// are want.
func wantPending(t *testing.T, s *Store[testDoc], live *bolttable.Live, want map[string]string) {
	t.Helper()
	if got := s.Current().RestartPending; !maps.Equal(got, want) {
		t.Errorf("RestartPending = %v, want %v", got, want)
	}
	r, err := decodeRow(liveRow(t, live))
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(r.Marks, want) {
		t.Errorf("stored marks = %v, want %v", r.Marks, want)
	}
}

// reopenProcess closes c's handle and opens a new store over its file, as
// the next start of the process does.
func reopenProcess(t *testing.T, c *engineConfig[testDoc], path string) (*engineConfig[testDoc], *Store[testDoc]) {
	t.Helper()
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	c2, _ := testConfigAt(t, path)
	return c2, openStore(t, c2)
}

func TestBootOnlyChangeMarksProcess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	if _, err := saveKeeping(t, s, "library", `{"port":8080,"ceiling":4}`); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, c.live, map[string]string{})
	answer, err := saveKeeping(t, s, "library", `{"port":9090,"ceiling":4}`)
	if err != nil {
		t.Fatal(err)
	}
	marked := map[string]string{"library.port": "process"}
	if !maps.Equal(answer.RestartPending, marked) {
		t.Errorf("answer restart_pending = %v, want %v", answer.RestartPending, marked)
	}
	wantPending(t, s, c.live, marked)
	if _, err := saveKeeping(t, s, "arr", `{"url":"http://arr.lan","api_key":null,"indexers":[]}`); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, c.live, marked)
	if err := c.live.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, c.live, marked)
	c2, s2 := reopenProcess(t, c, path)
	wantPending(t, s2, c2.live, map[string]string{})
	if s2.Current().Document.Library.Port != 9090 {
		t.Errorf("port = %d, want the saved 9090", s2.Current().Document.Library.Port)
	}
}

func TestPendingMarkUntilClear(t *testing.T) {
	marked := map[string]string{"library.ceiling": "host:h1"}
	pendingStore := func(t *testing.T, o bolttable.Options) (*engineConfig[testDoc], *Store[testDoc], string) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		if err := c.live.Close(); err != nil {
			t.Fatal(err)
		}
		c.live = newLiveWith(t, path, o)
		s := openStore(t, c)
		if _, err := saveKeeping(t, s, "library", `{"port":8080,"ceiling":6}`); err != nil {
			t.Fatal(err)
		}
		wantPending(t, s, c.live, marked)
		return c, s, path
	}
	t.Run("until_clear", func(t *testing.T) {
		c, s, path := pendingStore(t, bolttable.Options{})
		if err := c.live.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		wantPending(t, s, c.live, marked)
		c, s = reopenProcess(t, c, path)
		wantPending(t, s, c.live, marked)
		if _, err := saveKeeping(t, s, "library", `{"port":9091,"ceiling":6}`); err != nil {
			t.Fatal(err)
		}
		both := map[string]string{"library.ceiling": "host:h1", "library.port": "process"}
		wantPending(t, s, c.live, both)

		before, ch := liveRow(t, c.live), s.Changed()
		s.ClearPending("host:h2")
		if after := liveRow(t, c.live); !bytes.Equal(after, before) {
			t.Errorf("row = %s after clearing a component with no mark, want it left as %s", after, before)
		}
		select {
		case <-ch:
			t.Error("Changed closed by a clear that wrote nothing")
		default:
		}
		cur := s.Current()
		s.ClearPending("host:h1")
		wantPending(t, s, c.live, map[string]string{"library.port": "process"})
		select {
		case <-ch:
		default:
			t.Error("Changed not closed by the clear's commit")
		}
		if got := s.Current(); got.Revision != cur.Revision || !maps.Equal(got.tags, cur.tags) {
			t.Errorf("revision %d tags %v after a clear, want %d %v unmoved", got.Revision, got.tags, cur.Revision, cur.tags)
		}
		answer, err := s.read(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(answer.RestartPending, map[string]string{"library.port": "process"}) {
			t.Errorf("read restart_pending = %v, want only the process mark", answer.RestartPending)
		}
	})
	t.Run("commit_fault", func(t *testing.T) {
		var fail atomic.Bool
		c, s, _ := pendingStore(t, bolttable.Options{CommitFault: func(context.Context) error {
			if fail.Load() {
				return errors.New("injected commit fault")
			}
			return nil
		}})
		var logs bytes.Buffer
		s.logger = slog.New(slog.NewTextHandler(&logs, nil))
		fail.Store(true)
		s.ClearPending("host:h1")
		fail.Store(false)
		wantPending(t, s, c.live, marked)
		if line := logs.String(); strings.Count(line, "\n") != 1 || !strings.Contains(line, "level=WARN") || !strings.Contains(line, "host:h1") {
			t.Errorf("log = %q, want one WARN line naming the component", line)
		}
	})
	t.Run("closed_handle", func(t *testing.T) {
		c, s, path := pendingStore(t, bolttable.Options{})
		var logs bytes.Buffer
		s.logger = slog.New(slog.NewTextHandler(&logs, nil))
		if err := c.live.Close(); err != nil {
			t.Fatal(err)
		}
		s.ClearPending("host:h1")
		if line := logs.String(); strings.Count(line, "\n") != 1 || !strings.Contains(line, "level=WARN") || !strings.Contains(line, "host:h1") {
			t.Errorf("log = %q, want one WARN line naming the component", line)
		}
		c2, _ := testConfigAt(t, path)
		s2 := openStore(t, c2)
		wantPending(t, s2, c2.live, marked)
	})
}
