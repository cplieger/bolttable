package settingstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
)

func TestDeriveSameTagWritesOnce(t *testing.T) {
	c, p, _ := deriveConfig(t)
	s := openDerived(t, c, p)
	first := p.awaitRun(t)
	settle(t, s)
	if err := p.live.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	second := p.awaitRun(t)
	settle(t, s)
	if first.err != nil || second.err != nil {
		t.Fatalf("runs = %v, %v; want both committed", first.err, second.err)
	}
	if second.rev != first.rev {
		t.Errorf("rev after the product file reopened = %s, want the unmoved %s", second.rev, first.rev)
	}
	if got := p.rowsOf(t)["writes"]; got != "1" {
		t.Errorf("writes = %s, want 1: a run at a recorded tag writes nothing", got)
	}
}

// TestDerivePendingAtUnmovedTag reopens the product file under the same
// settings open: the tag a run committed at is current again, yet the new
// file's state is not derived from it until a run commits.
func TestDerivePendingAtUnmovedTag(t *testing.T) {
	started := func(t *testing.T) (*product, *Store[testDoc]) {
		t.Helper()
		c, p, _ := deriveConfig(t)
		c.logger = slog.New(slog.DiscardHandler)
		s := openDerived(t, c, p)
		p.awaitRun(t)
		settle(t, s)
		return p, s
	}
	swapProduct := func(t *testing.T, p *product) {
		t.Helper()
		if err := p.live.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("due", func(t *testing.T) {
		p, s := started(t)
		resume := mustQuiesce(t, s, quietAll)
		swapProduct(t, p)
		if !s.DerivePending() {
			t.Error("DerivePending = false with a run due after the product file reopened")
		}
		resume()
		p.awaitRun(t)
		settle(t, s)
	})
	t.Run("running", func(t *testing.T) {
		p, s := started(t)
		before, entered, release := gate(p.callCount())
		defer release()
		p.setBefore(before)
		swapProduct(t, p)
		await(t, entered, "the reopen's run")
		if !s.DerivePending() {
			t.Error("DerivePending = false while the reopen's run is in flight")
		}
		release()
		p.awaitRun(t)
		settle(t, s)
	})
	t.Run("failed", func(t *testing.T) {
		shortRetry(t, time.Hour)
		p, s := started(t)
		n := p.callCount()
		p.setBefore(func(_ context.Context, i int) error {
			if i == n {
				return errBoom
			}
			return nil
		})
		swapProduct(t, p)
		p.awaitRun(t)
		derivedIs(t, s, errBoom)
		if !s.DerivePending() {
			t.Error("DerivePending = false after the reopen's run failed")
		}
	})
}

func TestDocumentTagAndBehind(t *testing.T) {
	c, p, _ := deriveConfig(t)
	s := startStore(t, c)
	if _, ok := s.tag(); ok {
		t.Error("tag() before the first open = true, want false")
	}
	if err := c.live.Open(); err != nil {
		t.Fatal(err)
	}
	if err := p.live.Open(); err != nil {
		t.Fatal(err)
	}
	want := tag{open: openToken(c.live.Epoch()), rev: 1}
	if got := docTagOf(t, s); got != want {
		t.Errorf("tag() = %s, want %s: the open's token and the document's revision", got, want)
	}
	if _, err := saveKeeping(t, s, "library", libraryBody(8080, 6)); err != nil {
		t.Fatal(err)
	}
	want.rev = 2
	if got := docTagOf(t, s); got != want {
		t.Errorf("tag() after a save = %s, want %s", got, want)
	}
	if s.behind(want) {
		t.Error("behind(the current tag) = true, want false")
	}
	for name, other := range map[string]tag{
		"older_revision": {open: want.open, rev: 1},
		"another_open":   {open: openToken([16]byte{1}), rev: 2},
	} {
		if !s.behind(other) {
			t.Errorf("behind(%s, %s) = false, want true", name, other)
		}
	}
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.tag(); ok {
		t.Error("tag() on a closed handle = true, want false")
	}
	if s.behind(tag{}) {
		t.Error("behind on a closed handle = true, want false")
	}
}

func TestDeriveAfterSettingsImport(t *testing.T) {
	c, p, path := deriveConfig(t)
	s := openDerived(t, c, p)
	first := p.awaitRun(t)
	settle(t, s)
	if st := importSettings(t, s, c.live, path, archiveOf(t, storedRow(1, libraryDocument(8080, 9), `{}`))); st.err != nil {
		t.Fatal(st.err)
	}
	got := p.awaitRun(t)
	settle(t, s)
	if got.doc.Library.Ceiling != 9 {
		t.Errorf("run's ceiling = %d, want the imported 9", got.doc.Library.Ceiling)
	}
	if got.prev != nil {
		t.Errorf("prev after a settings swap = %+v, want nil", *got.prev)
	}
	if want := docTagOf(t, s); got.rev != want || got.rev == first.rev {
		t.Errorf("rev = %s, want the new open's %s (the first run's was %s)", got.rev, want, first.rev)
	}
	if rows := p.rowsOf(t); rows["tag"] != got.rev.String() || rows["ceiling"] != "9" {
		t.Errorf("product rows = %v, want the import's ceiling recorded at %s", rows, got.rev)
	}
}

func TestDeriveAfterDataImport(t *testing.T) {
	c, p, _ := deriveConfig(t)
	s := openDerived(t, c, p)
	p.awaitRun(t)
	settle(t, s)
	other := filepath.Join(t.TempDir(), "other.db")
	db, err := bolttable.Open(other, productSchema, bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	foreign := tag{open: openToken([16]byte{7}), rev: 1}
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		return errors.Join(putText(tx, "tag", foreign.String()), putText(tx, "ceiling", "99"),
			putText(tx, "writes", "5"), putText(tx, "indexer:stray", "1"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.live.Swap(t.Context(), func() error { return os.Rename(other, p.path) }); err != nil {
		t.Fatal(err)
	}
	got := p.awaitRun(t)
	settle(t, s)
	if got.prev != nil {
		t.Errorf("prev after a data import = %+v, want nil", *got.prev)
	}
	rows := p.rowsOf(t)
	if want := docTagOf(t, s).String(); rows["tag"] != want || rows["ceiling"] != "4" || rows["writes"] != "6" {
		t.Errorf("product rows = %v, want ceiling 4 recomputed once at %s", rows, want)
	}
	if _, ok := rows["indexer:stray"]; ok {
		t.Error("the imported file's indexer row the document does not name is kept")
	}
}

func TestDeriveWaitsOnClosedHandle(t *testing.T) {
	c, p, _ := deriveConfig(t)
	logs := logTo(c)
	answerAtOnce(c)
	s := openDerived(t, c, p)
	p.awaitRun(t)
	settle(t, s)
	before, entered, release := gate(1)
	defer release()
	p.setBefore(before)
	if _, err := saveKeeping(t, s, "library", libraryBody(8080, 6)); err != nil {
		t.Fatal(err)
	}
	await(t, entered, "the save's run")
	renamed, swapped := make(chan struct{}), make(chan error, 1)
	go func() {
		swapped <- p.live.Swap(t.Context(), func() error { <-renamed; return nil })
	}()
	deadline := time.Now().Add(5 * time.Second)
	for isClosed(p.live.Opened()) {
		if time.Now().After(deadline) {
			t.Fatal("the product handle never started its swap")
		}
		time.Sleep(time.Millisecond)
	}
	release()
	if got := p.awaitRun(t); !errors.Is(got.err, bolttable.ErrClosed) {
		t.Fatalf("run during the swap = %v, want ErrClosed", got.err)
	}
	if !s.DerivePending() || s.Derived() != nil {
		t.Errorf("DerivePending %v, Derived %v during the swap; want pending and no error", s.DerivePending(), s.Derived())
	}
	p.noRun(t, "while the product handle is closed")
	close(renamed)
	if err := <-swapped; err != nil {
		t.Fatal(err)
	}
	if got := p.awaitRun(t); got.err != nil || got.doc.Library.Ceiling != 6 {
		t.Errorf("run after the reopen = ceiling %d, %v; want the saved 6 committed", got.doc.Library.Ceiling, got.err)
	}
	settle(t, s)
	if logs.String() != "" {
		t.Errorf("log = %q, want nothing for a run that met a swap", logs.String())
	}
	if got := p.rowsOf(t)["ceiling"]; got != "6" {
		t.Errorf("ceiling row = %s, want 6", got)
	}
}

func TestDeriveErrClosedFromElsewhereIsFailure(t *testing.T) {
	c, p, _ := deriveConfig(t)
	shortRetry(t, time.Hour)
	logs := logTo(c)
	p.before = func(_ context.Context, n int) error {
		if n == 0 {
			return fmt.Errorf("another file: %w", bolttable.ErrClosed)
		}
		return nil
	}
	s := openDerived(t, c, p)
	if got := p.awaitRun(t); !errors.Is(got.err, bolttable.ErrClosed) {
		t.Fatalf("first run = %v, want its ErrClosed", got.err)
	}
	p.noRun(t, "at once after an ErrClosed the product handle did not cause")
	derivedIs(t, s, bolttable.ErrClosed)
	if !strings.Contains(logs.String(), "level=ERROR") {
		t.Errorf("log = %q, want one ERROR line", logs.String())
	}
}

func TestDeriveNotRunWhileSettingsClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "settings.db")
	putRow(t, path, storedRow(2, defaultDocument, `{}`))
	c, p := deriveConfigAt(t, path, filepath.Join(dir, "data.db"))
	s := startStore(t, c)
	if err := c.live.Open(); err == nil {
		t.Fatal("open of a newer document succeeded, want it refused")
	}
	if err := p.live.Open(); err != nil {
		t.Fatal(err)
	}
	p.noRun(t, "while the settings handle is closed")
	if _, ok := s.tag(); ok {
		t.Error("tag() = true while the settings handle is closed")
	}
	if s.behind(tag{}) {
		t.Error("behind = true while the settings handle is closed")
	}
	if !s.DerivePending() || s.Derived() != nil {
		t.Errorf("DerivePending %v, Derived %v; want pending and no error", s.DerivePending(), s.Derived())
	}
	repaired := archiveOf(t, storedRow(1, libraryDocument(8080, 7), `{}`))
	if err := c.live.Swap(t.Context(), func() error { return os.Rename(repaired, path) }); err != nil {
		t.Fatal(err)
	}
	got := p.awaitRun(t)
	settle(t, s)
	if got.err != nil || got.doc.Library.Ceiling != 7 || got.rev != docTagOf(t, s) {
		t.Errorf("run after the repair = ceiling %d at %s, %v; want the repaired 7 at %s", got.doc.Library.Ceiling, got.rev, got.err, docTagOf(t, s))
	}
}

func TestDeriveWaitsForSettingsSwap(t *testing.T) {
	c, p, path := deriveConfig(t)
	s := openDerived(t, c, p)
	p.awaitRun(t)
	settle(t, s)
	next := archiveOf(t, storedRow(1, libraryDocument(8080, 9), `{}`))
	renamed, swapped := make(chan struct{}), make(chan error, 1)
	inRename := make(chan struct{})
	go func() {
		swapped <- c.live.Swap(t.Context(), func() error {
			close(inRename)
			<-renamed
			return os.Rename(next, path)
		})
	}()
	await(t, inRename, "the settings swap's rename")
	if err := p.live.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	p.noRun(t, "while the settings file is being replaced")
	close(renamed)
	if err := <-swapped; err != nil {
		t.Fatal(err)
	}
	got := p.awaitRun(t)
	settle(t, s)
	if got.err != nil || got.doc.Library.Ceiling != 9 || got.rev != docTagOf(t, s) {
		t.Errorf("run after the swap = ceiling %d at %s, %v; want the new file's 9 at its tag", got.doc.Library.Ceiling, got.rev, got.err)
	}
}

func TestDeriveReadsServedDocument(t *testing.T) {
	c, p, _ := deriveConfig(t)
	c.env = map[string]string{"library.ceiling": "LIB_CEILING"}
	c.lookup = envOf(map[string]string{"LIB_CEILING": "12"})
	s := openDerived(t, c, p)
	if got := p.awaitRun(t); got.doc.Library.Ceiling != 12 {
		t.Errorf("run's ceiling = %d, want the environment's 12, the value in effect", got.doc.Library.Ceiling)
	}
	settle(t, s)
}

func TestDeriveRunsOnceAfterSettingsRestore(t *testing.T) {
	c, p, path := deriveConfig(t)
	s := openDerived(t, c, p)
	p.awaitRun(t)
	settle(t, s)
	damaged := archiveOf(t, storedRow(2, defaultDocument, `{}`))
	if err := c.live.Swap(t.Context(), func() error { return os.Rename(damaged, path) }); err == nil {
		t.Fatal("swap onto a newer document succeeded, want its open refused")
	}
	if !s.DerivePending() {
		t.Error("DerivePending = false once the settings handle closed, want true")
	}
	if err := p.live.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	p.noRun(t, "while the settings handle is closed")
	restored := archiveOf(t, storedRow(1, libraryDocument(8080, 5), `{}`))
	if err := c.live.Swap(t.Context(), func() error { return os.Rename(restored, path) }); err != nil {
		t.Fatal(err)
	}
	got := p.awaitRun(t)
	settle(t, s)
	if got.err != nil || got.doc.Library.Ceiling != 5 {
		t.Errorf("run after the restore = ceiling %d, %v; want the restored 5", got.doc.Library.Ceiling, got.err)
	}
	if n := p.callCount(); n != 2 {
		t.Errorf("%d runs, want 2: the start's and one after the restore", n)
	}
}

// A settings reset is a swap onto a new file, whose open writes the
// defaults: the one run from defaults, and it runs once.
func TestDeriveRunsOnceAfterSettingsReset(t *testing.T) {
	c, p, path := deriveConfig(t)
	s := openDerived(t, c, p)
	p.awaitRun(t)
	settle(t, s)
	if _, err := saveKeeping(t, s, "library", libraryBody(8080, 7)); err != nil {
		t.Fatal(err)
	}
	p.awaitRun(t)
	settle(t, s)
	damaged := archiveOf(t, storedRow(2, defaultDocument, `{}`))
	if err := c.live.Swap(t.Context(), func() error { return os.Rename(damaged, path) }); err == nil {
		t.Fatal("swap onto a newer document succeeded, want its open refused")
	}
	p.noRun(t, "while the settings handle is closed")
	if err := c.live.Swap(t.Context(), func() error { return os.Remove(path) }); err != nil {
		t.Fatal(err)
	}
	got := p.awaitRun(t)
	settle(t, s)
	if got.err != nil || !reflect.DeepEqual(got.doc, testDefaults()) || got.prev != nil {
		t.Errorf("run after the reset = %+v, prev %v, %v; want the defaults with a nil prev", got.doc, got.prev, got.err)
	}
	if n := p.callCount(); n != 3 {
		t.Errorf("%d runs, want 3: the start's, the save's and one after the reset", n)
	}
}

func TestDeriveRetriesAfterError(t *testing.T) {
	t.Run("every_interval", func(t *testing.T) {
		shortRetry(t, 50*time.Millisecond)
		c, p, _ := deriveConfig(t)
		logs := logTo(c)
		p.before = func(_ context.Context, n int) error {
			if n < 2 {
				return errBoom
			}
			return nil
		}
		s := openDerived(t, c, p)
		if got := p.awaitRun(t); !errors.Is(got.err, errBoom) {
			t.Fatalf("first run = %v, want errBoom", got.err)
		}
		derivedIs(t, s, errBoom)
		if a, err := s.read(t.Context()); err != nil || !a.DerivePending {
			t.Errorf("read's derive_pending = %v, %v; want true while the run fails", a.DerivePending, err)
		}
		if got := p.awaitRun(t); !errors.Is(got.err, errBoom) {
			t.Fatalf("second run = %v, want errBoom", got.err)
		}
		if got := p.awaitRun(t); got.err != nil || got.prev != nil {
			t.Errorf("retry = %v, prev %v; want it committed with no prev", got.err, got.prev != nil)
		}
		settle(t, s)
		if err := s.Derived(); err != nil {
			t.Errorf("Derived after the retry = %v, want nil", err)
		}
		if a, err := s.read(t.Context()); err != nil || a.DerivePending {
			t.Errorf("read's derive_pending = %v, %v; want false once a run commits", a.DerivePending, err)
		}
		if n := strings.Count(logs.String(), "level=ERROR"); n != 2 || !strings.Contains(logs.String(), "boom") {
			t.Errorf("log = %q, want one ERROR line per failed run", logs.String())
		}
	})
	t.Run("at_the_next_trigger", func(t *testing.T) {
		shortRetry(t, time.Hour)
		c, p, _ := deriveConfig(t)
		c.logger = slog.New(slog.DiscardHandler)
		p.before = func(_ context.Context, n int) error {
			if n == 0 {
				return errBoom
			}
			return nil
		}
		s := openDerived(t, c, p)
		p.awaitRun(t)
		derivedIs(t, s, errBoom)
		if !s.DerivePending() {
			t.Error("DerivePending = false after a failed run, want true until a run commits")
		}
		p.noRun(t, "before the retry interval")
		if _, err := saveKeeping(t, s, "library", libraryBody(8080, 6)); err != nil {
			t.Fatal(err)
		}
		if got := p.awaitRun(t); got.err != nil || got.prev != nil {
			t.Errorf("run at the save = %v, prev %v; want it committed with no prev, the last run having failed", got.err, got.prev != nil)
		}
		settle(t, s)
	})
}

func TestDerivePrevOnlyOnSavesOwnRun(t *testing.T) {
	saveCeiling := func(t *testing.T, s *Store[testDoc], ceiling int) {
		t.Helper()
		if _, err := saveKeeping(t, s, "library", libraryBody(8080, ceiling)); err != nil {
			t.Fatal(err)
		}
	}
	started := func(t *testing.T) (*engineConfig[testDoc], *product, *Store[testDoc]) {
		t.Helper()
		c, p, _ := deriveConfig(t)
		c.logger = slog.New(slog.DiscardHandler)
		answerAtOnce(c)
		s := openDerived(t, c, p)
		if got := p.awaitRun(t); got.prev != nil {
			t.Errorf("run at start has prev %+v, want nil", *got.prev)
		}
		settle(t, s)
		return c, p, s
	}
	t.Run("saves_own_run", func(t *testing.T) {
		_, p, s := started(t)
		saveCeiling(t, s, 6)
		got := p.awaitRun(t)
		if got.prev == nil || got.prev.Library.Ceiling != 4 || got.doc.Library.Ceiling != 6 {
			t.Fatalf("save's run = doc %d prev %v; want doc 6 with the replaced document, ceiling 4, as prev", got.doc.Library.Ceiling, got.prev)
		}
		settle(t, s)
	})
	t.Run("swap_of_either_file", func(t *testing.T) {
		c, p, s := started(t)
		for name, live := range map[string]*bolttable.Live{"settings": c.live, "product": p.live} {
			if err := live.Swap(t.Context(), func() error { return nil }); err != nil {
				t.Fatal(err)
			}
			if got := p.awaitRun(t); got.prev != nil {
				t.Errorf("run after a %s swap has prev, want nil", name)
			}
			settle(t, s)
		}
	})
	t.Run("retry", func(t *testing.T) {
		shortRetry(t, 20*time.Millisecond)
		_, p, s := started(t)
		p.setBefore(func(_ context.Context, n int) error {
			if n == 1 {
				return errBoom
			}
			return nil
		})
		saveCeiling(t, s, 6)
		if got := p.awaitRun(t); got.prev == nil || !errors.Is(got.err, errBoom) {
			t.Fatalf("save's run = %v, prev %v; want it failed with a prev", got.err, got.prev != nil)
		}
		if got := p.awaitRun(t); got.err != nil || got.prev != nil {
			t.Errorf("retry = %v, prev %v; want it committed with no prev", got.err, got.prev != nil)
		}
		settle(t, s)
	})
	t.Run("coalesced", func(t *testing.T) {
		_, p, s := started(t)
		before, entered, release := gate(1)
		defer release()
		p.setBefore(before)
		saveCeiling(t, s, 6)
		await(t, entered, "the first save's run")
		saveCeiling(t, s, 7)
		saveCeiling(t, s, 8)
		release()
		if got := p.awaitRun(t); got.prev == nil {
			t.Error("the first save's own run has no prev")
		}
		if got := p.awaitRun(t); got.prev != nil || got.doc.Library.Ceiling != 8 {
			t.Errorf("coalesced run = doc %d, prev %v; want the newest document, 8, with no prev", got.doc.Library.Ceiling, got.prev != nil)
		}
		settle(t, s)
		if n := p.callCount(); n != 3 {
			t.Errorf("%d runs, want 3: start, the first save's, one for the two after it", n)
		}
	})
	t.Run("one_save_behind_a_run", func(t *testing.T) {
		_, p, s := started(t)
		before, entered, release := gate(1)
		defer release()
		p.setBefore(before)
		saveCeiling(t, s, 6)
		await(t, entered, "the first save's run")
		saveCeiling(t, s, 7)
		release()
		p.awaitRun(t)
		if got := p.awaitRun(t); got.prev == nil || got.prev.Library.Ceiling != 6 {
			t.Errorf("second save's run prev = %v, want the document at ceiling 6 the run before it committed", got.prev)
		}
		settle(t, s)
	})
	t.Run("save_then_open", func(t *testing.T) {
		_, p, s := started(t)
		resume := mustQuiesce(t, s, quietAll)
		saveCeiling(t, s, 6)
		if err := p.live.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		resume()
		if got := p.awaitRun(t); got.prev != nil {
			t.Errorf("run for a save and a product swap has prev %+v, want nil", *got.prev)
		}
		settle(t, s)
	})
	t.Run("open_then_save", func(t *testing.T) {
		_, p, s := started(t)
		resume := mustQuiesce(t, s, quietAll)
		if err := p.live.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		saveCeiling(t, s, 6)
		resume()
		if got := p.awaitRun(t); got.prev != nil {
			t.Errorf("run for a product swap and a save has prev %+v, want nil", *got.prev)
		}
		settle(t, s)
	})
	t.Run("requeued_run_then_save", func(t *testing.T) {
		_, p, s := started(t)
		before, entered := cancelGate(p.callCount())
		p.setBefore(before)
		if err := p.live.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		await(t, entered, "the product swap's run")
		saveCeiling(t, s, 6)
		resume := mustQuiesce(t, s, quietAll)
		p.awaitRun(t)
		resume()
		if got := p.awaitRun(t); got.prev != nil || got.doc.Library.Ceiling != 6 {
			t.Errorf("run after a cancelled run and a save = doc %d, prev %v; want 6 with no prev", got.doc.Library.Ceiling, got.prev != nil)
		}
		settle(t, s)
	})
	t.Run("after_a_failed_run", func(t *testing.T) {
		shortRetry(t, time.Hour)
		_, p, s := started(t)
		p.setBefore(func(_ context.Context, n int) error {
			if n == 1 {
				return errBoom
			}
			return nil
		})
		saveCeiling(t, s, 6)
		p.awaitRun(t)
		saveCeiling(t, s, 7)
		if got := p.awaitRun(t); got.prev != nil {
			t.Errorf("run after a failed run has prev %+v, want nil: the product state is not derived from the replaced document", *got.prev)
		}
		settle(t, s)
	})
}

func TestDeriveNilPrevMatchesLive(t *testing.T) {
	dir := t.TempDir()
	settings, data, copied := filepath.Join(dir, "settings.db"), filepath.Join(dir, "data.db"), filepath.Join(dir, "copy.db")
	c, p := deriveConfigAt(t, settings, data)
	s := openDerived(t, c, p)
	p.awaitRun(t)
	if _, err := saveKeeping(t, s, "arr", fmt.Sprintf(arrIndexers, `{"id":"a","key":null},{"id":"b","key":null}`)); err != nil {
		t.Fatal(err)
	}
	p.awaitRun(t)
	settle(t, s)
	if err := p.live.Backup(t.Context(), copied); err != nil {
		t.Fatal(err)
	}
	if _, err := saveKeeping(t, s, "arr", fmt.Sprintf(arrIndexers, `{"id":"b","key":null},{"id":"c","key":null}`)); err != nil {
		t.Fatal(err)
	}
	if got := p.awaitRun(t); got.prev == nil {
		t.Fatal("the save's own run has no prev")
	}
	settle(t, s)
	live := p.indexerRows(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := errors.Join(s.Close(ctx), c.live.Close(), p.live.Close()); err != nil {
		t.Fatal(err)
	}
	c2, p2 := deriveConfigAt(t, settings, copied)
	s2 := openDerived(t, c2, p2)
	if got := p2.awaitRun(t); got.prev != nil || got.err != nil {
		t.Fatalf("catch-up = %v, prev %v; want it committed with no prev", got.err, got.prev != nil)
	}
	settle(t, s2)
	caught := p2.indexerRows(t)
	if want := []string{"b", "c"}; !slices.Equal(live, want) || !slices.Equal(caught, want) {
		t.Errorf("indexer rows: save's run %v, catch-up %v; want both %v", live, caught, want)
	}
}

func TestCloseStopsRunner(t *testing.T) {
	t.Run("cancels_and_waits_for_the_run", func(t *testing.T) {
		c, p, _ := deriveConfig(t)
		logs := logTo(c)
		before, entered := cancelGate(0)
		p.before = before
		s := openDerived(t, c, p)
		await(t, entered, "the start's run")
		if err := s.Close(t.Context()); err != nil {
			t.Fatalf("Close = %v", err)
		}
		select {
		case got := <-p.ran:
			if !errors.Is(got.err, context.Canceled) {
				t.Errorf("run in flight at Close = %v, want its context cancelled", got.err)
			}
		default:
			t.Fatal("Close returned before the run in flight did")
		}
		if err := p.live.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		p.noRun(t, "after Close")
		if logs.String() != "" || s.Derived() != nil {
			t.Errorf("log %q, Derived %v after a run Close cancelled; want neither", logs.String(), s.Derived())
		}
		if err := s.Close(t.Context()); err != nil {
			t.Errorf("a second Close = %v, want nil", err)
		}
	})
	t.Run("context_ends_first", func(t *testing.T) {
		c, p, _ := deriveConfig(t)
		before, entered, release := gate(0)
		defer release()
		p.before = before
		s := openDerived(t, c, p)
		await(t, entered, "the start's run")
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if err := s.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close under a run that does not return = %v, want the context's error", err)
		}
		release()
		if err := s.Close(t.Context()); err != nil {
			t.Errorf("Close once the run returned = %v, want nil", err)
		}
	})
	t.Run("no_derive", func(t *testing.T) {
		c, _ := testConfig(t)
		s := openStore(t, c)
		if err := s.Close(t.Context()); err != nil || s.DerivePending() || s.Derived() != nil {
			t.Errorf("Close %v, DerivePending %v, Derived %v; want nil, false, nil", err, s.DerivePending(), s.Derived())
		}
	})
}

func TestQuietAllHoldsRunner(t *testing.T) {
	t.Run("holds_until_resume", func(t *testing.T) {
		c, p, _ := deriveConfig(t)
		s := openDerived(t, c, p)
		p.awaitRun(t)
		settle(t, s)
		resume := mustQuiesce(t, s, quietAll)
		if err := p.live.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		p.noRun(t, "while quiesced at quietAll")
		resume()
		if got := p.awaitRun(t); got.err != nil {
			t.Errorf("run at resume = %v", got.err)
		}
		settle(t, s)
	})
	t.Run("cancels_and_waits_for_the_run", func(t *testing.T) {
		c, p, _ := deriveConfig(t)
		before, entered := cancelGate(1)
		c.logger = slog.New(slog.DiscardHandler)
		answerAtOnce(c)
		s := openDerived(t, c, p)
		p.awaitRun(t)
		settle(t, s)
		p.setBefore(before)
		if _, err := saveKeeping(t, s, "library", libraryBody(8080, 6)); err != nil {
			t.Fatal(err)
		}
		await(t, entered, "the save's run")
		resume := mustQuiesce(t, s, quietAll)
		select {
		case got := <-p.ran:
			if !errors.Is(got.err, context.Canceled) {
				t.Errorf("run in flight at quietAll = %v, want its context cancelled", got.err)
			}
		default:
			t.Fatal("quiesce returned before the run in flight did")
		}
		if s.Derived() != nil {
			t.Errorf("Derived = %v after a cancelled run, want nil", s.Derived())
		}
		p.noRun(t, "while quiesced at quietAll")
		resume()
		if got := p.awaitRun(t); got.err != nil || got.doc.Library.Ceiling != 6 || got.prev != nil {
			t.Errorf("run at resume = ceiling %d, %v, prev %v; want 6 committed with no prev", got.doc.Library.Ceiling, got.err, got.prev != nil)
		}
		settle(t, s)
	})
	t.Run("quiet_writes_keeps_running", func(t *testing.T) {
		c, p, _ := deriveConfig(t)
		s := openDerived(t, c, p)
		p.awaitRun(t)
		settle(t, s)
		resume := mustQuiesce(t, s, quietWrites)
		defer resume()
		if err := p.live.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		if got := p.awaitRun(t); got.err != nil {
			t.Errorf("run under quietWrites = %v", got.err)
		}
		settle(t, s)
	})
	t.Run("context_ends_first", func(t *testing.T) {
		c, s, _ := markedStoreDerived(t)
		before, entered, release := gate(c.product.callCount())
		defer release()
		c.product.setBefore(before)
		if err := c.product.live.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		await(t, entered, "the swap's run")
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if resume, err := s.quiesce(ctx, quietAll); !errors.Is(err, context.DeadlineExceeded) || resume != nil {
			t.Fatalf("quiesce under a run that does not return = %v, %v; want the context's error", resume != nil, err)
		}
		s.ClearPending("host:h1")
		wantPending(t, s, c.live, map[string]string{})
		release()
		c.product.awaitRun(t)
		settle(t, s)
		if err := c.product.live.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		if got := c.product.awaitRun(t); got.err != nil {
			t.Errorf("run after the quiesce gave up = %v, want the runner not held", got.err)
		}
	})
}

// derivedMarked is a derived store's config with its product.
type derivedMarked struct {
	*engineConfig[testDoc]
	product *product
}

// markedStoreDerived opens a derived store whose library ceiling was saved,
// so host:h1 holds a mark, with every run so far committed.
func markedStoreDerived(t *testing.T) (derivedMarked, *Store[testDoc], string) {
	t.Helper()
	c, p, path := deriveConfig(t)
	s := openDerived(t, c, p)
	if _, err := saveKeeping(t, s, "library", libraryBody(8080, 6)); err != nil {
		t.Fatal(err)
	}
	settle(t, s)
	for len(p.ran) > 0 {
		<-p.ran
	}
	wantPending(t, s, c.live, map[string]string{"library.ceiling": "host:h1"})
	return derivedMarked{c, p}, s, path
}
