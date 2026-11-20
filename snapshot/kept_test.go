package snapshot

import (
	"context"
	"errors"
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

// decideOps are the two decisions on a kept generation.
var decideOps = []string{opRevert, opKeep}

// decide runs op on the kept generation.
func (lf *liveFixture) decide(ctx context.Context, op string) ([]string, error) {
	if op == opRevert {
		return lf.s.revert(ctx)
	}
	return lf.s.keep(ctx)
}

// liveSums is the SHA-256 of each part's live file.
func (lf *liveFixture) liveSums(t *testing.T) map[string]string {
	t.Helper()
	sums := map[string]string{}
	for _, part := range partOrder {
		sums[part] = fileSum(t, lf.paths.live(part))
	}
	return sums
}

// assertDecided fails t unless no kept generation, kept record, marker,
// kept file or kept file's lock remains, and nothing is blocked.
func (lf *liveFixture) assertDecided(t *testing.T) {
	t.Helper()
	if k, ok := lf.files.Kept(); ok {
		t.Errorf("Kept() = %+v, want none", k)
	}
	if b := lf.files.Outcome().Blocked; b != nil {
		t.Errorf("Blocked = %v, want none", b)
	}
	assertAbsent(t, lf.s.c.paths.Kept, lf.s.c.paths.Marker)
	for _, part := range partOrder {
		pre := preImportName(lf.paths.live(part))
		assertAbsent(t, pre, lockName(pre))
	}
}

// restart closes the process's handles and locks and runs the next
// start's Recover.
func (lf *liveFixture) restart(t *testing.T) *Files {
	t.Helper()
	for _, part := range partOrder {
		if err := lf.c.part(part).live.Close(); err != nil {
			t.Fatalf("close the %s handle: %v", part, err)
		}
	}
	if err := lf.files.Close(); err != nil {
		t.Fatalf("release the locks: %v", err)
	}
	return recoverFixture(t, lf.paths)
}

// resumedSince fails t when an event after the first n shows maintenance
// ending.
func resumedSince(t *testing.T, ev *events, n int) {
	t.Helper()
	for _, e := range ev.list()[n:] {
		if strings.Contains(e, "resume") {
			t.Errorf("maintenance ended (%q) after an unfinished commit", ev.list()[n:])
			return
		}
	}
}

func TestRevertRestoresFilesByteEqual(t *testing.T) {
	for _, mix := range crashMixes {
		t.Run(strings.Join(mix, "_"), func(t *testing.T) {
			lf := importFixture(t, liveOptions{})
			before := lf.liveSums(t)
			archive := sourceArchive(t, mix...)
			lf.mustImport(t, archive, mix...)
			parts, err := lf.s.revert(t.Context())
			if err != nil {
				t.Fatalf("revert = %v", err)
			}
			if want, _ := swapOrder(mix); !slices.Equal(parts, want) {
				t.Errorf("parts = %q, want %q", parts, want)
			}
			if after := lf.liveSums(t); !maps.Equal(after, before) {
				t.Errorf("the live files after the revert are not the files before the import:\nbefore %v\nafter  %v", before, after)
			}
			lf.assertDecided(t)
			if slices.Contains(mix, partData) && !lf.itemFound(t, targetItem) {
				t.Error("the product handle does not serve the file put back")
			}
			if slices.Contains(mix, partAccounts) && !lf.accountFound(t, targetAccount) {
				t.Error("the accounts handle does not serve the file put back")
			}
			lf.mustImport(t, archive, mix...)
		})
	}
}

func TestRevertRestoresSettingsFile(t *testing.T) {
	lf := importFixture(t, liveOptions{})
	before := lf.liveSums(t)
	content := lf.content(t, partSettings)
	mix := []string{partSettings, partAccounts}
	lf.mustImport(t, sourceArchive(t, mix...), mix...)
	if k, _ := lf.files.Kept(); !slices.Equal(k.Parts, []string{partAccounts, partSettings}) {
		t.Errorf("Kept().Parts = %q, want accounts and settings", k.Parts)
	}
	if _, err := lf.s.revert(t.Context()); err != nil {
		t.Fatalf("revert = %v", err)
	}
	for _, part := range mix {
		if got := fileSum(t, lf.paths.live(part)); got != before[part] {
			t.Errorf("the %s file is not the file before the import", part)
		}
	}
	if !maps.Equal(lf.content(t, partSettings), content) {
		t.Error("the settings handle does not serve the file put back")
	}
	lf.assertDecided(t)
}

func TestRevertLeavesAbsentLiveImported(t *testing.T) {
	lf := importFixture(t, liveOptions{unopened: []string{partData}})
	settings := fileSum(t, lf.paths.Settings)
	parts := []string{partData, partSettings}
	archive := sourceArchive(t, parts...)
	lf.mustImport(t, archive, parts...)
	if k, _ := lf.files.Kept(); !slices.Equal(k.Parts, []string{partSettings}) {
		t.Errorf("Kept().Parts = %q, want settings alone", k.Parts)
	}
	reverted, err := lf.s.revert(t.Context())
	if err != nil {
		t.Fatalf("revert = %v", err)
	}
	if !slices.Equal(reverted, []string{partSettings}) {
		t.Errorf("parts = %q, want settings alone", reverted)
	}
	if err := lf.c.data.live.Err(); err != nil {
		t.Fatalf("the data handle after the revert: %v", err)
	}
	if !maps.Equal(lf.content(t, partData), archivePart(t, archive, partData)) {
		t.Error("the product file, absent before the import, is not the archive's part")
	}
	if fileSum(t, lf.paths.Settings) != settings {
		t.Error("the settings file is not the file before the import")
	}
	lf.assertDecided(t)
}

func TestRevertMaintenance(t *testing.T) {
	var ev events
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		quietWith(c, &ev, "settings", "api")
		c.afterImport = func(_ context.Context, o Outcome) { ev.add("after " + o.Op + " " + strings.Join(o.Parts, ",")) }
		c.data.live.OnOpen(func(*bolttable.DB) error {
			ev.add("open data")
			return nil
		})
	}})
	lf.mustImport(t, sourceArchive(t, partData), partData)
	n := len(ev.list())
	if _, err := lf.s.revert(t.Context()); err != nil {
		t.Fatalf("revert = %v", err)
	}
	want := []string{
		"settings writes", "api writes", "settings all", "api all", "open data",
		"api resume all", "settings resume all", "after revert data", "api resume writes", "settings resume writes",
	}
	if got := ev.list()[n:]; !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}
}

func TestKeepDeletesKeptFiles(t *testing.T) {
	var ev events
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) { quietWith(c, &ev, "api") }})
	all := []string{partData, partSettings, partAccounts}
	archive := sourceArchive(t, all...)
	lf.mustImport(t, archive, all...)
	for _, part := range partOrder {
		put(t, lockName(preImportName(lf.paths.live(part))), "")
	}
	sums := lf.liveSums(t)
	n := len(ev.list())
	parts, err := lf.s.keep(t.Context())
	if err != nil {
		t.Fatalf("keep = %v", err)
	}
	if want, _ := swapOrder(all); !slices.Equal(parts, want) {
		t.Errorf("parts = %q, want %q", parts, want)
	}
	if after := lf.liveSums(t); !maps.Equal(after, sums) {
		t.Error("a keep changed a live file")
	}
	lf.assertDecided(t)
	for _, part := range partOrder {
		assertPresent(t, lockName(lf.paths.live(part)))
		assertLocked(t, lf.paths.live(part))
	}
	if got := ev.list()[n:]; len(got) != 0 {
		t.Errorf("a keep took maintenance: %q", got)
	}
	lf.mustImport(t, archive, all...)
}

func TestRevertRefusesMissing(t *testing.T) {
	lf := importFixture(t, liveOptions{})
	parts := []string{partData, partSettings}
	lf.mustImport(t, sourceArchive(t, parts...), parts...)
	gone := preImportName(lf.paths.Data)
	if err := os.Remove(gone); err != nil {
		t.Fatal(err)
	}
	before := scanTree(t, lf.dir)
	_, err := lf.s.revert(t.Context())
	r := wantRefusal(t, err, codeKeptMissing, partData)
	if len(r.Fields) == 1 && (r.Fields[0].Code != "missing" || r.Fields[0].Message != "the kept data file is gone") {
		t.Errorf("field = %+v, want the missing kept part named without its path", r.Fields[0])
	}
	if got, _ := r.Detail["missing"].([]string); !slices.Equal(got, []string{partData}) {
		t.Errorf("detail missing = %v, want [data]", r.Detail["missing"])
	}
	if after := scanTree(t, lf.dir); !maps.Equal(before, after) {
		t.Error("a refused revert changed the tree")
	}
	if _, ok := lf.files.Kept(); !ok {
		t.Fatal("a refused revert dropped the kept generation")
	}
	kept, err := lf.s.keep(t.Context())
	if err != nil {
		t.Fatalf("keep with a kept file gone = %v", err)
	}
	if !slices.Equal(kept, []string{partSettings, partData}) {
		t.Errorf("parts = %q, want settings and data", kept)
	}
	lf.assertDecided(t)
}

func TestNotKept(t *testing.T) {
	var ev events
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) { quietWith(c, &ev, "api") }})
	before := scanTree(t, lf.dir)
	for _, op := range decideOps {
		t.Run(op, func(t *testing.T) {
			_, err := lf.decide(t.Context(), op)
			wantRefusal(t, err, codeNotKept)
		})
	}
	if after := scanTree(t, lf.dir); !maps.Equal(before, after) {
		t.Error("a refused decision changed the tree")
	}
	if got := ev.list(); len(got) != 0 {
		t.Errorf("a refused decision quiesced: %q", got)
	}
}

func TestKeepAndRevertAdmission(t *testing.T) {
	t.Run("busy", func(t *testing.T) {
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
			_, err := lf.run(t.Context(), sourceArchive(t, partData), []string{partData}, false, false)
			first <- err
		}()
		waitClosed(t, entered, "the import's maintenance")
		for _, op := range decideOps {
			_, err := lf.decide(t.Context(), op)
			if r := wantRefusal(t, err, codeBusy); r.Retry != 5*time.Second {
				t.Errorf("%s: retry = %v, want 5s", op, r.Retry)
			}
		}
		close(release)
		if err := <-first; err != nil {
			t.Errorf("the import = %v", err)
		}
	})
	t.Run("blocked", func(t *testing.T) {
		lf := importFixture(t, liveOptions{})
		lf.mustImport(t, sourceArchive(t, partData), partData)
		lf.files.setOutcome(&Outcome{Blocked: &Blocked{State: stateMarkerMismatch, Paths: []string{lf.paths.Data}}})
		before := scanTree(t, lf.dir)
		for _, op := range decideOps {
			_, err := lf.decide(t.Context(), op)
			r := wantRefusal(t, err, codeBlocked)
			if r.Detail["state"] != stateMarkerMismatch || len(r.Detail) != 1 {
				t.Errorf("%s: detail = %v", op, r.Detail)
			}
		}
		if after := scanTree(t, lf.dir); !maps.Equal(before, after) {
			t.Error("a refused decision changed the tree")
		}
	})
}

func TestDecideWithNothingSetAside(t *testing.T) {
	for _, op := range decideOps {
		t.Run(op, func(t *testing.T) {
			var ev events
			lf := importFixture(t, liveOptions{unopened: []string{partData}, edit: func(c *engineConfig) { quietWith(c, &ev, "api") }})
			archive := sourceArchive(t, partData)
			lf.mustImport(t, archive, partData)
			n := len(ev.list())
			parts, err := lf.decide(t.Context(), op)
			if err != nil {
				t.Fatalf("%s = %v", op, err)
			}
			if len(parts) != 0 {
				t.Errorf("parts = %q, want none", parts)
			}
			lf.assertDecided(t)
			if !maps.Equal(lf.content(t, partData), archivePart(t, archive, partData)) {
				t.Error("the product file is not the archive's part")
			}
			if got := ev.list()[n:]; len(got) != 0 {
				t.Errorf("a decision with nothing set aside quiesced: %q", got)
			}
		})
	}
}

func TestRevertFailureAfterCommitIsLiveFinishFailed(t *testing.T) {
	var ev events
	var armed atomic.Bool
	var lf *liveFixture
	lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
		quietWith(c, &ev, "api")
		c.fs = &hookFS{fail: failOnce(errInjected, func(_ []fsCall, call fsCall) bool {
			return armed.Load() && call.op == "rename" && call.paths[0] == preImportName(lf.paths.Settings)
		})}
	}})
	before := lf.liveSums(t)
	all := []string{partData, partSettings, partAccounts}
	lf.mustImport(t, sourceArchive(t, all...), all...)
	n := len(ev.list())
	armed.Store(true)
	_, err := lf.s.revert(t.Context())
	lf.wantUnfinishedOp(t, err, opRevert, "swap", errInjected, lf.paths.Settings)
	if !errors.Is(lf.c.settings.live.Err(), errInjected) {
		t.Errorf("the settings handle's Err = %v, want the failure", lf.c.settings.live.Err())
	}
	if fileSum(t, lf.paths.Accounts) != before[partAccounts] {
		t.Error("the accounts file, put back first, is not the file before the import")
	}
	assertPresent(t, preImportName(lf.paths.Settings), preImportName(lf.paths.Data), lf.s.c.paths.Marker, lf.s.c.paths.Kept)
	resumedSince(t, &ev, n)

	files := lf.restart(t)
	o := files.Outcome()
	if o.Blocked != nil || o.Op != opRevert || !o.Committed || !slices.Equal(o.Parts, []string{partAccounts, partSettings, partData}) {
		t.Errorf("the next start's Outcome = %+v, want the revert finished", o)
	}
	if after := lf.liveSums(t); !maps.Equal(after, before) {
		t.Error("the next start did not put back every kept file")
	}
	if k, ok := files.Kept(); ok {
		t.Errorf("Kept() = %+v after the revert finished", k)
	}
	lf.files = files
	lf.assertDecided(t)
}

func TestKeepFailureAfterCommitIsLiveFinishFailed(t *testing.T) {
	var armed atomic.Bool
	var lf *liveFixture
	lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
		c.fs = &hookFS{fail: failOnce(errInjected, func(_ []fsCall, call fsCall) bool {
			return armed.Load() && call.op == "remove" && call.paths[0] == preImportName(lf.paths.Data)
		})}
	}})
	all := []string{partData, partSettings, partAccounts}
	lf.mustImport(t, sourceArchive(t, all...), all...)
	sums := lf.liveSums(t)
	armed.Store(true)
	_, err := lf.s.keep(t.Context())
	lf.wantUnfinishedOp(t, err, opKeep, "remove", errInjected, preImportName(lf.paths.Data))
	assertAbsent(t, preImportName(lf.paths.Accounts), preImportName(lf.paths.Settings))
	assertPresent(t, preImportName(lf.paths.Data), lf.s.c.paths.Marker, lf.s.c.paths.Kept)

	files := lf.restart(t)
	if o := files.Outcome(); o.Blocked != nil || o.Op != opKeep || !o.Committed {
		t.Errorf("the next start's Outcome = %+v, want the keep finished", o)
	}
	if after := lf.liveSums(t); !maps.Equal(after, sums) {
		t.Error("finishing the keep changed a live file")
	}
	lf.files = files
	lf.assertDecided(t)
}

func TestDecideRecordFailureIsLiveFinishFailed(t *testing.T) {
	for _, op := range decideOps {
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
					return c.op == "syncDir" && lastIs(prev, "remove", lockName(preImportName(lf.paths.Data)))
				},
				path: func(lf *liveFixture) string { return filepath.Dir(lf.paths.Accounts) },
			},
			{
				name: "kept_record",
				step: "keep",
				match: func(lf *liveFixture, _ []fsCall, c fsCall) bool {
					return c.op == "remove" && c.paths[0] == lf.s.c.paths.Kept
				},
				path: func(lf *liveFixture) string { return lf.s.c.paths.Kept },
			},
			{
				name: "kept_record_sync",
				step: "keep",
				match: func(lf *liveFixture, prev []fsCall, c fsCall) bool {
					return c.op == "syncDir" && lastIs(prev, "remove", lf.s.c.paths.Kept)
				},
				path: func(lf *liveFixture) string { return lf.s.c.paths.Kept },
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
			t.Run(op+"_"+tc.name, func(t *testing.T) {
				var armed atomic.Bool
				var lf *liveFixture
				lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
					c.fs = &hookFS{fail: failOnce(errInjected, func(prev []fsCall, call fsCall) bool {
						return armed.Load() && tc.match(lf, prev, call)
					})}
				}})
				all := []string{partData, partSettings, partAccounts}
				lf.mustImport(t, sourceArchive(t, all...), all...)
				for _, part := range partOrder {
					put(t, lockName(preImportName(lf.paths.live(part))), "")
				}
				armed.Store(true)
				_, err := lf.decide(t.Context(), op)
				lf.wantUnfinishedOp(t, err, op, tc.step, errInjected, tc.path(lf))
				files := lf.restart(t)
				if b := files.Outcome().Blocked; b != nil {
					t.Fatalf("the next start blocked: %v", b)
				}
				lf.files = files
				lf.assertDecided(t)
			})
		}
	}
}

func TestKeptNeedsPerson(t *testing.T) {
	for _, tc := range []struct {
		name     string
		parts    []string
		unopened []string
		want     bool
	}{
		{name: "nothing_kept"},
		{name: "data_kept", parts: []string{partData}},
		{name: "settings_kept", parts: []string{partSettings}},
		{name: "accounts_kept", parts: []string{partData, partAccounts}, want: true},
		{name: "accounts_imported_into_absent_file", parts: []string{partData, partAccounts}, unopened: []string{partAccounts}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lf := importFixture(t, liveOptions{unopened: tc.unopened})
			if len(tc.parts) > 0 {
				lf.mustImport(t, sourceArchive(t, tc.parts...), tc.parts...)
			}
			if got := lf.s.keptNeedsPerson(); got != tc.want {
				t.Errorf("keptNeedsPerson() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestRevertDisconnectAfterCommitFinishes(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var ev events
	var armed atomic.Bool
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		rs := quietWith(c, &ev, "api", "feed")
		rs[0].hooks[quietAll] = func(context.Context) error {
			if armed.Load() {
				cancel()
			}
			return nil
		}
		rs[1].hooks[quietAll] = func(ctx context.Context) error { return ctx.Err() }
	}})
	before := lf.liveSums(t)
	lf.mustImport(t, sourceArchive(t, partData), partData)
	armed.Store(true)
	if _, err := lf.s.revert(ctx); err != nil {
		t.Fatalf("revert with the request gone after its commit = %v", err)
	}
	if ctx.Err() == nil {
		t.Fatal("the request's context was not cancelled")
	}
	if fileSum(t, lf.paths.Data) != before[partData] {
		t.Error("the product file is not the file before the import")
	}
	lf.assertDecided(t)
}
