package snapshot

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/cplieger/bolttable"
)

// restoreSource restores part from an archive of it, its live file absent
// before the restore when absent.
func restoreSource(t *testing.T, part string, absent bool) *crashSource {
	t.Helper()
	src := &crashSource{name: "restore_" + part, kind: kindRestore, archive: sourceArchive(t, part), parts: []string{part}}
	src.entries = archiveEntries(t, src.archive)
	if absent {
		src.name += "_into_absent"
		src.absent = []string{part}
	}
	src.run = func(ctx context.Context, lf *liveFixture) error {
		_, err := lf.restoreArchive(ctx, src.archive, part, false, false)
		return err
	}
	return src
}

// copySource restores part from an upgrade copy the fixture holds. Its new
// file is the bytes the run staged until the reopen writes into it, after
// which it is the copy's content.
func copySource(t *testing.T, part string) *crashSource {
	t.Helper()
	upgradeCopy := func(t *testing.T, path string) {
		if part == partAccounts {
			accountsFile(t, path, "copy-row")
			return
		}
		db, err := bolttable.Open(path, schemaOf(part), bolttable.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	sample := filepath.Join(t.TempDir(), "copy.db")
	upgradeCopy(t, sample)
	return &crashSource{
		name: "restore_" + part + "_from_copy", kind: kindRestore, parts: []string{part}, written: true,
		fresh: map[string]map[string]string{part: walkFile(t, sample)},
		edit:  func(t *testing.T, c *engineConfig) { upgradeCopy(t, c.paths.live(part)+".v1") },
		run: func(ctx context.Context, lf *liveFixture) error {
			_, err := lf.restoreCopy(ctx, part)
			return err
		},
	}
}

// resetItemKey is the product row a crash test's reset writes.
const resetItemKey = 9090

// writeResetItem is a data part's reset writing one product row.
func writeResetItem(ctx context.Context, db *bolttable.DB) error {
	return db.Update(ctx, func(tx *bolttable.Tx) error {
		return productItems.Put(tx, resetItemKey, &item{Name: "reset"})
	})
}

// resetSource resets part, through reset when it is not nil.
func resetSource(t *testing.T, part string, reset func(context.Context, *bolttable.DB) error) *crashSource {
	t.Helper()
	src := &crashSource{name: "reset_" + part, kind: kindReset, parts: []string{part}}
	fresh := emptyFile(t, schemaOf(part))
	if reset != nil {
		src.name += "_through_its_reset"
		src.edit = func(_ *testing.T, c *engineConfig) { c.part(part).reset = reset }
		path := filepath.Join(t.TempDir(), "reset.db")
		db, err := bolttable.Open(path, schemaOf(part), bolttable.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if err := reset(t.Context(), db); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		fresh = walkFile(t, path)
	}
	src.fresh = map[string]map[string]string{part: fresh}
	src.run = func(ctx context.Context, lf *liveFixture) error {
		_, err := lf.s.reset(ctx, part)
		return err
	}
	return src
}

// crashEveryPoint stops src's replace at every call of an uninterrupted
// run and past the last, in every mode, checking what is on disk at
// restart against the state table's row for that point, then Recover.
func crashEveryPoint(t *testing.T, src *crashSource) {
	t.Helper()
	clean := cleanLog(t, src)
	probe := importFixture(t, liveOptions{})
	points := crashPoints(t, clean, &probe.s.c.paths, probe.dir)
	for i := range len(clean) + 1 {
		spec := rowSpecs[points[i]]
		for _, mode := range crashModes {
			t.Run(pointName(clean, i)+"_"+mode.name, func(t *testing.T) {
				t.Parallel()
				crashAt(t, src, clean, i, mode, &spec)
			})
		}
	}
}

func TestCrashDuringRestoreOrReset(t *testing.T) {
	sources := []*crashSource{
		restoreSource(t, partData, false),
		restoreSource(t, partAccounts, false),
		copySource(t, partSettings),
		copySource(t, partAccounts),
		resetSource(t, partData, nil),
		resetSource(t, partData, writeResetItem),
		resetSource(t, partAccounts, nil),
	}
	for _, src := range sources {
		t.Run(src.name, func(t *testing.T) { crashEveryPoint(t, src) })
	}
	for _, mode := range crashModes {
		t.Run("stop_in_the_reset_"+mode.name, func(t *testing.T) {
			t.Parallel()
			src := resetSource(t, partData, nil)
			r := startCrash(t, src, crashOptions{at: -1, edit: func(c *engineConfig, cfs *crashFS) {
				c.data.reset = func(context.Context, *bolttable.DB) error {
					cfs.stop()
					return errCrash
				}
			}})
			if !errors.Is(r.err, errCrash) {
				t.Fatalf("the reset answered %v, want the crash", r.err)
			}
			st := r.restart(t, mode)
			spec := rowSpecs[rowMidStaging]
			r.checkRestart(t, st, &spec)
			r.checkRecovered(t, st, r.recoverRun(t))
		})
	}
}

func TestCrashRestoreIntoAbsentLive(t *testing.T) {
	for _, part := range []string{partData, partSettings} {
		src := restoreSource(t, part, true)
		t.Run(src.name, func(t *testing.T) { crashEveryPoint(t, src) })
	}
}
