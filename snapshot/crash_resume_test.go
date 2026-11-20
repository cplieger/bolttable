package snapshot

import (
	"path/filepath"
	"slices"
	"testing"
)

// resumeModes are the crash modes a resumed finish is stopped in.
var resumeModes = append(slices.Clone(crashModes), secondRenameOnly)

// setAsideUncovered puts the data part where a killed import left it just
// after its set-aside rename, which no directory sync covered: the marker,
// the old file as .pre-import and the staged file, under a crash double.
// unreadable replaces the marker by bytes that do not parse first.
func setAsideUncovered(t *testing.T, unreadable bool) (*stateFixture, *crashFS) {
	t.Helper()
	f := newStateFixture(t)
	f.afterMarker(t, []string{partData})
	if unreadable {
		put(t, f.resolved.Marker, "not a marker")
	}
	cfs := newCrashFS(t, f.dir, filepath.Dir(f.resolved.Data), filepath.Dir(f.resolved.Accounts))
	cfs.arm(t, -1)
	if err := cfs.renameFile(f.resolved.Data, preImportName(f.resolved.Data)); err != nil {
		t.Fatal(err)
	}
	return f, cfs
}

// wantDataFinished fails t unless the next start, resolving a blocked
// state, leaves the data part finished with its old file kept.
func wantDataFinished(t *testing.T, f *stateFixture) {
	t.Helper()
	files := recoverFixture(t, f.paths)
	if b := files.Outcome().Blocked; b != nil {
		if o, err := files.Resolve(); err != nil || o.Blocked != nil {
			t.Fatalf("the next start blocked as %v, and Resolve = %+v, %v", b, o, err)
		}
	}
	if got := f.state(t, partData); got != "new data/-/old data" {
		t.Errorf("the data files are %s, want the new file live and the old one kept", got)
	}
}

// resumeRun runs a finish over the crash double stopped at call at, -1 for
// never, and closes what it took, answering the fixture and the double.
type resumeRun func(t *testing.T, at int) (*stateFixture, *crashFS)

// resumeEveryPoint stops run at every call of an uninterrupted run and past
// the last, in every resume mode, then checks the next start finishes the
// data part with its old file kept.
func resumeEveryPoint(t *testing.T, run resumeRun) {
	t.Helper()
	_, cfs := run(t, -1)
	clean := cfs.log()
	if callIndex(clean, 0, "rename", isStaged) < 0 {
		t.Fatalf("the run renamed no staged file: %v", clean)
	}
	for i := range len(clean) + 1 {
		for _, mode := range resumeModes {
			t.Run(pointName(clean, i)+"_"+mode.name, func(t *testing.T) {
				t.Parallel()
				f, cfs := run(t, i)
				cfs.restart(t, mode)
				wantDataFinished(t, f)
			})
		}
	}
}

// TestCrashResumedSecondRename stops a finish that makes only the staged
// rename, over a set-aside rename it found and did not make: the old file
// survives as .pre-import whatever the crash keeps.
func TestCrashResumedSecondRename(t *testing.T) {
	t.Run("recover", func(t *testing.T) {
		resumeEveryPoint(t, func(t *testing.T, at int) (*stateFixture, *crashFS) {
			f, cfs := setAsideUncovered(t, false)
			cfs.stopAt(at)
			files, err := recoverFiles(&f.paths, cfs)
			if err != nil {
				t.Fatalf("Recover = %v", err)
			}
			if err := files.Close(); err != nil {
				t.Fatal(err)
			}
			return f, cfs
		})
	})
	t.Run("start_resolve", func(t *testing.T) {
		resumeEveryPoint(t, func(t *testing.T, at int) (*stateFixture, *crashFS) {
			f, cfs := setAsideUncovered(t, true)
			files, err := recoverFiles(&f.paths, cfs)
			if err != nil {
				t.Fatalf("Recover = %v", err)
			}
			if b := files.Outcome().Blocked; b == nil || b.State != stateMarkerUnreadable {
				t.Fatalf("Outcome().Blocked = %v, want %s", b, stateMarkerUnreadable)
			}
			cfs.stopAt(at)
			_, _ = files.Resolve()
			if err := files.Close(); err != nil {
				t.Fatal(err)
			}
			return f, cfs
		})
	})
	t.Run("live_resolve", func(t *testing.T) {
		src := newCrashSource(t, []string{partData})
		var clean []fsCall
		run := func(t *testing.T, at int) *crashRun {
			r := startCrash(t, src, crashOptions{at: -1, edit: func(c *engineConfig, cfs *crashFS) {
				c.fs = &uncoveredSetAside{crashFS: cfs, live: c.paths.Data}
			}})
			r.lf.wantUnfinished(t, r.err, stepSwap, errInjected, r.lf.paths.Data)
			r.cfs.stopAt(at)
			_, _ = r.lf.s.resolve(t.Context())
			return r
		}
		clean = run(t, -1).cfs.log()
		if callIndex(clean, 0, "rename", isStaged) < 0 {
			t.Fatalf("resolve renamed no staged file: %v", clean)
		}
		for i := range len(clean) + 1 {
			for _, mode := range resumeModes {
				t.Run(pointName(clean, i)+"_"+mode.name, func(t *testing.T) {
					t.Parallel()
					r := run(t, i)
					st := r.restart(t, mode)
					r.checkRecovered(t, st, r.recoverRun(t))
				})
			}
		}
	})
}

// uncoveredSetAside is a crash double whose first directory sync after the
// set-aside rename of live fails, leaving that rename uncovered.
type uncoveredSetAside struct {
	*crashFS
	live            string
	renamed, failed bool
}

func (u *uncoveredSetAside) rename(from, to string) error {
	err := u.crashFS.rename(from, to)
	if err == nil && from == u.live {
		u.renamed = true
	}
	return err
}

func (u *uncoveredSetAside) syncDir(dir string) error {
	if u.renamed && !u.failed {
		u.failed = true
		return errInjected
	}
	return u.crashFS.syncDir(dir)
}
