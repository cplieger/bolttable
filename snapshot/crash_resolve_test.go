package snapshot

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestCrashDuringResolve(t *testing.T) {
	all := []string{partAccounts, partSettings, partData}
	cases := map[string]struct {
		setup func(t *testing.T, f *stateFixture)
		state string
		// after is each part's files once resolved, kept the parts the kept
		// record names.
		after map[string]string
		kept  []string
	}{
		"an unreadable marker": {
			setup: func(t *testing.T, f *stateFixture) {
				f.afterMarker(t, all)
				put(t, f.resolved.Marker, "not a marker")
			},
			state: stateMarkerUnreadable,
			after: map[string]string{
				partAccounts: "new accounts/-/old accounts",
				partSettings: "new settings/-/old settings",
				partData:     "new data/-/old data",
			},
			kept: all,
		},
		"a mismatched marker": {
			setup: func(t *testing.T, f *stateFixture) {
				f.afterMarker(t, []string{partSettings, partData})
				if err := os.Remove(stagedName(f.resolved.Data)); err != nil {
					t.Fatal(err)
				}
			},
			state: stateMarkerMismatch,
			after: map[string]string{
				partAccounts: "-/-/-",
				partSettings: "new settings/-/old settings",
				partData:     "old data/-/-",
			},
			kept: []string{partSettings},
		},
		"a stray kept file": {
			setup: func(t *testing.T, f *stateFixture) {
				for _, part := range []string{partAccounts, partData} {
					put(t, f.resolved.live(part), "live "+part)
					put(t, preImportName(f.resolved.live(part)), "old "+part)
				}
			},
			state: stateStrayPreImport,
			after: map[string]string{
				partAccounts: "live accounts/-/old accounts",
				partSettings: "-/-/-",
				partData:     "live data/-/old data",
			},
			kept: []string{partAccounts, partData},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			start := func(t *testing.T, at int) (*stateFixture, *crashFS) {
				f := newStateFixture(t)
				c.setup(t, f)
				cfs := newCrashFS(t, f.dir, filepath.Dir(f.resolved.Data), filepath.Dir(f.resolved.Accounts))
				files, err := recoverFiles(&f.paths, cfs)
				if err != nil {
					t.Fatalf("Recover = %v", err)
				}
				if b := files.Outcome().Blocked; b == nil || b.State != c.state {
					t.Fatalf("Outcome().Blocked = %v, want %s", b, c.state)
				}
				cfs.arm(t, at)
				if _, err := files.Resolve(); err != nil {
					t.Fatalf("Resolve = %v", err)
				}
				if err := files.Close(); err != nil {
					t.Fatal(err)
				}
				return f, cfs
			}
			_, clean := start(t, -1)
			log := clean.log()
			if len(log) == 0 {
				t.Fatalf("Resolve of %s made no call", name)
			}
			for i := range len(log) + 1 {
				for _, mode := range crashModes {
					t.Run(pointName(log, i)+"_"+mode.name, func(t *testing.T) {
						t.Parallel()
						f, cfs := start(t, i)
						cfs.restart(t, mode)
						files := recoverFixture(t, f.paths)
						if b := files.Outcome().Blocked; b != nil {
							if b.State != c.state {
								t.Fatalf("the next start blocked as %v, want %s or nothing", b, c.state)
							}
							if o, err := files.Resolve(); err != nil || o.Blocked != nil {
								t.Fatalf("the next Resolve = %+v, %v", o, err)
							}
						}
						for _, part := range partOrder {
							if got := f.state(t, part); got != c.after[part] {
								t.Errorf("the %s files are %s, want %s", part, got, c.after[part])
							}
						}
						if b := readIfPresent(t, f.resolved.Marker); b != nil {
							t.Errorf("the marker is left: %s", b)
						}
						k, ok := files.Kept()
						if !ok || !slices.Equal(k.Parts, c.kept) || k.Op != kindResolve {
							t.Errorf("Kept() = %+v, %v; want a resolve's naming %q", k, ok, c.kept)
						}
						if i == len(log) {
							if o := files.Outcome(); o.Op != "" {
								t.Errorf("the start after a finished Resolve reports %+v, want nothing left to do", o)
							}
						}
					})
				}
			}
		})
	}
}
