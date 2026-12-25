package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// installPhases are the phases of a storecmd install's copy and rename,
// in the table's order, after the new store's.
var installPhases = []string{"copies", "replace"}

// runInstall runs the new store's and the install's phases in a fresh
// directory, as the workload does without -sync.
func runInstall(t *testing.T) image {
	t.Helper()
	var out bytes.Buffer
	w := &workload{out: &out, dir: t.TempDir()}
	for _, name := range append(slices.Clone(newStorePhases), installPhases...) {
		if err := phaseNamed(t, name).run(w); err != nil {
			t.Fatalf("phase %s: %v", name, err)
		}
	}
	return image{dir: w.dir, marks: strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")}
}

func checkInstall(t *testing.T, img image) map[string]error {
	t.Helper()
	errs := map[string]error{}
	for _, name := range installPhases {
		if err := phaseNamed(t, name).oracle.check(img); err != nil {
			errs[name] = err
		}
	}
	return errs
}

func TestInstallPhasesMarkTheirPublications(t *testing.T) {
	img := runInstall(t)
	got := img.marks[slices.Index(img.marks, "open-2")+1:]
	if len(got) != 4 || got[0] != "file copy start" || got[1] != markCopyOK ||
		!strings.HasPrefix(got[2], markReplaceStart+" ") || got[3] != markReplaceOK {
		t.Errorf("the install's marks %q, want the copy's start and ok, then the replace's start with its inode and ok", got)
	}
	if errs := checkInstall(t, img); len(errs) != 0 {
		t.Errorf("the run's own image fails: %v", errs)
	}
	if errs := checkNewStore(t, img); len(errs) != 0 {
		t.Errorf("the new store's oracles fail over the install's image: %v", errs)
	}
}

func TestInstallOraclesRefuseLostState(t *testing.T) {
	copyPath := func(img image) string {
		return filepath.Join(privateDirOf(img.dir), "copies", "old-1-"+installGeneration)
	}
	before := func(img image, mark string) image {
		img.marks = img.marks[:slices.IndexFunc(img.marks, func(m string) bool { return strings.HasPrefix(m, mark) })]
		return img
	}
	for _, c := range []struct {
		name  string
		edit  func(t *testing.T, img image) image
		fails string // the phase whose oracle refuses, or "" for none
	}{
		{"the copy lost after its mark", func(t *testing.T, img image) image {
			removeAll(t, copyPath(img))
			return img
		}, "copies"},
		{"no copy before its mark", func(t *testing.T, img image) image {
			removeAll(t, copyPath(img))
			return before(img, markCopyOK)
		}, ""},
		{"a half-written copy", func(t *testing.T, img image) image {
			if err := os.Truncate(copyPath(img), 4096); err != nil {
				t.Fatal(err)
			}
			return before(img, markCopyOK)
		}, "copies"},
		{"the old file at the path after the replace's mark", func(t *testing.T, img image) image {
			restoreOldFile(t, img)
			return img
		}, "replace"},
		{"the old file at the path before the replace's mark", func(t *testing.T, img image) image {
			restoreOldFile(t, img)
			return before(img, markReplaceOK)
		}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			errs := checkInstall(t, c.edit(t, runInstall(t)))
			for _, name := range installPhases {
				if _, failed := errs[name]; failed != (name == c.fails) {
					t.Errorf("phase %s's oracle answered %v", name, errs[name])
				}
			}
		})
	}
}

// restoreOldFile renames a whole store with a fresh inode, the copy's
// bytes, over the data path, as a crash that lost the install's rename
// leaves the old file there.
func restoreOldFile(t *testing.T, img image) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(privateDirOf(img.dir), "copies", "old-1-"+installGeneration))
	if err != nil {
		t.Fatal(err)
	}
	tmp := storePath(img.dir) + ".old"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, storePath(img.dir)); err != nil {
		t.Fatal(err)
	}
}
