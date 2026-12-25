package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// newStorePhases are the phases of a new store, in the table's order.
var newStorePhases = []string{"directory-create", "new-store", "publish"}

func phaseNamed(t *testing.T, name string) *phase {
	t.Helper()
	for _, p := range phaseTable {
		if p.name == name {
			if p.run == nil || p.oracle == nil {
				t.Fatalf("phase %s is not built", name)
			}
			return p
		}
	}
	t.Fatalf("no phase %s", name)
	return nil
}

// runNewStore runs the new store's phases in a fresh directory, as the
// workload does without -sync, and answers the image they leave with
// every mark they wrote.
func runNewStore(t *testing.T) image {
	t.Helper()
	var out bytes.Buffer
	w := &workload{out: &out, dir: t.TempDir()}
	for _, name := range newStorePhases {
		if err := phaseNamed(t, name).run(w); err != nil {
			t.Fatalf("phase %s: %v", name, err)
		}
	}
	return image{dir: w.dir, marks: strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")}
}

// checkNewStore runs the new store's oracles over img.
func checkNewStore(t *testing.T, img image) map[string]error {
	t.Helper()
	errs := map[string]error{}
	for _, name := range newStorePhases {
		if err := phaseNamed(t, name).oracle.check(img); err != nil {
			errs[name] = err
		}
	}
	return errs
}

func TestNewStorePhasesMarkTheirPublications(t *testing.T) {
	img := runNewStore(t)
	want := []string{"file mkdir start", "file mkdir ok", "file create start", "open-1", "file create ok", "open-2"}
	if !slices.Equal(img.marks, want) {
		t.Errorf("marks %q, want %q", img.marks, want)
	}
	if errs := checkNewStore(t, img); len(errs) != 0 {
		t.Errorf("the run's own image fails: %v", errs)
	}
}

func TestNewStoreOraclesRefuseLostState(t *testing.T) {
	before := func(img image, mark string) image {
		img.marks = img.marks[:slices.Index(img.marks, mark)]
		return img
	}
	for _, c := range []struct {
		name  string
		edit  func(t *testing.T, img image) image
		fails string // the phase whose oracle refuses, or "" for none
	}{
		{"the private directory lost after its mark", func(t *testing.T, img image) image {
			removeAll(t, filepath.Join(img.dir, ".crash.db.bolttable"))
			removeAll(t, filepath.Join(img.dir, "crash.db"))
			return before(img, "file create start")
		}, "directory-create"},
		{"no private directory before its mark", func(t *testing.T, img image) image {
			removeAll(t, filepath.Join(img.dir, ".crash.db.bolttable"))
			removeAll(t, filepath.Join(img.dir, "crash.db"))
			return before(img, "file mkdir ok")
		}, ""},
		{"work/ lost after the mark", func(t *testing.T, img image) image {
			removeAll(t, filepath.Join(img.dir, ".crash.db.bolttable", "work"))
			return img
		}, "directory-create"},
		{"the data name lost after its mark", func(t *testing.T, img image) image {
			removeAll(t, filepath.Join(img.dir, "crash.db"))
			return img
		}, "publish"},
		{"no data name before its mark", func(t *testing.T, img image) image {
			removeAll(t, filepath.Join(img.dir, "crash.db"))
			return before(img, "file create ok")
		}, ""},
		{"a half-initialised data file", func(t *testing.T, img image) image {
			if err := os.Truncate(filepath.Join(img.dir, "crash.db"), 0); err != nil {
				t.Fatal(err)
			}
			return before(img, "file create ok")
		}, "new-store"},
		{"an install mark at the private directory's top", func(t *testing.T, img image) image {
			if err := os.WriteFile(filepath.Join(img.dir, ".crash.db.bolttable", "install.mark"), []byte("record"), 0o600); err != nil {
				t.Fatal(err)
			}
			return img
		}, ""},
		{"another name at the private directory's top", func(t *testing.T, img image) image {
			if err := os.WriteFile(filepath.Join(img.dir, ".crash.db.bolttable", "notes"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			return img
		}, "publish"},
	} {
		t.Run(c.name, func(t *testing.T) {
			errs := checkNewStore(t, c.edit(t, runNewStore(t)))
			for _, name := range newStorePhases {
				if _, failed := errs[name]; failed != (name == c.fails) {
					t.Errorf("phase %s's oracle answered %v", name, errs[name])
				}
			}
		})
	}
}

func removeAll(t *testing.T, path string) {
	t.Helper()
	if err := os.RemoveAll(path); err != nil {
		t.Fatal(err)
	}
}
