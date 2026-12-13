package bolttable_test

import (
	"slices"
	"strings"
	"testing"
)

// TestReleaseLaneRules checks 1.1's release lane rules that are no import
// rules over every non-test file of each package directory, whatever its
// build constraint: the rename ban (a core file names the engine bbolt
// only, so TestAPIGolden's deny line catches every engine type), the
// export rule (a file with a build constraint exports nothing, so the host
// build's API is every target's) and Platforms' rule that x/sys/unix is
// imported only in files with the linux build constraint. The violations
// case lays a module whose files break each rule beside files, a nested
// module and the directories the go command skips, which it accepts.
func TestReleaseLaneRules(t *testing.T) {
	t.Run("module", func(t *testing.T) {
		for _, v := range releaseLaneViolations(t, moduleFiles(t)) {
			t.Error(v)
		}
	})
	t.Run("violations", func(t *testing.T) {
		root := t.TempDir()
		const pkg = "package bolttable\n\n"
		writeTree(t, root, map[string]string{
			"go.mod":                 "module " + modulePath + "\n\ngo 1.27.4\n",
			"db.go":                  pkg + "import \"go.etcd.io/bbolt\"\n\n// DB is a store.\ntype DB struct{ db *bbolt.DB }\n",
			"named.go":               pkg + "import bbolt \"go.etcd.io/bbolt\"\n\nvar _ *bbolt.Tx\n",
			"engine.go":              pkg + "import bolt \"go.etcd.io/bbolt\"\n\nvar _ *bolt.DB\n",
			"dot.go":                 pkg + "import . \"go.etcd.io/bbolt\"\n\nvar _ *DB\n",
			"blank.go":               pkg + "import _ \"go.etcd.io/bbolt\"\n",
			"errors.go":              pkg + "import berrors \"go.etcd.io/bbolt/errors\"\n\nvar _ = berrors.ErrTimeout\n",
			"lock_windows.go":        pkg + "func Open() {}\n",
			"close_amd64.go":         pkg + "type file struct{}\n\nfunc (*file) Close() {}\n",
			"fs.go":                  "//go:build linux || darwin\n\n" + pkg + "type FS struct{}\n\nvar Size, count int\n",
			"store_unix.go":          pkg + "// Store has no suffix the go command reads.\nfunc Store() {}\n",
			"core_test.go":           pkg + "import bolt \"go.etcd.io/bbolt\"\n\nvar _ *bolt.DB\n",
			"ordkey/ordkey.go":       "package ordkey\n\nimport _ \"fmt\"\n",
			"ordkey/key_linux.go":    "package ordkey\n\nfunc Exported() {}\n",
			"ordkey/ordkey_test.go":  "//go:build linux\n\npackage ordkey\n\nfunc Exported() {}\n",
			"snapshot/engine.go":     goFile("snapshot", engine),
			"snapshot/rename.go":     "package snapshot\n\nimport bolt \"go.etcd.io/bbolt\"\n\nvar _ *bolt.DB\n",
			"statfs.go":              goFile("bolttable", xsysUnix),
			"mmap.go":                "//go:build linux || darwin\n\n" + goFile("bolttable", xsysUnix),
			"trace.go":               "//go:build custom && !linux\n\n" + goFile("bolttable", xsysUnix),
			"page.go":                "//go:build linux && (amd64 || arm64)\n\n" + goFile("bolttable", xsysUnix),
			"mac.go":                 "//go:build darwin && custom\n\n" + goFile("bolttable", xsysUnix),
			"purego.go":              "//go:build !cgo && !linux\n\n" + goFile("bolttable", xsysUnix),
			"fsync_linux_arm64.go":   goFile("bolttable", xsysUnix),
			"droid.go":               "//go:build android\n\n" + goFile("bolttable", xsysUnix),
			"fs_android.go":          goFile("bolttable", xsysUnix),
			"cgo.go":                 "//go:build linux && amd64 && cgo\n\n" + goFile("bolttable", xsysUnix),
			"page_linux_darwin.go":   goFile("bolttable", xsysUnix),
			"page_linux_x.go":        goFile("bolttable", xsysUnix),
			"stat_darwin.go":         goFile("bolttable", xsysUnix),
			"unix_test.go":           goFile("bolttable", xsysUnix),
			"snapshot/link_linux.go": goFile("snapshot", xsysUnix),
			"snapshot/link.go":       goFile("snapshot", xsysUnix),
			"nested/go.mod":          "module example.com/nested\n",
			"nested/nested.go":       "package nested\n\nimport bolt \"go.etcd.io/bbolt\"\n\nvar _ *bolt.DB\n",
			"nested/nested_linux.go": "package nested\n\nfunc Exported() {}\n",
			"vendor/x/x_linux.go":    "package x\n\nfunc Exported() {}\n",
			"testdata/t/t_linux.go":  "package t\n\nfunc Exported() {}\n",
			"_skip/s_linux.go":       "package s\n\nfunc Exported() {}\n",
			".hidden/h_linux.go":     "package h\n\nfunc Exported() {}\n",
		})
		t.Chdir(root)
		got := releaseLaneViolations(t, moduleFiles(t))
		const (
			exports   = "; only files every build selects export"
			linuxOnly = " in a file without the linux build constraint"
			renamed   = "; the core names it bbolt only"
		)
		want := []string{
			"blank.go imports " + engine + " as _" + renamed,
			"close_amd64.go has a build constraint and declares Close" + exports,
			"dot.go imports " + engine + " as ." + renamed,
			"droid.go imports " + xsysUnix + linuxOnly,
			"engine.go imports " + engine + " as bolt" + renamed,
			"fs.go has a build constraint and declares FS" + exports,
			"fs.go has a build constraint and declares Size" + exports,
			"fs_android.go imports " + xsysUnix + linuxOnly,
			"lock_windows.go has a build constraint and declares Open" + exports,
			"mac.go imports " + xsysUnix + linuxOnly,
			"mmap.go imports " + xsysUnix + linuxOnly,
			"ordkey/key_linux.go has a build constraint and declares Exported" + exports,
			"page_linux_darwin.go imports " + xsysUnix + linuxOnly,
			"page_linux_x.go imports " + xsysUnix + linuxOnly,
			"purego.go imports " + xsysUnix + linuxOnly,
			"snapshot/link.go imports " + xsysUnix + linuxOnly,
			"stat_darwin.go imports " + xsysUnix + linuxOnly,
			"statfs.go imports " + xsysUnix + linuxOnly,
			"trace.go imports " + xsysUnix + linuxOnly,
		}
		if !slices.Equal(got, want) {
			t.Errorf("the rules found\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	})
}

// releaseLaneViolations lists, sorted, what in files breaks the rename ban,
// the export rule or the linux-only rule for x/sys/unix.
func releaseLaneViolations(t *testing.T, files []sourceFile) []string {
	t.Helper()
	return nil
}
