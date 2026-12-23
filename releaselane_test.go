package bolttable_test

import (
	"go/ast"
	"go/build"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestAPIGolden looks for bbolt-qualified names in the host API.
// Keep that qualifier in the root package and exports out of
// build-constrained files.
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

func releaseLaneViolations(t *testing.T, files []sourceFile) []string {
	t.Helper()
	var out []string
	for _, f := range files {
		for _, spec := range f.ast.Imports {
			imp, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case f.dir == "" && imp == engine && spec.Name != nil && spec.Name.Name != "bbolt":
				out = append(out, f.path+" imports "+imp+" as "+spec.Name.Name+"; the core names it bbolt only")
			case within(imp, xsysUnix) && !linuxOnly(t, f):
				out = append(out, f.path+" imports "+imp+" in a file without the linux build constraint")
			}
		}
		if constrained(t, f) {
			for _, name := range exportedNames(f.ast) {
				out = append(out, f.path+" has a build constraint and declares "+name+"; only files every build selects export")
			}
		}
	}
	slices.Sort(out)
	return out
}

type sourceFile struct {
	path string // module-relative, with slashes for path.Base
	dir  string // empty for the root package's bbolt import check
	ast  *ast.File
}

func moduleFiles(t *testing.T) []sourceFile {
	t.Helper()
	fset := token.NewFileSet()
	var files []sourceFile
	err := filepath.WalkDir(".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == "." {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			// Keep fixtures, vendored code and nested modules out of the checks.
			// See go help packages for these directory name exclusions.
			if name == "testdata" || name == "vendor" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
				return filepath.SkipDir
			}
			if _, err := os.Stat(filepath.Join(p, "go.mod")); err == nil {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") ||
			strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
			return nil
		}
		f, err := parser.ParseFile(fset, p, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		rel := filepath.ToSlash(p)
		files = append(files, sourceFile{path: rel, dir: strings.TrimPrefix(path.Dir(rel), "."), ast: f})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// Use a GOOS and GOARCH with no matching suffixes so constrained can
// detect filename constraints independently of the host.
var anyBuild = build.Context{GOOS: "none", GOARCH: "none", Compiler: "gc"}

func constrained(t *testing.T, f sourceFile) bool {
	t.Helper()
	if len(buildLines(f.ast)) > 0 {
		return true
	}
	return !matchFile(t, anyBuild, f)
}

func buildLines(f *ast.File) []string {
	var lines []string
	for _, g := range f.Comments {
		if g.Pos() > f.Package {
			break
		}
		for _, c := range g.List {
			if constraint.IsGoBuild(c.Text) || constraint.IsPlusBuild(c.Text) {
				lines = append(lines, c.Text)
			}
		}
	}
	return lines
}

func matchFile(t *testing.T, ctx build.Context, f sourceFile) bool {
	t.Helper()
	dir, name := filepath.Split(filepath.FromSlash(f.path))
	selected, err := ctx.MatchFile(filepath.Join(".", dir), name)
	if err != nil {
		t.Fatal(err)
	}
	return selected
}

func linuxOnly(t *testing.T, f sourceFile) bool {
	t.Helper()
	// [build.Context.MatchFile] can match _linux against GOARCH, so
	// try "none" for _linux and the final suffix for _linux_<arch>.
	base := strings.TrimSuffix(path.Base(f.path), ".go")
	for _, arch := range []string{"none", base[strings.LastIndex(base, "_")+1:]} {
		if nameMatches(t, "linux", arch, f) && !nameMatches(t, "none", arch, f) {
			return true
		}
	}
	for _, line := range buildLines(f.ast) {
		expr, err := constraint.Parse(line)
		if err != nil {
			t.Fatalf("%s: %v", f.path, err)
		}
		if requiresLinux(expr) {
			return true
		}
	}
	return false
}

// Feed MatchFile only a package clause to isolate filename constraints
// from the file's build lines.
func nameMatches(t *testing.T, goos, goarch string, f sourceFile) bool {
	t.Helper()
	ctx := build.Context{
		GOOS: goos, GOARCH: goarch, Compiler: "gc",
		OpenFile: func(string) (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("package p\n")), nil },
	}
	return matchFile(t, ctx, f)
}

func requiresLinux(expr constraint.Expr) bool {
	switch e := expr.(type) {
	case *constraint.TagExpr:
		return e.Tag == "linux"
	case *constraint.AndExpr:
		return requiresLinux(e.X) || requiresLinux(e.Y)
	}
	return false
}

func exportedNames(f *ast.File) []string {
	var names []string
	for _, d := range f.Decls {
		switch d := d.(type) {
		case *ast.FuncDecl:
			if d.Name.IsExported() {
				names = append(names, d.Name.Name)
			}
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				switch s := spec.(type) {
				case *ast.TypeSpec:
					if s.Name.IsExported() {
						names = append(names, s.Name.Name)
					}
				case *ast.ValueSpec:
					for _, n := range s.Names {
						if n.IsExported() {
							names = append(names, n.Name)
						}
					}
				}
			}
		}
	}
	return names
}
