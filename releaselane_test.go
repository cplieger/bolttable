package bolttable_test

import (
	"go/ast"
	"go/build"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestReleaseLaneRules checks the release lane rules that are no import rules,
// over every non-test file of each package directory whatever its build
// constraint: a core file names the engine bbolt only, so TestAPIGolden's deny
// line catches every engine type; and a file with a build constraint exports
// nothing, so the API golden one host writes holds for every architecture.
// The violations case lays a module breaking each rule beside files, a nested
// module and skipped directories, which it accepts.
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
			"close_amd64.go":         pkg + "type file struct{}\n\nfunc (*file) Close() {}\n",
			"fs.go":                  "//go:build linux\n\n" + pkg + "type FS struct{}\n\nvar Size, count int\n",
			"store_unix.go":          pkg + "// Store has no suffix the go command reads.\nfunc Store() {}\n",
			"core_test.go":           pkg + "import bolt \"go.etcd.io/bbolt\"\n\nvar _ *bolt.DB\n",
			"ordkey/ordkey.go":       "package ordkey\n\nimport _ \"fmt\"\n",
			"ordkey/key_linux.go":    "package ordkey\n\nfunc Exported() {}\n",
			"ordkey/ordkey_test.go":  "//go:build linux\n\npackage ordkey\n\nfunc Exported() {}\n",
			"snapshot/engine.go":     goFile("snapshot", engine),
			"snapshot/rename.go":     "package snapshot\n\nimport bolt \"go.etcd.io/bbolt\"\n\nvar _ *bolt.DB\n",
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
			exports = "; only files with no build constraint export"
			renamed = "; the core names it bbolt only"
		)
		want := []string{
			"blank.go imports " + engine + " as _" + renamed,
			"close_amd64.go has a build constraint and declares Close" + exports,
			"dot.go imports " + engine + " as ." + renamed,
			"engine.go imports " + engine + " as bolt" + renamed,
			"fs.go has a build constraint and declares FS" + exports,
			"fs.go has a build constraint and declares Size" + exports,
			"ordkey/key_linux.go has a build constraint and declares Exported" + exports,
		}
		if !slices.Equal(got, want) {
			t.Errorf("the rules found\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	})
}

// releaseLaneViolations lists, sorted, what in files breaks the rename ban
// or the export rule.
func releaseLaneViolations(t *testing.T, files []sourceFile) []string {
	t.Helper()
	var out []string
	for _, f := range files {
		for _, spec := range f.ast.Imports {
			imp, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			if f.dir == "" && imp == engine && spec.Name != nil && spec.Name.Name != "bbolt" {
				out = append(out, f.path+" imports "+imp+" as "+spec.Name.Name+"; the core names it bbolt only")
			}
		}
		if constrained(t, f) {
			for _, name := range exportedNames(f.ast) {
				out = append(out, f.path+" has a build constraint and declares "+name+"; only files with no build constraint export")
			}
		}
	}
	slices.Sort(out)
	return out
}

// sourceFile is a non-test Go file of the module.
type sourceFile struct {
	path string // slash-separated, relative to the module root
	dir  string // the package's path inside the module, "" for the core
	ast  *ast.File
}

// moduleFiles parses every non-test Go file of the module's packages,
// whatever its build constraints.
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
			// The go command builds no package in these, and a directory
			// with its own go.mod is another module.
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

// anyBuild is a build for no system and no architecture, which selects a
// file whatever its name unless the name carries a system or architecture
// suffix.
var anyBuild = build.Context{GOOS: "none", GOARCH: "none", Compiler: "gc"}

// constrained reports whether f has a build constraint: a build line, or a
// file name suffix naming a system or an architecture.
func constrained(t *testing.T, f sourceFile) bool {
	t.Helper()
	if len(buildLines(f.ast)) > 0 {
		return true
	}
	return !matchFile(t, anyBuild, f)
}

// buildLines answers f's build constraint lines.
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

// exportedNames lists the exported names f declares, methods included.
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
