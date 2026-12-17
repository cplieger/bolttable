package bolttable_test

import (
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// keptLists are the module's lists of another package's sentinels that a
// projection keeps: the file and variable holding each, and the package
// whose every Err* variable it must hold.
var keptLists = []struct{ file, list, pkg string }{
	{"internal/pathfree/pathfree.go", "common", filesafe},
	{"internal/sealedfree/sealedfree.go", "sentinels", firstParty + "sealed/v2"},
}

// TestKeptSentinelsAreComplete holds each kept list to its package's source
// at the version go.mod selects, so a bump that adds a sentinel fails here
// until the list keeps it.
func TestKeptSentinelsAreComplete(t *testing.T) {
	for _, k := range keptLists {
		t.Run(k.list, func(t *testing.T) {
			dir, name, _ := strings.Cut(strings.TrimSpace(goCmd(t, []string{"GOWORK=off"}, "list", "-f", "{{.Dir}} {{.Name}}", k.pkg)), " ")
			listed := listedSentinels(t, k.file, k.list, k.pkg, name)
			for _, s := range declaredSentinels(t, dir) {
				if !slices.Contains(listed, s) {
					t.Errorf("%s: %s lacks %s.%s", k.file, k.list, name, s)
				}
			}
		})
	}
}

// listedSentinels are the names list, a package-level variable of file,
// selects from the package imported as pkg, whose own name is name.
func listedSentinels(t *testing.T, file, list, pkg, name string) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), filepath.FromSlash(file), nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	local := ""
	for _, imp := range f.Imports {
		if p, _ := strconv.Unquote(imp.Path.Value); p == pkg {
			local = name
			if imp.Name != nil {
				local = imp.Name.Name
			}
		}
	}
	for _, v := range packageVars(f) {
		if v.Names[0].Name != list || len(v.Values) != 1 {
			continue
		}
		lit, ok := v.Values[0].(*ast.CompositeLit)
		if !ok {
			t.Fatalf("%s: %s is no composite literal", file, list)
		}
		var names []string
		for _, e := range lit.Elts {
			if sel, ok := e.(*ast.SelectorExpr); ok {
				if x, ok := sel.X.(*ast.Ident); ok && x.Name == local {
					names = append(names, sel.Sel.Name)
				}
			}
		}
		return names
	}
	t.Fatalf("%s declares no variable %s", file, list)
	return nil
}

// declaredSentinels are the Err* package-level variables of the package in
// dir, read from the files this build selects.
func declaredSentinels(t *testing.T, dir string) []string {
	t.Helper()
	pkg, err := build.ImportDir(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, name := range pkg.GoFiles {
		f, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range packageVars(f) {
			for _, id := range v.Names {
				if strings.HasPrefix(id.Name, "Err") {
					names = append(names, id.Name)
				}
			}
		}
	}
	if len(names) == 0 {
		t.Fatalf("%s declares no Err* variable", dir)
	}
	return names
}

// packageVars are f's package-level variable specs.
func packageVars(f *ast.File) []*ast.ValueSpec {
	var specs []*ast.ValueSpec
	for _, d := range f.Decls {
		if gen, ok := d.(*ast.GenDecl); ok && gen.Tok == token.VAR {
			for _, s := range gen.Specs {
				specs = append(specs, s.(*ast.ValueSpec))
			}
		}
	}
	return specs
}
