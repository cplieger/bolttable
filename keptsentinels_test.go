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

var keptLists = []struct{ file, list, pkg string }{
	{"internal/pathfree/pathfree.go", "common", filesafe},
	{"internal/sealedfree/sealedfree.go", "sentinels", firstParty + "sealed/v2"},
}

// TestKeptSentinelsAreComplete fails when a dependency bump adds a sentinel
// a kept list lacks. A sentinel its package marks Deprecated is never
// returned, so no list keeps it.
func TestKeptSentinelsAreComplete(t *testing.T) {
	for _, k := range keptLists {
		t.Run(k.list, func(t *testing.T) {
			name, dir, _ := strings.Cut(strings.TrimSpace(goCmd(t, []string{"GOWORK=off"}, "list", "-f", "{{.Name}} {{.Dir}}", k.pkg)), " ")
			listed := listedSentinels(t, k.file, k.list, k.pkg, name)
			for _, s := range declaredSentinels(t, dir) {
				if !slices.Contains(listed, s) {
					t.Errorf("%s: %s lacks %s.%s", k.file, k.list, name, s)
				}
			}
		})
	}
}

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

func declaredSentinels(t *testing.T, dir string) []string {
	t.Helper()
	pkg, err := build.ImportDir(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, name := range slices.Concat(pkg.GoFiles, pkg.CgoFiles) {
		f, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, name), nil, parser.SkipObjectResolution|parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range packageVars(f) {
			if deprecated(v.Doc) {
				continue
			}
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

func packageVars(f *ast.File) []*ast.ValueSpec {
	var specs []*ast.ValueSpec
	for _, d := range f.Decls {
		if gen, ok := d.(*ast.GenDecl); ok && gen.Tok == token.VAR {
			for _, s := range gen.Specs {
				vs := s.(*ast.ValueSpec)
				if vs.Doc == nil && !gen.Lparen.IsValid() {
					vs.Doc = gen.Doc // an unparenthesized var keeps its doc on the declaration
				}
				specs = append(specs, vs)
			}
		}
	}
	return specs
}

// deprecated reports whether doc holds a "Deprecated:" paragraph.
func deprecated(doc *ast.CommentGroup) bool {
	return doc != nil && slices.ContainsFunc(strings.Split(doc.Text(), "\n\n"), func(p string) bool { return strings.HasPrefix(p, "Deprecated:") })
}
