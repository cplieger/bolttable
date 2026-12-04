package bolttable_test

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/build"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const (
	modulePath = "github.com/cplieger/bolttable/v2"
	firstParty = "github.com/cplieger/go/"
	filesafe   = firstParty + "filesafe"
	apiGolden  = "testdata/api.golden"
	// noSyncSetter is internal/seam's setter that turns engine syncs off,
	// which only the crash workload's red run may call.
	noSyncSetter = "SetNoSync"
)

// platforms are the six supported systems and windows, which builds with
// every store call refused; the import rules hold on each.
var platforms = []string{"linux", "darwin", "dragonfly", "freebsd", "netbsd", "openbsd", "windows"}

func mod(p string) string { return modulePath + "/" + p }

// allowedImports holds, per package of the module by its path inside the
// module ("" is the core), every non-standard package its non-test files may
// import. A package missing from it fails TestImportGraph, so a new package
// or edge is added here on purpose.
var allowedImports = map[string][]string{
	"": {
		"go.etcd.io/bbolt", "go.etcd.io/bbolt/errors", "golang.org/x/sys/unix", filesafe,
		mod("ordkey"), mod("internal/seam"), mod("internal/describe"),
	},
	"ordkey":        nil,
	"bolttabletest": {modulePath, mod("ordkey"), mod("internal/seam"), mod("internal/describe")},
	"changefeed": {
		modulePath, firstParty + "sse/v2", firstParty + "sse/v2/feedwire",
		firstParty + "httpwire", firstParty + "httpserver/v2",
	},
	"changefeed/changefeedtest": {
		mod("changefeed"), mod("bolttabletest"), mod("changefeed/internal/feedseam"),
		firstParty + "httpwire", firstParty + "httpwire/httpwiretest",
	},
	"changefeed/internal/feedseam": nil,
	"settingstore": {
		modulePath, mod("changefeed"), firstParty + "httpwire",
		firstParty + "sealed", firstParty + "masked",
	},
	"settingstore/internal/wirefixture": {mod("settingstore"), firstParty + "wiregen/v3"},
	"snapshot": {
		modulePath, filesafe, firstParty + "httpwire",
		firstParty + "httpserver/v2", firstParty + "sealed",
	},
	"snapshot/snapshottest": {mod("snapshot"), modulePath, firstParty + "sealed"},
	"attention": {
		modulePath, mod("changefeed"), firstParty + "measure/v2",
		firstParty + "textsafe", firstParty + "httpwire",
	},
	"attention/attentiontest": {mod("attention")},
	"jobstore":                {modulePath, firstParty + "scheduler/v2"},
	"ceiling":                 {modulePath, firstParty + "measure/v2", firstParty + "httpwire"},
	"rollup":                  {modulePath, mod("ordkey")},
	"cmd/bolttable":           {modulePath},
	"internal/crashload":      {modulePath, mod("bolttabletest"), mod("internal/seam")},
	"internal/seam":           nil,
	"internal/describe":       nil,
}

// coreLinks are the only packages of the module a program importing just
// the core links.
var coreLinks = []string{mod("ordkey"), mod("internal/seam"), mod("internal/describe")}

func TestImportGraph(t *testing.T) {
	for _, goos := range platforms {
		for pkg, imports := range modulePackageImports(t, goos) {
			rel, ok := moduleRel(pkg)
			if !ok {
				t.Errorf("GOOS=%s: package %s is outside module %s", goos, pkg, modulePath)
				continue
			}
			allowed, listed := allowedImports[rel]
			if !listed {
				t.Errorf("GOOS=%s: package %s has no row in allowedImports", goos, pkg)
				continue
			}
			for _, imp := range imports {
				if !standard(imp) && !slices.Contains(allowed, imp) {
					t.Errorf("GOOS=%s: %s imports %s, which its row does not allow", goos, pkg, imp)
				}
			}
		}
		for dep := range strings.FieldsSeq(goCmd(t, goos, "list", "-deps", "-f", "{{.ImportPath}}", ".")) {
			if reason := forbiddenCoreLink(dep); reason != "" {
				t.Errorf("GOOS=%s: the core links %s: %s", goos, dep, reason)
			}
		}
	}
	checkNoSyncSetterNames(t)
}

func forbiddenCoreLink(dep string) string {
	switch rel, in := moduleRel(dep); {
	case in && rel != "" && !slices.Contains(coreLinks, dep):
		return "a program importing the core would link this package of the module"
	case strings.HasPrefix(dep, firstParty) && dep != filesafe && !strings.HasPrefix(dep, filesafe+"/"):
		return "filesafe is the only first-party library the core links"
	case dep == "net/http" || strings.HasPrefix(dep, "net/http/") || dep == "expvar":
		return "the core links no HTTP stack"
	case strings.HasPrefix(dep, "github.com/prometheus/") || strings.HasPrefix(dep, "go.opentelemetry.io/"):
		return "the core links no metrics client"
	}
	return ""
}

// checkNoSyncSetterNames fails when a file names the no-sync setter outside
// internal/seam, which defines it, internal/crashload, which calls it, and
// the one core file that registers the core's hook with it.
func checkNoSyncSetterNames(t *testing.T) {
	t.Helper()
	fset := token.NewFileSet()
	var coreFiles []string
	err := filepath.WalkDir(".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if p != "." && (name == "testdata" || name == "vendor" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") {
			return nil
		}
		f, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		if !namesIdent(f, noSyncSetter) {
			return nil
		}
		switch dir := filepath.ToSlash(filepath.Dir(p)); dir {
		case "internal/seam", "internal/crashload":
		case ".":
			coreFiles = append(coreFiles, p)
		default:
			t.Errorf("%s names %s; only internal/seam, internal/crashload and one core file may", p, noSyncSetter)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(coreFiles) > 1 {
		t.Errorf("core files %v name %s; only the one that registers the hook may", coreFiles, noSyncSetter)
	}
}

func namesIdent(f *ast.File, name string) bool {
	found := false
	ast.Inspect(f, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && id.Name == name {
			found = true
		}
		return !found
	})
	return found
}

func TestAPIHasNoEngineTypes(t *testing.T) {
	for _, leak := range engineLeaks(t, ".", modulePath) {
		t.Error(leak)
	}
}

// TestEngineTypeGateFindsLeaks runs the engine-type gate over a module
// outside GOPATH, checked out under a path with a space, whose exported
// field and pointer-receiver method name engine types.
func TestEngineTypeGateFindsLeaks(t *testing.T) {
	t.Setenv("GOWORK", "off")
	root := filepath.Join(t.TempDir(), "check out")
	writeTree(t, root, map[string]string{
		"go.mod":           "module example.com/leak\n\ngo 1.27.4\n\nrequire go.etcd.io/bbolt v1.5.0\n\nreplace go.etcd.io/bbolt => ./engine\n",
		"engine/go.mod":    "module go.etcd.io/bbolt\n\ngo 1.27.4\n",
		"engine/engine.go": "package bbolt\n\ntype DB struct{}\n\ntype Tx struct{}\n",
		"leak.go": `package leak

import "go.etcd.io/bbolt"

type Leak struct{ Tx *bbolt.Tx }

type Store struct{}

func (*Store) Engine() *bbolt.DB { return nil }

type Clean struct{ N int }
`,
	})
	got := engineLeaks(t, root, "example.com/leak")
	want := []string{
		"example.com/leak.Leak names engine type go.etcd.io/bbolt.Tx",
		"example.com/leak.Store names engine type go.etcd.io/bbolt.DB",
	}
	if !slices.Equal(got, want) {
		t.Errorf("the gate found %q, want %q", got, want)
	}
}

// engineLeaks lists, sorted, each exported identifier of the module at dir
// whose type names an engine type.
func engineLeaks(t *testing.T, dir, module string) []string {
	t.Helper()
	_ = module
	fset := token.NewFileSet()
	imp := importer.ForCompiler(fset, "source", nil)
	var leaks []string
	for pkgDir := range strings.FieldsSeq(goCmdIn(t, dir, "", "list", "-f", "{{.Dir}}", "./...")) {
		pkg := typeCheck(t, fset, imp, pkgDir)
		for _, name := range pkg.Scope().Names() {
			obj := pkg.Scope().Lookup(name)
			if !obj.Exported() {
				continue
			}
			w := engineWalk{seen: map[types.Type]bool{}}
			if eng := w.find(obj.Type()); eng != "" {
				leaks = append(leaks, fmt.Sprintf("%s.%s names engine type %s", pkg.Path(), name, eng))
			}
		}
	}
	slices.Sort(leaks)
	return leaks
}

func writeTree(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, text := range files {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func typeCheck(t *testing.T, fset *token.FileSet, imp types.Importer, dir string) *types.Package {
	t.Helper()
	bp, err := build.ImportDir(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	files := make([]*ast.File, 0, len(bp.GoFiles))
	for _, name := range bp.GoFiles {
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	conf := types.Config{Importer: imp}
	pkg, err := conf.Check(bp.ImportPath, fset, files, nil)
	if err != nil {
		t.Fatal(err)
	}
	return pkg
}

// engineWalk finds a go.etcd.io/bbolt type that a type names, looking
// through the module's own named types, whose fields and methods a caller
// reaches too.
type engineWalk struct{ seen map[types.Type]bool }

func (w *engineWalk) find(typ types.Type) string {
	if typ == nil || w.seen[typ] {
		return ""
	}
	w.seen[typ] = true
	switch t := typ.(type) {
	case *types.Alias:
		if isEngine(t.Obj()) {
			return t.Obj().Pkg().Path() + "." + t.Obj().Name()
		}
		return w.find(types.Unalias(t))
	case *types.Named:
		return w.named(t)
	case *types.Pointer:
		return w.find(t.Elem())
	case *types.Slice:
		return w.find(t.Elem())
	case *types.Array:
		return w.find(t.Elem())
	case *types.Chan:
		return w.find(t.Elem())
	case *types.Map:
		return w.first(t.Key(), t.Elem())
	case *types.Signature:
		return w.signature(t)
	case *types.Struct:
		for f := range t.Fields() {
			if f.Exported() || f.Embedded() {
				if eng := w.find(f.Type()); eng != "" {
					return eng
				}
			}
		}
	case *types.Interface:
		for m := range t.Methods() {
			if eng := w.find(m.Type()); eng != "" {
				return eng
			}
		}
		for e := range t.EmbeddedTypes() {
			if eng := w.find(e); eng != "" {
				return eng
			}
		}
	case *types.Union:
		for term := range t.Terms() {
			if eng := w.find(term.Type()); eng != "" {
				return eng
			}
		}
	case *types.TypeParam:
		return w.find(t.Constraint())
	}
	return ""
}

func (w *engineWalk) named(t *types.Named) string {
	if isEngine(t.Obj()) {
		return t.Obj().Pkg().Path() + "." + t.Obj().Name()
	}
	for a := range t.TypeArgs().Types() {
		if eng := w.find(a); eng != "" {
			return eng
		}
	}
	if _, in := moduleRel(pkgPath(t.Obj())); !in {
		return ""
	}
	for tp := range t.TypeParams().TypeParams() {
		if eng := w.find(tp); eng != "" {
			return eng
		}
	}
	if eng := w.find(t.Underlying()); eng != "" {
		return eng
	}
	ms := types.NewMethodSet(types.NewPointer(t))
	for sel := range ms.Methods() {
		if sel.Obj().Exported() {
			if eng := w.find(sel.Obj().Type()); eng != "" {
				return eng
			}
		}
	}
	return ""
}

func (w *engineWalk) signature(s *types.Signature) string {
	for tp := range s.TypeParams().TypeParams() {
		if eng := w.find(tp); eng != "" {
			return eng
		}
	}
	for _, tup := range []*types.Tuple{s.Params(), s.Results()} {
		for v := range tup.Variables() {
			if eng := w.find(v.Type()); eng != "" {
				return eng
			}
		}
	}
	return ""
}

func (w *engineWalk) first(typs ...types.Type) string {
	for _, typ := range typs {
		if eng := w.find(typ); eng != "" {
			return eng
		}
	}
	return ""
}

func pkgPath(obj types.Object) string {
	if obj.Pkg() == nil {
		return ""
	}
	return obj.Pkg().Path()
}

func isEngine(obj types.Object) bool {
	p := pkgPath(obj)
	return p == "go.etcd.io/bbolt" || strings.HasPrefix(p, "go.etcd.io/bbolt/")
}

// TestAPIGolden compares the go doc -all output of every package of the
// module with apiGolden; UPDATE_GOLDEN=1 rewrites the file from the tree.
func TestAPIGolden(t *testing.T) {
	var b strings.Builder
	for p := range strings.FieldsSeq(goCmd(t, "linux", "list", "./...")) {
		fmt.Fprintf(&b, "==> %s\n%s\n", p, goCmd(t, "linux", "doc", "-all", p))
	}
	got := b.String()
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(apiGolden, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(apiGolden)
	if err != nil {
		t.Fatalf("%v; write it with UPDATE_GOLDEN=1 go test -run TestAPIGolden", err)
	}
	if d := firstDiff(string(want), got); d != "" {
		t.Errorf("%s differs from the tree at %s; regenerate with UPDATE_GOLDEN=1 go test -run TestAPIGolden", apiGolden, d)
	}
}

func firstDiff(want, got string) string {
	w, g := strings.Split(want, "\n"), strings.Split(got, "\n")
	for i := range max(len(w), len(g)) {
		var wl, gl string
		if i < len(w) {
			wl = w[i]
		}
		if i < len(g) {
			gl = g[i]
		}
		if wl != gl {
			return fmt.Sprintf("line %d: golden %q, tree %q", i+1, wl, gl)
		}
	}
	return ""
}

// modulePackageImports lists each package of the module with the imports
// of its non-test files on goos.
func modulePackageImports(t *testing.T, goos string) map[string][]string {
	t.Helper()
	out := goCmd(t, goos, "list", "-e", "-f", "{{.ImportPath}}\t{{if .Error}}{{.Error.Err}}{{end}}\t{{join .Imports \" \"}}", "./...")
	pkgs := map[string][]string{}
	for line := range strings.Lines(out) {
		path, rest, _ := strings.Cut(strings.TrimSuffix(line, "\n"), "\t")
		loadErr, imports, _ := strings.Cut(rest, "\t")
		if loadErr != "" && !strings.Contains(loadErr, "build constraints exclude all Go files") {
			t.Fatalf("GOOS=%s: go list %s: %s", goos, path, loadErr)
		}
		pkgs[path] = strings.Fields(imports)
	}
	return pkgs
}

// goCmd runs the go command in the module root for goos ("" keeps the
// host's) and answers its standard output.
func goCmd(t *testing.T, goos string, args ...string) string {
	t.Helper()
	return goCmdIn(t, ".", goos, args...)
}

func goCmdIn(t *testing.T, dir, goos string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if goos != "" {
		cmd.Env = append(cmd.Env, "GOOS="+goos, "GOARCH=amd64")
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return string(out)
}

// moduleRel answers path's place inside the module, "" for the core.
func moduleRel(path string) (string, bool) {
	if path == modulePath {
		return "", true
	}
	rel, ok := strings.CutPrefix(path, modulePath+"/")
	return rel, ok
}

// standard reports a standard-library import path, whose first element
// holds no dot.
func standard(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	return !strings.Contains(first, ".")
}
