package bolttable_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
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
	// noSyncFile is the one core file that may name noSyncSetter, in one
	// assignment that registers the core's hook with it.
	noSyncFile = "nosync.go"
)

// target is a GOOS and GOARCH the module builds for; the zero target is
// the host's.
type target struct{ goos, goarch string }

func (c target) String() string { return c.goos + "/" + c.goarch }

// targets are the supported builds: the six systems and windows, which
// builds with every store call refused, on amd64 and arm64 (dragonfly has
// no arm64 port), and the big-endian architectures ci's lane runs. The
// first is the API golden's reference build.
var targets = []target{
	{"linux", "amd64"},
	{"linux", "arm64"},
	{"darwin", "amd64"},
	{"darwin", "arm64"},
	{"dragonfly", "amd64"},
	{"freebsd", "amd64"},
	{"freebsd", "arm64"},
	{"netbsd", "amd64"},
	{"netbsd", "arm64"},
	{"openbsd", "amd64"},
	{"openbsd", "arm64"},
	{"windows", "amd64"},
	{"windows", "arm64"},
	{"linux", "mips"},
	{"linux", "mips64"},
	{"linux", "ppc64"},
	{"linux", "s390x"},
}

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

// coreDeps holds, per module outside this one that the core may link, the
// packages of it a review accepted. Any other non-standard package in the
// core's closure fails TestImportGraph, so a dependency's new import is
// reviewed before it ships.
var coreDeps = map[string][]string{
	"go.etcd.io/bbolt": {
		"go.etcd.io/bbolt", "go.etcd.io/bbolt/errors",
		"go.etcd.io/bbolt/internal/common", "go.etcd.io/bbolt/internal/freelist",
	},
	"golang.org/x/sys": {"golang.org/x/sys/unix", "golang.org/x/sys/windows"},
	filesafe:           {filesafe},
}

func TestImportGraph(t *testing.T) {
	tree := readModuleTree(t)
	t.Run("direct imports", func(t *testing.T) {
		for _, v := range importViolations(t, tree) {
			t.Error(v)
		}
	})
	t.Run("core closure", func(t *testing.T) {
		for _, c := range targets {
			for _, p := range goList(t, c, "-deps", ".") {
				if reason := forbiddenCoreLink(p); reason != "" {
					t.Errorf("%s: the core links %s: %s", c, p.ImportPath, reason)
				}
			}
		}
	})
	t.Run("no-sync setter", func(t *testing.T) {
		for _, pos := range noSyncViolations(t, tree) {
			t.Errorf("%s names %s; only internal/seam, internal/crashload and one assignment in the core's %s may",
				pos, noSyncSetter, noSyncFile)
		}
	})
}

// moduleTree is every Go file of the module, whatever its build
// constraints, parsed with one file set.
type moduleTree struct {
	fset   *token.FileSet
	files  []sourceFile
	hidden []string // nested modules and vendor directories
}

type sourceFile struct {
	path string // relative to the module root
	dir  string // the package's path inside the module, "" for the core
	test bool
	ast  *ast.File
}

func (f sourceFile) imports() []string {
	paths := make([]string, 0, len(f.ast.Imports))
	for _, spec := range f.ast.Imports {
		p, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			panic(err)
		}
		paths = append(paths, p)
	}
	return paths
}

func readModuleTree(t *testing.T) moduleTree {
	t.Helper()
	tree := moduleTree{fset: token.NewFileSet()}
	err := filepath.WalkDir(".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == "." {
			return err
		}
		name := d.Name()
		switch {
		case d.IsDir() && (name == "testdata" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")):
			return filepath.SkipDir
		case d.IsDir() && name == "vendor":
			tree.hidden = append(tree.hidden, p)
			return filepath.SkipDir
		case name == "go.mod" && p != "go.mod":
			tree.hidden = append(tree.hidden, filepath.Dir(p))
		case !d.IsDir() && strings.HasSuffix(name, ".go"):
			f, err := parser.ParseFile(tree.fset, p, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			dir := filepath.ToSlash(filepath.Dir(p))
			tree.files = append(tree.files, sourceFile{
				path: p, dir: strings.TrimPrefix(dir, "."), test: strings.HasSuffix(name, "_test.go"), ast: f,
			})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return tree
}

// importViolations lists, sorted, what breaks the module's direct import
// rules: a nested module or vendor directory, which hides code from these
// checks; an import of a non-test file that its package's row does not
// allow, read from every file so a file only one target, architecture or
// tag builds is held too; the HTTP stack in a core file under any build;
// and httpserver/v2 in a core test, whose outage-class test compares with a
// list in the test.
func importViolations(t *testing.T, tree moduleTree) []string {
	t.Helper()
	std := map[string]bool{}
	for p := range strings.FieldsSeq(goCmd(t, target{}, "list", "std")) {
		std[p] = true
	}
	var out []string
	for _, dir := range tree.hidden {
		out = append(out, dir+": a nested module or vendor directory hides code from the module's checks")
	}
	for _, f := range tree.files {
		if f.test {
			for _, imp := range f.imports() {
				if f.dir == "" && within(imp, firstParty+"httpserver/v2") {
					out = append(out, f.path+" imports "+imp+"; the core's tests never import httpserver/v2")
				}
			}
			continue
		}
		allowed, listed := allowedImports[f.dir]
		if !listed {
			out = append(out, f.path+": its package has no row in allowedImports")
			continue
		}
		for _, imp := range f.imports() {
			switch {
			case std[imp] && f.dir == "" && forbiddenStandard(imp) != "":
				out = append(out, f.path+" imports "+imp+": "+forbiddenStandard(imp))
			case !std[imp] && !slices.Contains(allowed, imp):
				out = append(out, f.path+" imports "+imp+", which its package's row does not allow")
			}
		}
	}
	slices.Sort(out)
	return out
}

// TestImportGateFindsViolations runs the direct import gate over a module
// whose files break each of its rules.
func TestImportGateFindsViolations(t *testing.T) {
	t.Setenv("GOWORK", "off")
	root := t.TempDir()
	writeTree(t, root, map[string]string{
		"go.mod":                "module " + modulePath + "\n\ngo 1.27.4\n",
		"errors.go":             "package bolttable\n\nimport _ \"go.etcd.io/bbolt\"\n",
		"db_linux.go":           "package bolttable\n\nimport _ \"net/http/httptrace\"\n",
		"outage_test.go":        "package bolttable_test\n\nimport _ \"" + firstParty + "httpserver/v2\"\n",
		"ordkey/ordkey.go":      "package ordkey\n\nimport _ \"fmt\"\n",
		"ordkey/extra_arm64.go": "//go:build arm64 && custom\n\npackage ordkey\n\nimport _ \"go.etcd.io/bbolt\"\n",
		"ordkey/ordkey_test.go": "package ordkey\n\nimport _ \"go.etcd.io/bbolt\"\n",
		"newpkg/newpkg.go":      "package newpkg\n",
		"nested/go.mod":         "module example.com/nested\n",
		"vendor/modules.txt":    "",
	})
	t.Chdir(root)
	got := importViolations(t, readModuleTree(t))
	want := []string{
		"db_linux.go imports net/http/httptrace: the core links no HTTP stack",
		"nested: a nested module or vendor directory hides code from the module's checks",
		"newpkg/newpkg.go: its package has no row in allowedImports",
		"ordkey/extra_arm64.go imports go.etcd.io/bbolt, which its package's row does not allow",
		"outage_test.go imports " + firstParty + "httpserver/v2; the core's tests never import httpserver/v2",
		"vendor: a nested module or vendor directory hides code from the module's checks",
	}
	if !slices.Equal(got, want) {
		t.Errorf("the gate found\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestForbiddenCoreLink(t *testing.T) {
	type module = struct {
		Replace *struct{}
		Path    string
	}
	in := func(m string) *module { return &module{Path: m} }
	cases := []struct {
		pkg     listedPackage
		refused bool
	}{
		{listedPackage{ImportPath: "fmt", Standard: true}, false},
		{listedPackage{ImportPath: modulePath, Module: in(modulePath)}, false},
		{listedPackage{ImportPath: mod("ordkey"), Module: in(modulePath)}, false},
		{listedPackage{ImportPath: "go.etcd.io/bbolt/internal/freelist", Module: in("go.etcd.io/bbolt")}, false},
		{listedPackage{ImportPath: "golang.org/x/sys/unix", Module: in("golang.org/x/sys")}, false},
		{listedPackage{ImportPath: filesafe, Module: in(filesafe)}, false},
		{listedPackage{ImportPath: "net/http", Standard: true}, true},
		{listedPackage{ImportPath: "net/http/httptrace", Standard: true}, true},
		{listedPackage{ImportPath: "expvar", Standard: true}, true},
		{listedPackage{ImportPath: mod("changefeed"), Module: in(modulePath)}, true},
		{listedPackage{ImportPath: mod("bolttabletest"), Module: in(modulePath)}, true},
		{listedPackage{ImportPath: filesafe + "/internal/probe", Module: in(filesafe)}, true},
		{listedPackage{ImportPath: firstParty + "measure/v2", Module: in(firstParty + "measure/v2")}, true},
		{listedPackage{ImportPath: "go.etcd.io/bbolt/internal/statsd", Module: in("go.etcd.io/bbolt")}, true},
		{listedPackage{ImportPath: "golang.org/x/sys/cpu", Module: in("golang.org/x/sys")}, true},
		{listedPackage{ImportPath: "github.com/cactus/go-statsd-client/v5/statsd", Module: in("github.com/cactus/go-statsd-client/v5")}, true},
		{listedPackage{ImportPath: "localmetrics"}, true},
		{listedPackage{ImportPath: "go.etcd.io/bbolt", Module: &module{Path: "go.etcd.io/bbolt", Replace: &struct{}{}}}, true},
	}
	for _, c := range cases {
		if reason := forbiddenCoreLink(c.pkg); (reason != "") != c.refused {
			t.Errorf("forbiddenCoreLink(%s) = %q, want refused %v", c.pkg.ImportPath, reason, c.refused)
		}
	}
}

func forbiddenCoreLink(p listedPackage) string {
	switch {
	case p.Standard:
		return forbiddenStandard(p.ImportPath)
	case p.Module == nil:
		return "it belongs to no module"
	case p.Module.Replace != nil:
		return "its module is replaced, so it is not the reviewed source"
	case p.Module.Path == modulePath:
		if p.ImportPath != modulePath && !slices.Contains(coreLinks, p.ImportPath) {
			return "a program importing the core would link this package of the module"
		}
	case !slices.Contains(coreDeps[p.Module.Path], p.ImportPath):
		return "no review accepted it as a package the core links"
	}
	return ""
}

func forbiddenStandard(path string) string {
	if within(path, "net/http") || path == "expvar" {
		return "the core links no HTTP stack"
	}
	return ""
}

// noSyncViolations lists, sorted, each reference to internal/seam's no-sync
// setter, resolved by type over every file whatever its build constraints,
// outside internal/seam and internal/crashload, except the first assignment
// to it in the core's noSyncFile, which registers the core's hook.
func noSyncViolations(t *testing.T, tree moduleTree) []string {
	t.Helper()
	seam := mod("internal/seam")
	imp := importer.ForCompiler(tree.fset, "source", nil)
	groups := map[string][]sourceFile{}
	for _, f := range tree.files {
		if f.dir == "internal/seam" || f.dir == "internal/crashload" {
			continue
		}
		path := modulePath
		if f.dir != "" {
			path = mod(f.dir)
		}
		key := path + " " + f.ast.Name.Name
		groups[key] = append(groups[key], f)
	}
	var refs, registrations []token.Position
	for key, files := range groups {
		// A file can name another package's variable only by importing it.
		if !slices.ContainsFunc(files, func(f sourceFile) bool { return slices.Contains(f.imports(), seam) }) {
			continue
		}
		if _, err := imp.Import(seam); err != nil {
			t.Fatalf("%s does not type-check, so references to %s cannot be resolved: %v", seam, noSyncSetter, err)
		}
		asts := make([]*ast.File, 0, len(files))
		byName := map[string]*ast.File{}
		for _, f := range files {
			asts = append(asts, f.ast)
			byName[f.path] = f.ast
		}
		info := &types.Info{Uses: map[*ast.Ident]types.Object{}}
		// Files of different targets may declare a name twice; the checker
		// reports that and still records every use.
		conf := types.Config{Importer: imp, Error: func(error) {}}
		path, _, _ := strings.Cut(key, " ")
		_, _ = conf.Check(path, tree.fset, asts, info)
		for id, obj := range info.Uses {
			if pkgPath(obj) != seam || obj.Name() != noSyncSetter {
				continue
			}
			pos := tree.fset.Position(id.Pos())
			if pos.Filename == noSyncFile && assigned(byName[pos.Filename], id) {
				registrations = append(registrations, pos)
			} else {
				refs = append(refs, pos)
			}
		}
	}
	slices.SortFunc(registrations, func(a, b token.Position) int { return a.Offset - b.Offset })
	if len(registrations) > 1 {
		refs = append(refs, registrations[1:]...)
	}
	out := make([]string, 0, len(refs))
	for _, pos := range refs {
		out = append(out, pos.String())
	}
	slices.Sort(out)
	return out
}

// assigned reports whether id is the target of a plain assignment in f.
func assigned(f *ast.File, id *ast.Ident) bool {
	found := false
	ast.Inspect(f, func(n ast.Node) bool {
		if a, ok := n.(*ast.AssignStmt); ok && a.Tok == token.ASSIGN {
			for _, lhs := range a.Lhs {
				if sel, ok := lhs.(*ast.SelectorExpr); ok && sel.Sel == id || lhs == id {
					found = true
				}
			}
		}
		return !found
	})
	return found
}

func TestAPIHasNoEngineTypes(t *testing.T) {
	for _, leak := range engineLeaks(t) {
		t.Error(leak)
	}
}

// TestEngineTypeGateFindsLeaks runs the engine-type gate over a module
// outside GOPATH, checked out under a path with a space, whose exported
// field and pointer-receiver method name engine types on every target, a
// function only windows builds and a variable only arm64 builds.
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
		"extra_windows.go": "package leak\n\nimport \"go.etcd.io/bbolt\"\n\nfunc WindowsEngine() *bbolt.DB { return nil }\n",
		"extra_arm64.go":   "package leak\n\nimport \"go.etcd.io/bbolt\"\n\nvar ArmEngine *bbolt.Tx\n",
	})
	// The gates read the working directory's module, as go test runs them
	// in the module root.
	t.Chdir(root)
	got := engineLeaks(t)
	want := []string{
		"example.com/leak.ArmEngine (extra_arm64.go) names engine type go.etcd.io/bbolt.Tx",
		"example.com/leak.Leak (leak.go) names engine type go.etcd.io/bbolt.Tx",
		"example.com/leak.Store (leak.go) names engine type go.etcd.io/bbolt.DB",
		"example.com/leak.WindowsEngine (extra_windows.go) names engine type go.etcd.io/bbolt.DB",
	}
	if !slices.Equal(got, want) {
		t.Errorf("the gate found %q, want %q", got, want)
	}
}

// engineLeaks lists, sorted and once each, every exported identifier of
// the module whose type names an engine type on any target, with the file
// declaring it.
func engineLeaks(t *testing.T) []string {
	t.Helper()
	var leaks []string
	for _, c := range targets {
		fset := token.NewFileSet()
		for _, p := range typedPackages(t, c, fset, "./...") {
			for _, name := range p.pkg.Scope().Names() {
				obj := p.pkg.Scope().Lookup(name)
				if !obj.Exported() {
					continue
				}
				w := engineWalk{module: p.module, seen: map[types.Type]bool{}}
				if eng := w.find(obj.Type()); eng != "" {
					file := filepath.Base(fset.Position(obj.Pos()).Filename)
					leaks = append(leaks, fmt.Sprintf("%s.%s (%s) names engine type %s", p.pkg.Path(), name, file, eng))
				}
			}
		}
	}
	slices.Sort(leaks)
	return slices.Compact(leaks)
}

// TestNoSyncGateFindsReferences runs the no-sync gate over a module with
// internal/seam's setter, an allowed registration and caller, references
// it refuses, and an unrelated field of the same name.
func TestNoSyncGateFindsReferences(t *testing.T) {
	t.Setenv("GOWORK", "off")
	root := t.TempDir()
	const seamImport = "import \"" + modulePath + "/internal/seam\"\n\n"
	writeTree(t, root, map[string]string{
		"go.mod":                     "module " + modulePath + "\n\ngo 1.27.4\n",
		"internal/seam/seam.go":      "package seam\n\nvar SetNoSync func(bool)\n",
		"internal/crashload/main.go": "package main\n\n" + seamImport + "func main() { seam.SetNoSync(true) }\n",
		noSyncFile: "package bolttable\n\n" + seamImport +
			"var noSync bool\n\nfunc register() {\n\tseam.SetNoSync(false)\n\tseam.SetNoSync = func(on bool) { noSync = on }\n}\n",
		"db.go": "package bolttable\n\n" + seamImport +
			"type hooks struct{ SetNoSync func(bool) }\n\nfunc (h hooks) open() {\n\th.SetNoSync(true)\n\tseam.SetNoSync(true)\n}\n",
		"nosync_test.go":   "package bolttable\n\n" + seamImport + "func helper() { seam.SetNoSync = nil }\n",
		"ordkey/ordkey.go": "package ordkey\n\n" + seamImport + "func Off() { seam.SetNoSync(false) }\n",
	})
	t.Chdir(root)
	got := noSyncViolations(t, readModuleTree(t))
	want := []string{"db.go:9:7", "nosync.go:8:7", "nosync_test.go:5:22", "ordkey/ordkey.go:5:19"}
	if !slices.Equal(got, want) {
		t.Errorf("the gate found %q, want %q", got, want)
	}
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

// typedPackage is a package of the module type-checked for one target.
type typedPackage struct {
	pkg    *types.Package
	module string
}

// typedPackages type-checks, for c, the non-test files go list selects for
// every package that pattern matches, under its import path. Imports come from
// the export data c's own build writes: the source importer reads the
// host's build context, so it would resolve another target's imports
// against the host's files.
func typedPackages(t *testing.T, c target, fset *token.FileSet, pattern string) []typedPackage {
	t.Helper()
	listed := goList(t, c, "-deps", "-export", pattern)
	export := map[string]string{}
	for _, p := range listed {
		export[p.ImportPath] = p.Export
	}
	imp := importer.ForCompiler(fset, "gc", func(path string) (io.ReadCloser, error) {
		if export[path] == "" {
			return nil, fmt.Errorf("go list wrote no export data for %s on %s", path, c)
		}
		f, err := os.Open(export[path])
		if err != nil {
			return nil, err
		}
		return f, nil
	})
	conf := types.Config{Importer: imp, Sizes: types.SizesFor("gc", c.goarch)}
	var out []typedPackage
	for _, p := range listed {
		if p.DepOnly || len(p.GoFiles) == 0 {
			continue
		}
		if p.Module == nil {
			t.Fatalf("go list for %s: %s belongs to no module", c, p.ImportPath)
		}
		files := make([]*ast.File, 0, len(p.GoFiles))
		for _, name := range p.GoFiles {
			f, err := parser.ParseFile(fset, filepath.Join(p.Dir, name), nil, parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			files = append(files, f)
		}
		pkg, err := conf.Check(p.ImportPath, fset, files, nil)
		if err != nil {
			t.Fatalf("type-checking %s for %s: %v", p.ImportPath, c, err)
		}
		out = append(out, typedPackage{pkg: pkg, module: p.Module.Path})
	}
	return out
}

// coreTypes type-checks the core's non-test files for the reference build.
func coreTypes(t *testing.T) *types.Package {
	t.Helper()
	return typedPackages(t, targets[0], token.NewFileSet(), ".")[0].pkg
}

// engineWalk finds a go.etcd.io/bbolt type that a type names, looking
// through module's own named types, whose fields and methods a caller
// reaches too.
type engineWalk struct {
	seen   map[types.Type]bool
	module string
}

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
	if !within(pkgPath(t.Obj()), w.module) {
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

func isEngine(obj types.Object) bool { return within(pkgPath(obj), "go.etcd.io/bbolt") }

// TestAPIGolden compares the module's API surface (apiSurface) with
// apiGolden; UPDATE_GOLDEN=1 rewrites the file from the tree.
func TestAPIGolden(t *testing.T) {
	got := apiSurface(t)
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

// TestAPISurfaceRecordsPlatformDifferences builds the API surface of a
// module with a windows-only export: the reference section lacks it and
// each windows target's section records it.
func TestAPISurfaceRecordsPlatformDifferences(t *testing.T) {
	t.Setenv("GOWORK", "off")
	root := t.TempDir()
	writeTree(t, root, map[string]string{
		"go.mod":           "module example.com/plat\n\ngo 1.27.4\n",
		"api.go":           "// Package plat is a fixture.\npackage plat\n\n// Common is on every target.\nfunc Common() {}\n",
		"extra_windows.go": "package plat\n\n// WindowsOnly is on windows only.\nfunc WindowsOnly() {}\n",
	})
	t.Chdir(root)
	sections := map[string]string{}
	var heads []string
	for part := range strings.SplitSeq(apiSurface(t), "==> ") {
		if head, body, ok := strings.Cut(part, "\n"); ok {
			heads = append(heads, head)
			sections[head] = body
		}
	}
	want := []string{"example.com/plat", "example.com/plat on windows/amd64", "example.com/plat on windows/arm64"}
	if !slices.Equal(heads, want) {
		t.Fatalf("the surface's sections are %q, want %q", heads, want)
	}
	if strings.Contains(sections[want[0]], "WindowsOnly") {
		t.Error("the reference section holds the windows-only export")
	}
	for _, head := range want[1:] {
		if !strings.Contains(sections[head], "func WindowsOnly()") || !strings.Contains(sections[head], "func Common()") {
			t.Errorf("section %s lacks the windows build's exports:\n%s", head, sections[head])
		}
	}
}

// apiSurface is the go doc -all output of every package on the reference
// target, then, headed "on <target>", each other target's output wherever
// its selected files give a different one, so a platform's own API is
// recorded explicitly.
func apiSurface(t *testing.T) string {
	t.Helper()
	ref := targets[0]
	var b strings.Builder
	refFiles, refDoc := map[string][]string{}, map[string]string{}
	for _, p := range goList(t, ref, "./...") {
		refFiles[p.ImportPath] = p.GoFiles
		if len(p.GoFiles) > 0 {
			refDoc[p.ImportPath] = goCmd(t, ref, "doc", "-all", p.ImportPath)
			fmt.Fprintf(&b, "==> %s\n%s\n", p.ImportPath, refDoc[p.ImportPath])
		}
	}
	for _, c := range targets[1:] {
		for _, p := range goList(t, c, "./...") {
			if slices.Equal(p.GoFiles, refFiles[p.ImportPath]) {
				continue
			}
			doc := "not built\n"
			if len(p.GoFiles) > 0 {
				doc = goCmd(t, c, "doc", "-all", p.ImportPath)
			}
			if doc != refDoc[p.ImportPath] {
				fmt.Fprintf(&b, "==> %s on %s\n%s\n", p.ImportPath, c, doc)
			}
		}
	}
	return b.String()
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

// listedPackage is the part of a go list -json record the tests read.
type listedPackage struct {
	Module *struct {
		Replace *struct{}
		Path    string
	}
	Error      *struct{ Err string }
	ImportPath string
	Dir        string
	Export     string
	GoFiles    []string
	Standard   bool
	DepOnly    bool
}

// goList runs go list -e -json with args for c and decodes its records,
// failing on any package error but a build that excludes every file.
func goList(t *testing.T, c target, args ...string) []listedPackage {
	t.Helper()
	out := goCmd(t, c, append([]string{"list", "-e", "-json"}, args...)...)
	var pkgs []listedPackage
	for dec := json.NewDecoder(strings.NewReader(out)); dec.More(); {
		var p listedPackage
		if err := dec.Decode(&p); err != nil {
			t.Fatalf("go list for %s: %v", c, err)
		}
		if p.Error != nil && !strings.Contains(p.Error.Err, "build constraints exclude all Go files") {
			t.Fatalf("go list for %s: %s: %s", c, p.ImportPath, p.Error.Err)
		}
		pkgs = append(pkgs, p)
	}
	return pkgs
}

// goCmd runs the go command for c, cgo off, and answers its standard
// output.
func goCmd(t *testing.T, c target, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", args...)
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if c != (target{}) {
		cmd.Env = append(cmd.Env, "GOOS="+c.goos, "GOARCH="+c.goarch)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return string(out)
}

// within reports whether path is pkg or a package below it.
func within(path, pkg string) bool { return path == pkg || strings.HasPrefix(path, pkg+"/") }
