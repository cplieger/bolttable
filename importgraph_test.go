package bolttable_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/build"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const (
	modulePath = "github.com/cplieger/bolttable/v2"
	firstParty = "github.com/cplieger/go/"
	filesafe   = firstParty + "filesafe"
	httpwire   = firstParty + "httpwire"
	errcode    = firstParty + "errcode"
	sealed     = firstParty + "sealed/v2"
	sse        = firstParty + "sse/v3"
	scheduler  = firstParty + "scheduler/v3"
	xsysUnix   = "golang.org/x/sys/unix"
	engine     = "go.etcd.io/bbolt"
	apiGolden  = "testdata/api.golden"
)

func mod(p string) string { return modulePath + "/" + p }

// allowedImports holds, per package of the module by its path inside the
// module ("" is the core), every non-standard package its non-test files may
// import. A package missing from it fails TestImportGraph, so a new package
// or edge is added here on purpose.
var allowedImports = map[string][]string{
	"": {
		engine, engine + "/errors", "golang.org/x/sys/unix", filesafe, mod("ordkey"),
		mod("internal/seam"), mod("internal/nosync"), mod("internal/describe"), mod("internal/ownedfile"),
	},
	"ordkey":        nil,
	"bolttabletest": {modulePath, mod("ordkey"), mod("internal/seam"), mod("internal/describe")},
	"changefeed": {
		modulePath, sse, sse + "/feedwire", httpwire, errcode, mod("boltwire"),
	},
	"changefeed/internal/wirefixture": {
		mod("changefeed"), modulePath, httpwire, mod("boltwire"), sse,
	},
	"changefeed/internal/livescenario": {
		modulePath, mod("changefeed"), httpwire, sse, mod("boltwire"),
	},
	"settingstore": {
		modulePath, mod("changefeed"), mod("boltwire"), httpwire, errcode, sealed, firstParty + "masked",
	},
	"settingstore/internal/wirefixture": {
		mod("settingstore"), mod("changefeed"), modulePath, httpwire, mod("boltwire"), firstParty + "wiregen/v3",
	},
	"snapshot": {
		modulePath, httpwire, errcode, sealed, mod("internal/ownedfile"), mod("settingstore"),
		mod("boltwire"), "golang.org/x/sys/unix", mod("snapshot/internal/rows"),
	},
	"snapshot/snapshottest":         {mod("snapshot"), modulePath, sealed},
	"snapshot/internal/rows":        {httpwire},
	"snapshot/internal/wirefixture": {mod("snapshot/internal/rows"), httpwire, mod("boltwire")},
	"storecmd":                      {mod("snapshot"), modulePath, sealed},
	"lifecycle":                     {modulePath, mod("snapshot"), sealed, httpwire, errcode},
	"lifecycle/lifecycletest":       {mod("lifecycle"), modulePath},
	"attention": {
		modulePath, mod("changefeed"), firstParty + "measure/v2", httpwire, errcode, mod("boltwire"),
	},
	"attention/internal/wirefixture": {mod("attention"), modulePath, httpwire, mod("boltwire")},
	"jobstore":                       {modulePath, scheduler, mod("changefeed")},
	"maintenance":                    {modulePath, mod("snapshot"), scheduler},
	"ceiling":                        {modulePath, firstParty + "measure/v2", httpwire, errcode},
	"rollup":                         {modulePath, mod("ordkey")},
	"cmd/bolttable":                  {modulePath},
	"internal/crashload":             {modulePath, mod("bolttabletest"), mod("internal/nosync"), filesafe},
	"internal/seam":                  nil,
	"internal/nosync":                nil,
	"internal/growtest":              {modulePath, mod("bolttabletest"), mod("internal/seam")},
	"internal/describe":              nil,
	"internal/ownedfile":             nil,
}

// coreLinks are the only packages of the module a program importing just
// the core links.
var coreLinks = []string{
	mod("ordkey"), mod("internal/seam"), mod("internal/nosync"), mod("internal/describe"), mod("internal/ownedfile"),
}

// coreModules are the modules besides this one whose packages a program
// importing just the core may link.
var coreModules = []string{engine, "golang.org/x/sys", filesafe}

// TestImportWalkerFindsViolations runs the direct import gate over a
// module whose files break each of its rules, beside files, a nested module
// and a vendor directory it accepts.
func TestImportWalkerFindsViolations(t *testing.T) {
	root := t.TempDir()
	const pkg = "package bolttable\n\n"
	writeTree(t, root, map[string]string{
		"go.mod":                "module " + modulePath + "\n\ngo 1.27.4\n",
		"errors.go":             pkg + "import _ \"golang.org/x/sys/cpu\"\n",
		"db.go":                 pkg + "import \"go.etcd.io/bbolt\"\n\n// DB is a store.\ntype DB struct{ db *bbolt.DB }\n",
		"named.go":              pkg + "import bbolt \"go.etcd.io/bbolt\"\n\nvar _ *bbolt.Tx\n",
		"engine.go":             pkg + "import bolt \"go.etcd.io/bbolt\"\n\nvar _ *bolt.DB\n",
		"dot.go":                pkg + "import . \"go.etcd.io/bbolt\"\n\nvar _ *DB\n",
		"db_linux.go":           pkg + "import _ \"net/http/httptrace\"\n\nfunc open() {}\n",
		"lock_windows.go":       pkg + "func Open() {}\n",
		"close_amd64.go":        pkg + "type file struct{}\n\nfunc (*file) Close() {}\n",
		"fs.go":                 "//go:build linux || darwin\n\n" + pkg + "type FS struct{}\n\nvar Size, count int\n",
		"store_unix.go":         pkg + "// Store has no suffix the go command reads.\nfunc Store() {}\n",
		"ordkey/ordkey.go":      "package ordkey\n\nimport _ \"fmt\"\n",
		"ordkey/extra_arm64.go": "//go:build arm64 && custom\n\npackage ordkey\n\nimport _ \"go.etcd.io/bbolt\"\n",
		"ordkey/browser.go":     "//go:build js && wasm\n\npackage ordkey\n\nimport _ \"syscall/js\"\n",
		"ordkey/ordkey_test.go": "package ordkey\n\nimport _ \"go.etcd.io/bbolt\"\n\nfunc Exported() {}\n",
		"newpkg/newpkg.go":      "package newpkg\n",
		"statfs.go":             goFile("bolttable", xsysUnix),
		"mmap.go":               "//go:build linux || darwin\n\n" + goFile("bolttable", xsysUnix),
		"trace.go":              "//go:build custom && !linux\n\n" + goFile("bolttable", xsysUnix),
		"page.go":               "//go:build linux && (amd64 || arm64)\n\n" + goFile("bolttable", xsysUnix),
		"mac.go":                "//go:build darwin && custom\n\n" + goFile("bolttable", xsysUnix),
		"purego.go":             "//go:build !cgo && !linux\n\n" + goFile("bolttable", xsysUnix),
		"fsync_linux_arm64.go":  goFile("bolttable", xsysUnix),
		"droid.go":              "//go:build android\n\n" + goFile("bolttable", xsysUnix),
		"fs_android.go":         goFile("bolttable", xsysUnix),
		"cgo.go":                "//go:build linux && amd64 && cgo\n\n" + goFile("bolttable", xsysUnix),
		"page_linux_darwin.go":  goFile("bolttable", xsysUnix),
		"page_linux_x.go":       goFile("bolttable", xsysUnix),
		"stat_darwin.go":        goFile("bolttable", xsysUnix),
		"snapshot/snapshot.go":  goFile("snapshot", filesafe),
		"snapshot/export_linux.go": goFile("snapshot", "golang.org/x/sys/unix", mod("internal/ownedfile"),
			mod("settingstore"), mod("boltwire"), mod("snapshot/internal/rows")),
		"changefeed/changefeed.go":        goFile("changefeed", firstParty+"sse/v3/feedwire", firstParty+"errcode", mod("boltwire")),
		"changefeed/page.go":              goFile("changefeed", firstParty+"httpserver/v2"),
		"ceiling/page.go":                 goFile("ceiling", firstParty+"httpserver/v3"),
		"attention/health.go":             goFile("attention", firstParty+"health/v2"),
		"lifecycle/lifecycle.go":          goFile("lifecycle", mod("snapshot"), firstParty+"sealed/v2", firstParty+"errcode"),
		"internal/ownedfile/ownedfile.go": goFile("ownedfile", "golang.org/x/sys/unix"),
		"internal/growtest/growtest.go":   goFile("growtest", mod("bolttabletest"), mod("internal/seam")),
		"internal/crashload/main.go":      goFile("main", mod("internal/seam")),
		"nested/go.mod":                   "module example.com/nested\n",
		"nested/nested.go":                "package nested\n\nimport _ \"go.etcd.io/bbolt\"\n",
		"vendor/x/x.go":                   "package x\n\nimport _ \"go.etcd.io/bbolt\"\n",
	})
	t.Chdir(root)
	got := importViolations(t, moduleFiles(t))
	const (
		exports   = "; only files every build selects export"
		refused   = ", which its package's row does not allow"
		linuxOnly = " in a file without the linux build constraint"
	)
	want := []string{
		"attention/health.go imports " + firstParty + "health/v2" + refused,
		"ceiling/page.go imports " + firstParty + "httpserver/v3" + refused,
		"changefeed/page.go imports " + firstParty + "httpserver/v2" + refused,
		"close_amd64.go has a build constraint and declares Close" + exports,
		"db_linux.go imports net/http/httptrace: the core links no HTTP stack",
		"dot.go imports go.etcd.io/bbolt as .; the core names it bbolt only",
		"droid.go imports " + xsysUnix + linuxOnly,
		"engine.go imports go.etcd.io/bbolt as bolt; the core names it bbolt only",
		"errors.go imports golang.org/x/sys/cpu" + refused,
		"fs.go has a build constraint and declares FS" + exports,
		"fs.go has a build constraint and declares Size" + exports,
		"fs_android.go imports " + xsysUnix + linuxOnly,
		"internal/crashload/main.go imports " + mod("internal/seam") + refused,
		"internal/ownedfile/ownedfile.go imports golang.org/x/sys/unix" + refused,
		"lock_windows.go has a build constraint and declares Open" + exports,
		"mac.go imports " + xsysUnix + linuxOnly,
		"mmap.go imports " + xsysUnix + linuxOnly,
		"newpkg/newpkg.go: its package has no row in allowedImports",
		"ordkey/extra_arm64.go imports go.etcd.io/bbolt" + refused,
		"page_linux_darwin.go imports " + xsysUnix + linuxOnly,
		"page_linux_x.go imports " + xsysUnix + linuxOnly,
		"purego.go imports " + xsysUnix + linuxOnly,
		"snapshot/snapshot.go imports " + filesafe + refused,
		"stat_darwin.go imports " + xsysUnix + linuxOnly,
		"statfs.go imports " + xsysUnix + linuxOnly,
		"trace.go imports " + xsysUnix + linuxOnly,
	}
	if !slices.Equal(got, want) {
		t.Errorf("the gate found\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestImportGraph(t *testing.T) {
	t.Run("direct imports", func(t *testing.T) {
		for _, v := range importViolations(t, moduleFiles(t)) {
			t.Error(v)
		}
	})
	t.Run("core closure", func(t *testing.T) {
		for _, p := range goList(t, "-deps", ".") {
			if reason := forbiddenCoreLink(p); reason != "" {
				t.Errorf("the core links %s: %s", p.ImportPath, reason)
			}
		}
	})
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

// importViolations lists, sorted, what breaks the module's direct import
// rules in files: an import its package's row does not allow, read from
// every file so a file only one system, architecture or tag builds is held
// too; the HTTP stack in a core file; the engine imported by a core file
// under another name, which would hide its types from TestAPIGolden;
// x/sys/unix in a file without the linux build constraint; and an exported
// name declared in a file with a build constraint, which would make the API
// differ between builds.
func importViolations(t *testing.T, files []sourceFile) []string {
	t.Helper()
	goroot := strings.TrimSpace(goCmd(t, "env", "GOROOT"))
	standard := func(imp string) bool {
		first, _, _ := strings.Cut(imp, "/")
		info, err := os.Stat(filepath.Join(goroot, "src", filepath.FromSlash(imp)))
		return !strings.Contains(first, ".") && err == nil && info.IsDir()
	}
	var out []string
	for _, f := range files {
		allowed, listed := allowedImports[f.dir]
		if !listed {
			out = append(out, f.path+": its package has no row in allowedImports")
			continue
		}
		for _, spec := range f.ast.Imports {
			imp, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case standard(imp):
				if reason := forbiddenStandard(imp); f.dir == "" && reason != "" {
					out = append(out, f.path+" imports "+imp+": "+reason)
				}
			case !slices.Contains(allowed, imp):
				out = append(out, f.path+" imports "+imp+", which its package's row does not allow")
			case imp == engine && spec.Name != nil && spec.Name.Name != "bbolt":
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

// linuxOnly reports whether f carries the linux build constraint: a _linux
// or _linux_<arch> name, or a build line that holds only where linux does
// (linux, or linux and other terms).
func linuxOnly(t *testing.T, f sourceFile) bool {
	t.Helper()
	// The go command matches a name's GOOS suffix against GOARCH too, so a
	// name is linux's when a linux build selects it and the same build for
	// no system does not, on no architecture or the one the name ends in.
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

// nameMatches reports whether a goos and goarch build selects f by its name
// alone.
func nameMatches(t *testing.T, goos, goarch string, f sourceFile) bool {
	t.Helper()
	ctx := build.Context{
		GOOS: goos, GOARCH: goarch, Compiler: "gc",
		OpenFile: func(string) (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("package p\n")), nil },
	}
	return matchFile(t, ctx, f)
}

// requiresLinux reports whether expr is the linux tag or a conjunction with
// it as one of its terms.
func requiresLinux(expr constraint.Expr) bool {
	switch e := expr.(type) {
	case *constraint.TagExpr:
		return e.Tag == "linux"
	case *constraint.AndExpr:
		return requiresLinux(e.X) || requiresLinux(e.Y)
	}
	return false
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

// checkImports checks the import rules of 1.1 on the module that holds the
// working directory, reporting each violation with t.Errorf.
func checkImports(t testing.TB) { t.Helper() }

// tbRecorder is a testing.TB that keeps what Error and Errorf report.
type tbRecorder struct {
	testing.TB
	errs []string
}

func (r *tbRecorder) Helper() {}

func (r *tbRecorder) Error(args ...any) { r.errs = append(r.errs, fmt.Sprint(args...)) }

func (r *tbRecorder) Errorf(format string, args ...any) {
	r.errs = append(r.errs, fmt.Sprintf(format, args...))
}

// fixtureModule lays testdata/importgate/cases/<name>'s files, when the case
// has any, over the base module, beside the fake modules its go.mod replaces,
// and answers the module's root. Each go.mod.fixture becomes a go.mod, and
// the case's go.mod.extra is appended to the module's.
func fixtureModule(t *testing.T, name string) string {
	t.Helper()
	dir := t.TempDir()
	root := filepath.Join(dir, "base")
	for _, c := range []struct{ from, to string }{
		{"testdata/importgate/base", root},
		{"testdata/importgate/fakes", filepath.Join(dir, "fakes")},
		{"testdata/importgate/cases/" + name, root},
	} {
		if _, err := os.Stat(c.from); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err := os.CopyFS(c.to, os.DirFS(c.from)); err != nil {
			t.Fatal(err)
		}
	}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.Name() != "go.mod.fixture" {
			return err
		}
		return os.Rename(p, filepath.Join(filepath.Dir(p), "go.mod"))
	})
	if err != nil {
		t.Fatal(err)
	}
	extra := filepath.Join(root, "go.mod.extra")
	if b, err := os.ReadFile(extra); err == nil {
		f, err := os.OpenFile(filepath.Join(root, "go.mod"), os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.Write(b)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err == nil {
			err = os.Remove(extra)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// TestImportGateFindsViolations runs checkImports in fixture modules under
// testdata/importgate, one case per rule of 1.1, each a copy of the base
// module, which keeps every rule, with the case's files laid over it; each
// case's violations are reported, and nothing else.
func TestImportGateFindsViolations(t *testing.T) {
	for _, c := range []struct {
		name string
		want []string // a substring of each violation the case reports
	}{
		{name: "base"},
		{"rule1-standard", []string{". reaches net/http (NeverReach"}},
		{"rule1-module", []string{". reaches example.com/extra (NeverReach"}},
		{"rule1-rule4-no-row", []string{". reaches newpkg (NeverReach", "rule 4: package ./newpkg has no row"}},
		{"rule2", []string{"bolttabletest imports go.etcd.io/bbolt (OnlyFrom ."}},
		{"rule3", []string{"ordkey imports " + filesafe + " (OnlyImports"}},
		{"rule4-edge", []string{"bolttabletest imports internal/nosync (OnlyFrom"}},
		{"rule4-adapter", []string{"bolttabletest imports github.com/cplieger/bolttable/boltwire (OnlyFrom"}},
		{"rule5", []string{"internal/crashload imports internal/seam (OnlyFrom"}},
		{"rule7", []string{"internal/ownedfile imports " + filesafe + " (OnlyImports"}},
		{"rule8", []string{"bolttabletest imports " + firstParty + "health/v2 (OnlyFrom"}},
		{"rule9-test-file", []string{"ordkey", "imports " + httpwire + " (OnlyFrom", "rule 9: the build list holds " + httpwire}},
		{"rule9-go-mod", []string{"rule 9: the build list holds " + sse}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Chdir(fixtureModule(t, c.name))
			r := &tbRecorder{TB: t}
			checkImports(r)
			for _, w := range c.want {
				if !slices.ContainsFunc(r.errs, func(e string) bool { return strings.Contains(e, w) }) {
					t.Errorf("no violation holds %q; reported:\n%s", w, strings.Join(r.errs, "\n"))
				}
			}
			for _, e := range r.errs {
				if !slices.ContainsFunc(c.want, func(w string) bool { return strings.Contains(e, w) }) {
					t.Errorf("reported %q, which is not the case's", e)
				}
			}
		})
	}
}

// goFile is a Go file of package pkg with a blank import of each path.
func goFile(pkg string, paths ...string) string {
	var b strings.Builder
	b.WriteString("package " + pkg + "\n\n")
	for _, p := range paths {
		b.WriteString("import _ " + strconv.Quote(p) + "\n")
	}
	return b.String()
}

// TestCoreLinkGateFindsViolations runs forbiddenCoreLink over packages a
// program importing the core may and may not link.
func TestCoreLinkGateFindsViolations(t *testing.T) {
	in := func(p, module string) listedPackage {
		return listedPackage{ImportPath: p, Module: &struct{ Path string }{module}}
	}
	std := func(p string) listedPackage { return listedPackage{ImportPath: p, Standard: true} }
	for _, c := range []struct {
		p       listedPackage
		refused bool
	}{
		{in(modulePath, modulePath), false},
		{in(mod("ordkey"), modulePath), false},
		{in(mod("internal/seam"), modulePath), false},
		{in(mod("internal/nosync"), modulePath), false},
		{in(mod("internal/describe"), modulePath), false},
		{in(mod("internal/ownedfile"), modulePath), false},
		{in(engine+"/errors", engine), false},
		{in("golang.org/x/sys/unix", "golang.org/x/sys"), false},
		{in(filesafe, filesafe), false},
		{std("net/url"), false},
		{in(mod("boltwire"), modulePath), true},
		{in(mod("bolttabletest"), modulePath), true},
		{in(mod("internal/crashload"), modulePath), true},
		{in(firstParty+"httpwire", firstParty+"httpwire"), true},
		{in(firstParty+"measure/v2", firstParty+"measure/v2"), true},
		{std("net/http/httptrace"), true},
		{std("expvar"), true},
		{listedPackage{ImportPath: "example.com/nomodule"}, true},
	} {
		if reason := forbiddenCoreLink(c.p); (reason != "") != c.refused {
			t.Errorf("forbiddenCoreLink(%s) = %q, want refused %v", c.p.ImportPath, reason, c.refused)
		}
	}
}

// forbiddenCoreLink answers why a program importing just the core may not
// link p, "" when it may.
func forbiddenCoreLink(p listedPackage) string {
	switch {
	case p.Standard:
		return forbiddenStandard(p.ImportPath)
	case p.Module == nil:
		return "it belongs to no module"
	case p.Module.Path == modulePath:
		if p.ImportPath != modulePath && !slices.Contains(coreLinks, p.ImportPath) {
			return "a program importing the core would link this package of the module"
		}
	case !slices.Contains(coreModules, p.Module.Path):
		return "its module is not one the core may link"
	}
	return ""
}

func forbiddenStandard(imp string) string {
	if within(imp, "net/http") || imp == "expvar" {
		return "the core links no HTTP stack"
	}
	return ""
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

// engineName matches an exported identifier of the engine qualified by the
// only name a core file may import it under.
var engineName = regexp.MustCompile(`\bbbolt\.[A-Z]`)

// TestAPIGolden compares the module's API surface (apiSurface) with
// apiGolden; UPDATE_GOLDEN=1 rewrites the file from the tree. An API naming
// an engine type fails either way.
func TestAPIGolden(t *testing.T) {
	got := apiSurface(t)
	for line := range strings.Lines(got) {
		if engineName.MatchString(line) {
			t.Errorf("the API names an engine type: %s", strings.TrimSpace(line))
		}
	}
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

// apiSurface is the go doc -all output of every package of the module the
// host builds. No file with a build constraint exports a name
// (importViolations), so it is every build's.
func apiSurface(t *testing.T) string {
	t.Helper()
	var b strings.Builder
	for _, p := range goList(t, "./...") {
		if len(p.GoFiles) > 0 {
			fmt.Fprintf(&b, "==> %s\n%s\n", p.ImportPath, goCmd(t, "doc", "-all", p.ImportPath))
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
	Module     *struct{ Path string }
	Error      *struct{ Err string }
	ImportPath string
	GoFiles    []string
	Standard   bool
}

// goList runs go list -e -json with args and decodes its records, failing
// on any package error but a build that excludes every file.
func goList(t *testing.T, args ...string) []listedPackage {
	t.Helper()
	out := goCmd(t, append([]string{"list", "-e", "-json"}, args...)...)
	var pkgs []listedPackage
	for dec := json.NewDecoder(strings.NewReader(out)); dec.More(); {
		var p listedPackage
		if err := dec.Decode(&p); err != nil {
			t.Fatalf("go list: %v", err)
		}
		if p.Error != nil && !strings.Contains(p.Error.Err, "build constraints exclude all Go files") {
			t.Fatalf("go list: %s: %s", p.ImportPath, p.Error.Err)
		}
		pkgs = append(pkgs, p)
	}
	return pkgs
}

// goCmd runs the go command and answers its standard output.
func goCmd(t *testing.T, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return string(out)
}

// within reports whether imp is pkg or a package below it.
func within(imp, pkg string) bool { return imp == pkg || strings.HasPrefix(imp, pkg+"/") }
