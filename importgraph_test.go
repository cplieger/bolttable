package bolttable_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/cplieger/go/apptest/importrules"
)

const (
	modulePath = "github.com/cplieger/bolttable/v2"
	firstParty = "github.com/cplieger/go/"
	filesafe   = firstParty + "filesafe"
	slogx      = firstParty + "slogx"
	httpwire   = firstParty + "httpwire"
	sse        = firstParty + "sse/v3"
	xsysUnix   = "golang.org/x/sys/unix"
	engine     = "go.etcd.io/bbolt"
	apiGolden  = "testdata/api.golden"
)

// packageImports is the module's package table for the packages the module has,
// each row's Imports cell reduced to the module's own packages, as
// importrules patterns. Rule 4 allows an edge only where a row names it,
// and a package with no row fails TestImportGraph, so a new package or edge
// is added here on purpose.
var packageImports = map[string][]string{
	".":                     {"./ordkey", "./internal/seam", "./internal/nosync", "./internal/ownedfile", "./internal/pathfree"},
	"./ordkey":              nil,
	"./bolttabletest":       {".", "./ordkey", "./internal/seam"},
	"./internal/crashload":  {".", "./bolttabletest", "./internal/nosync"},
	"./internal/seam":       nil,
	"./internal/nosync":     nil,
	"./internal/ownedfile":  nil,
	"./internal/pathfree":   nil,
	"./internal/sealedfree": {"./internal/pathfree"},
	"./snapshot":            {".", "./internal/pathfree", "./internal/sealedfree"},
	"./storecmd":            {".", "./snapshot"},
	"./bolthealth":          {"."},
}

// coreLinks are the module's packages a program importing just the core may
// link (rule 1).
var coreLinks = []string{".", "./ordkey", "./internal/seam", "./internal/nosync", "./internal/ownedfile", "./internal/pathfree"}

// coreModules are the modules besides this one a program importing just the
// core may link (rule 1).
var coreModules = []string{engine, "golang.org/x/sys", filesafe, slogx}

// coveredModules are the module path roots no build list of the module may
// hold, of any major (rule 9).
var coveredModules = []string{firstParty + "httpwire", firstParty + "httpserver", firstParty + "sse"}

func TestImportGraph(t *testing.T) { checkImports(t) }

// checkImports checks the module's import rules on the module that holds the
// working directory, reporting each violation with t.Errorf.
func checkImports(t testing.TB) {
	t.Helper()
	linux := []string{"GOWORK=off", "GOOS=linux"}
	var packages []string
	for _, p := range goList(t, linux, "./...") {
		packages = append(packages, p.ImportPath)
	}
	var modules []string
	for line := range strings.Lines(goCmd(t, linux, "list", "-m", "-f", "{{.Path}}", "all")) {
		modules = append(modules, strings.TrimSpace(line))
	}
	for _, p := range packages {
		if _, ok := packageImports[pattern(p)]; !ok {
			t.Errorf("rule 4: package %s has no row in packageImports", pattern(p))
		}
	}
	for _, m := range modules {
		if slices.ContainsFunc(coveredModules, func(c string) bool { return within(m, c) }) {
			t.Errorf("rule 9: the build list holds %s, a covered module", m)
		}
	}
	importrules.Check(t, importRules(packages, modules))
}

// importRules derives the import rules from the tables above, the module's
// packages and its build list.
func importRules(packages, modules []string) []importrules.Rule {
	const (
		rule1 = "rule 1: the core links only coreLinks' packages, coreModules' modules and no HTTP stack"
		rule9 = "rule 9: the module requires no covered module"
	)
	rules := []importrules.Rule{
		importrules.NeverReach("net/http/...", ".").Production().Because(rule1),
		importrules.NeverReach("expvar", ".").Production().Because(rule1),
	}
	for _, p := range packages {
		if !slices.Contains(coreLinks, pattern(p)) {
			rules = append(rules, importrules.NeverReach(p, ".").Production().Because(rule1))
		}
	}
	for _, m := range modules {
		if m != modulePath && !slices.Contains(coreModules, m) {
			rules = append(rules, importrules.NeverReach(m+"/...", ".").Production().Because(rule1))
		}
	}
	rules = append(rules,
		importrules.OnlyFrom(engine+"/...", ".").Production().Because("rule 2: only the core imports the engine"),
		importrules.OnlyImports("./ordkey").Production().Because("rule 3: ordkey imports only the standard library"),
		// Rule 6 is added with the internal/describe package: importrules
		// fails a pattern that names no package.
		importrules.OnlyImports("./internal/ownedfile").Production().Because("rule 7: ownedfile imports only the standard library"),
		importrules.OnlyFrom("github.com/cplieger/bolttable/boltwire/...").Production().Because("rule 4: no package imports the adapter module"),
		importrules.OnlyFrom(firstParty+"health/...", "./bolthealth").Production().Because("rule 8: only bolthealth imports go/health"),
	)
	for _, target := range slices.Sorted(maps.Keys(packageImports)) {
		var importers []string
		for _, row := range slices.Sorted(maps.Keys(packageImports)) {
			if slices.Contains(packageImports[row], target) {
				importers = append(importers, row)
			}
		}
		rules = append(rules, importrules.OnlyFrom(target, importers...).Production().Because("rule 4: an edge needs its row"))
	}
	for _, c := range coveredModules {
		rules = append(rules, importrules.OnlyFrom(c+"/...").Because(rule9))
	}
	return rules
}

// pattern is a package of the module as an importrules pattern: "." for the
// core, "./<path>" below it.
func pattern(importPath string) string {
	if rel, ok := strings.CutPrefix(importPath, modulePath+"/"); ok {
		return "./" + rel
	}
	return "."
}

// tbRecorder is a testing.TB that keeps what Error and Errorf report.
type tbRecorder struct {
	testing.TB
	errs []string
}

func (*tbRecorder) Helper() {}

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
// (TestReleaseLaneRules), so it is every build's.
func apiSurface(t *testing.T) string {
	t.Helper()
	var b strings.Builder
	for _, p := range goList(t, nil, "./...") {
		if len(p.GoFiles) > 0 {
			fmt.Fprintf(&b, "==> %s\n%s\n", p.ImportPath, goCmd(t, nil, "doc", "-all", p.ImportPath))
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
	Error      *struct{ Err string }
	ImportPath string
	GoFiles    []string
}

// goList runs go list -e -json with args, in an environment with env added,
// and decodes its records, failing on any package error but a build that
// excludes every file.
func goList(t testing.TB, env []string, args ...string) []listedPackage {
	t.Helper()
	out := goCmd(t, env, append([]string{"list", "-e", "-json"}, args...)...)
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

// goCmd runs the go command, in an environment with env added, and answers
// its standard output.
func goCmd(t testing.TB, env []string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", args...)
	cmd.Env = append(os.Environ(), env...)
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
