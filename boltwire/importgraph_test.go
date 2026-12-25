package boltwire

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
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/go/apptest/importrules"
)

const (
	modulePath = "github.com/cplieger/bolttable/boltwire"
	engine     = "go.etcd.io/bbolt"
	apiGolden  = "testdata/api.golden"
)

// packageImports is the module's package table for the packages the module
// has, each row's Imports cell reduced to the packages of either module, the
// module's own as importrules patterns; testImports holds the cell's packages
// only its tests may import. A package with no row fails TestImportGraph, so
// a new package or edge is added here on purpose. Rules 2 and 3 are this
// table's: a lane adapter's or an internal package's row names who may
// import it.
var (
	packageImports = map[string][]string{
		".": {domainModule},
	}
	testImports = map[string][]string{
		".": {domainModule + "/bolttabletest"},
	}
)

func TestImportGraph(t *testing.T) { checkImports(t) }

// checkImports checks the module's import rules on the module that holds the
// working directory, reporting each violation with t.Errorf.
func checkImports(t testing.TB) {
	t.Helper()
	linux := []string{"GOWORK=off", "GOOS=linux"}
	for _, p := range lines(goCmd(t, linux, "list", "-e", "-f", "{{.ImportPath}}", "./...")) {
		if _, ok := packageImports[pattern(p)]; !ok {
			t.Errorf("rule 1: package %s has no row in packageImports", pattern(p))
		}
	}
	// Only the replace is read: the root package imports the core, so a
	// go.mod without the domain's require fails every build.
	var gomod struct {
		Replace []struct{ Old struct{ Path string } }
	}
	if err := json.Unmarshal([]byte(goCmd(t, nil, "mod", "edit", "-json")), &gomod); err != nil {
		t.Fatalf("go mod edit -json: %v", err)
	}
	for _, r := range gomod.Replace {
		if r.Old.Path == domainModule {
			t.Errorf("rule 5: go.mod replaces %s", domainModule)
		}
	}
	domain := lines(goCmd(t, linux, "list", "-e", "-find", "-f", "{{.ImportPath}}", domainModule+"/..."))
	importrules.Check(t, importRules(domain))
}

// importRules derives the import rules from the tables above and the domain
// module's packages, so a domain package no cell names is refused.
func importRules(domain []string) []importrules.Rule {
	const rule1 = "rule 1: an edge needs its row"
	rules := []importrules.Rule{
		importrules.OnlyFrom(engine + "/...").Because("rule 4: no package imports the engine"),
		importrules.OnlyFrom(domainModule + "/internal/...").Because("rule 4: no package imports the domain's internal packages"),
	}
	rows := slices.Sorted(maps.Keys(packageImports))
	for _, target := range slices.Concat(rows, domain) {
		var all, production []string
		for _, row := range rows {
			switch {
			case slices.Contains(packageImports[row], target):
				all, production = append(all, row), append(production, row)
			case slices.Contains(testImports[row], target):
				all = append(all, row)
			}
		}
		rules = append(rules, importrules.OnlyFrom(target, all...).Because(rule1))
		if len(production) < len(all) {
			rules = append(rules, importrules.OnlyFrom(target, production...).Production().Because("rule 1: a tests-only edge needs a test file"))
		}
	}
	return rules
}

// pattern is a package of the module as an importrules pattern: "." for the
// root package, "./<path>" below it.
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

// fixtureModule lays testdata/importgate/base and then the case's files,
// when it has any, over a copy of this module's go.mod and go.sum, and
// answers the copy's root. The fixture reads the domain at the tag go.mod
// requires, since rule 5 refuses the replace a fake domain would need. Each
// go.mod.fixture becomes a go.mod, and the case's go.mod.extra is appended
// to the module's.
func fixtureModule(t *testing.T, name string) string {
	t.Helper()
	root := t.TempDir()
	for _, f := range []string{"go.mod", "go.sum"} {
		b, err := os.ReadFile(f)
		if err == nil {
			err = os.WriteFile(filepath.Join(root, f), b, 0o644)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, from := range []string{"testdata/importgate/base", "testdata/importgate/cases/" + name} {
		if _, err := os.Stat(from); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err := os.CopyFS(root, os.DirFS(from)); err != nil {
			t.Fatal(err)
		}
	}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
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
// testdata/importgate, one case per rule the module's table can break today,
// each the base module with the case's files laid over it; each case's
// violations are reported, and nothing else. GOPROXY is off, so the
// fixtures read only the module cache this test's own build filled.
func TestImportGateFindsViolations(t *testing.T) {
	t.Setenv("GOPROXY", "off")
	for _, c := range []struct {
		name string
		want []string // a substring of each violation the case reports
	}{
		{name: "base"},
		{"rule1-edge", []string{". imports " + domainModule + "/ordkey (OnlyFrom: rule 1"}},
		{"rule1-tests-only", []string{". imports " + domainModule + "/bolttabletest (OnlyFrom, production: rule 1"}},
		{"rule1-no-row", []string{"rule 1: package ./newpkg has no row"}},
		{"rule4-engine", []string{". imports " + engine + " (OnlyFrom: rule 4"}},
		{"rule4-internal", []string{
			". imports " + domainModule + "/internal/seam (OnlyFrom: rule 1",
			". imports " + domainModule + "/internal/seam (OnlyFrom: rule 4",
		}},
		{"rule5-replace", []string{"rule 5: go.mod replaces " + domainModule}},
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

// TestAPIGolden compares the module's API surface, one go doc -all per
// package the host builds, with apiGolden; UPDATE_GOLDEN=1 rewrites the file
// from the tree.
func TestAPIGolden(t *testing.T) {
	var b strings.Builder
	for _, p := range lines(goCmd(t, nil, "list", "-f", "{{if .GoFiles}}{{.ImportPath}}{{end}}", "./...")) {
		fmt.Fprintf(&b, "==> %s\n%s\n", p, goCmd(t, nil, "doc", "-all", p))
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

// lines answers out's non-empty lines.
func lines(out string) []string {
	var l []string
	for line := range strings.Lines(out) {
		if line = strings.TrimSpace(line); line != "" {
			l = append(l, line)
		}
	}
	return l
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
