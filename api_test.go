package bolttable_test

import (
	"os/exec"
	"regexp"
	"strings"
	"testing"
)

func goCmd(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "go", args...).Output()
	if err != nil {
		t.Fatalf("go %s: %v", strings.Join(args, " "), err)
	}
	return string(out)
}

// TestStandsAlone: a program that uses this module brings in bbolt and
// nothing else of anybody's, so no other release comes before one of ours.
func TestStandsAlone(t *testing.T) {
	for _, path := range strings.Fields(goCmd(t, "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "./...")) {
		own := strings.HasPrefix(path, "github.com/cplieger/bolttable/v2")
		if !own && !strings.HasPrefix(path, "go.etcd.io/bbolt") && !strings.HasPrefix(path, "golang.org/x/sys") {
			t.Errorf("the module imports %s", path)
		}
	}
}

// TestAPINamesNoEngine: no exported name hands out a type of bbolt, so an app
// cannot write past the library.
func TestAPINamesNoEngine(t *testing.T) {
	engine := regexp.MustCompile(`\bbbolt\.[A-Z]`)
	for _, pkg := range strings.Fields(goCmd(t, "list", "./...")) {
		for line := range strings.Lines(goCmd(t, "doc", "-all", pkg)) {
			if engine.MatchString(line) {
				t.Errorf("%s: %s", pkg, strings.TrimSpace(line))
			}
		}
	}
}
