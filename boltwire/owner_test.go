package boltwire

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/cplieger/go/httpwire/httpwiretest"
)

// domainModule is the bolttable/v2 module this build selected, the
// required tag's source in the module cache, never the checkout's root.
const domainModule = "github.com/cplieger/bolttable/v2"

func domainDir(t *testing.T) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", "list", "-m", "-f", "{{.Dir}}", domainModule)
	cmd.Env = append(os.Environ(), "GOWORK=off")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -m %s: %v", domainModule, err)
	}
	return strings.TrimSpace(string(out))
}

// TestOwnerSentinels holds Owner's Sentinels, Types, Through and Outside to
// the core's source at the domain tag go.mod requires.
func TestOwnerSentinels(t *testing.T) {
	t.Chdir(domainDir(t))
	httpwiretest.Sentinels(t, Owner())
}
