package snapshot

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
)

// holderEnv makes the test binary a second process holding locks, as a
// running app or a second CLI does.
const holderEnv = "SNAPSHOT_TEST_LOCK_HOLDER"

// holderSpec is what the holder process takes: every lock through Recover,
// or the named parts' locks alone.
type holderSpec struct {
	Lock    []string
	Paths   Paths
	Recover bool
}

func TestMain(m *testing.M) {
	if spec := os.Getenv(holderEnv); spec != "" {
		os.Exit(holdLocks(spec))
	}
	os.Exit(m.Run())
}

// holdLocks takes the locks spec names, says "held" on stdout and keeps
// them until stdin ends.
func holdLocks(spec string) int {
	var h holderSpec
	if err := json.Unmarshal([]byte(spec), &h); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if h.Recover {
		files, err := Recover(h.Paths)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		defer files.Close()
	}
	for _, part := range h.Lock {
		l, err := bolttable.LockPath(h.Paths.live(part), 0)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		defer l.Release()
	}
	fmt.Println("held")
	_, _ = io.Copy(io.Discard, os.Stdin)
	return 0
}

// startHolder starts a holder process and returns once it holds its locks;
// cleanup ends it.
func startHolder(t *testing.T, h *holderSpec) {
	t.Helper()
	spec, err := json.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), holderEnv+"="+string(spec))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		if err := cmd.Wait(); err != nil {
			t.Errorf("holder process: %v: %s", err, stderr.String())
		}
	})
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if strings.TrimSpace(line) != "held" {
		t.Fatalf("holder process said %q (%v): %s", line, err, stderr.String())
	}
}
