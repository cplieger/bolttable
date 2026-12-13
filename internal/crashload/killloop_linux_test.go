package main

import (
	"bufio"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"testing"
)

// killLoopMarks bounds the seeded kill point: it is above the marks one
// workload run writes, so some iterations let the run end on its own.
const killLoopMarks = 2600

// TestProcessKillLoop runs `crashload run` in a child process on an
// ordinary temporary directory, kills it with SIGKILL after a seeded
// number of marks, and runs the check over the directory with every mark
// the child wrote to its stdout pipe. It proves recovery from a process
// crash only, never from power loss: the kernel keeps every write the
// child made, synced or not. The iterations run in parallel, each in its
// own directory, to keep the race run under the go command's timeout.
func TestProcessKillLoop(t *testing.T) {
	if testing.Short() {
		t.Skip("50 workload runs")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for i := range 50 {
		seed := int64(i%2 + 1)
		kill := rand.New(rand.NewPCG(1, uint64(i))).IntN(killLoopMarks) + 1
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			marks, killed := runUntilKilled(t, exe, dir, seed, kill)
			t.Logf("seed %d, %d marks, killed %v", seed, len(marks), killed)
			if err := checkImage(image{dir: dir, marks: marks, seed: seed}); err != nil {
				t.Fatalf("seed %d killed after mark %d: %v", seed, kill, err)
			}
		})
	}
}

// runUntilKilled runs the workload in a child and kills it once it has
// read kill marks. It answers every mark the child wrote before it died,
// and whether the kill came before the run ended.
func runUntilKilled(t *testing.T, exe, dir string, seed int64, kill int) (marks []string, killed bool) {
	t.Helper()
	cmd := exec.Command(exe, "run", "-dir", dir, "-seed", strconv.FormatInt(seed, 10))
	cmd.Env = append(os.Environ(), childEnv+"=1")
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(out)
	for lines.Scan() {
		marks = append(marks, lines.Text())
		if len(marks) == kill {
			killed = cmd.Process.Kill() == nil
			break
		}
	}
	for lines.Scan() {
		marks = append(marks, lines.Text())
	}
	if err := lines.Err(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil && !killed {
		t.Fatalf("the workload failed before its kill point: %v", err)
	}
	return marks, killed
}
