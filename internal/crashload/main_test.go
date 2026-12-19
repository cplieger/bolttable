package main

import (
	"bufio"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// childEnv makes a re-executed test binary run crashload's own verbs, so
// the suite under test can start its workload and its checks; scriptEnv
// replaces the workload with a script of protocol lines, ";" between them,
// and "exit=N" ending it with status N; failMarkEnv fails each check of an
// image whose last mark is its value.
const (
	childEnv    = "CRASHLOAD_TEST_CHILD"
	scriptEnv   = "CRASHLOAD_TEST_SCRIPT"
	failMarkEnv = "CRASHLOAD_TEST_FAIL_MARK"
)

// watchdog bounds each wait a test puts it on, which a correct run ends
// long before. It turns a hang into a failure naming what never came, and
// is never a verdict.
const watchdog = 2 * time.Minute

func TestMain(m *testing.M) {
	if os.Getenv(childEnv) != "" {
		if script := os.Getenv(scriptEnv); script != "" && len(os.Args) > 1 && os.Args[1] == "run" {
			os.Exit(scriptedWorkload(script))
		}
		if mark := os.Getenv(failMarkEnv); mark != "" && len(os.Args) > 1 && os.Args[1] == "check" && lastMarkIs(os.Args[2:], mark) {
			fmt.Fprintln(os.Stderr, "the planted failure")
			os.Exit(1)
		}
		os.Exit(realMain(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
}

// lastMarkIs reports whether the marks file a check's args name ends with
// mark.
func lastMarkIs(args []string, mark string) bool {
	i := slices.Index(args, "-marks")
	if i < 0 || i+1 >= len(args) {
		return false
	}
	marks, err := readMarks(args[i+1])
	return err == nil && len(marks) > 0 && marks[len(marks)-1] == mark
}

// scriptedWorkload writes each line of script and waits for the suite's
// answer to it, as a workload run with -sync does.
func scriptedWorkload(script string) int {
	in := bufio.NewReader(os.Stdin)
	for line := range strings.SplitSeq(script, ";") {
		if code, ok := strings.CutPrefix(line, "exit="); ok {
			n, _ := strconv.Atoi(code)
			return n
		}
		fmt.Println(line)
		answer, err := in.ReadString('\n')
		if err != nil || answer != "ok\n" {
			fmt.Fprintf(os.Stderr, "answer %q to %q: %v\n", answer, line, err)
			return 3
		}
	}
	return 0
}

// asChild makes the suite's children re-executed test binaries for one
// test, running script as the workload when it is not empty.
func asChild(t *testing.T, script string) {
	t.Helper()
	t.Setenv(childEnv, "1")
	t.Setenv(scriptEnv, script)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	prev := selfPath
	selfPath = exe
	t.Cleanup(func() { selfPath = prev })
}
