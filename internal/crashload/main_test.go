package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
)

// childEnv makes a re-executed test binary run crashload's own verbs, so
// the suite under test can start its workload and its checks; scriptEnv
// replaces the workload with a script of protocol lines, ";" between them,
// and "exit=N" ending it with status N.
const (
	childEnv  = "CRASHLOAD_TEST_CHILD"
	scriptEnv = "CRASHLOAD_TEST_SCRIPT"
)

func TestMain(m *testing.M) {
	if os.Getenv(childEnv) != "" {
		if script := os.Getenv(scriptEnv); script != "" && len(os.Args) > 1 && os.Args[1] == "run" {
			os.Exit(scriptedWorkload(script))
		}
		os.Exit(realMain(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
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
