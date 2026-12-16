package main

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// withPhases replaces the phase table for one test.
func withPhases(t *testing.T, phases ...*phase) {
	t.Helper()
	prev := phaseTable
	phaseTable = phases
	t.Cleanup(func() { phaseTable = prev })
}

// oracleFunc is an oracle built from a function.
type oracleFunc func(img image) error

func (f oracleFunc) check(img image) error { return f(img) }

func TestPhaseTableIsTheTagsRequiredList(t *testing.T) {
	want := []string{
		"directory-create", "new-store", "publish", "commit", "meta", "copies", "replace",
		"rows-and-indexes", "counters-and-cascades", "sequences", "stamp", "write-fence",
		"live-open", "live-close", "live-reopen", "clear",
	}
	var got []string
	for _, p := range phaseTable {
		got = append(got, p.name)
	}
	if !slices.Equal(got, want) {
		t.Errorf("phase table %v, want v2.0.0-dev.1's and the later ones %v", got, want)
	}
}

func TestMissingRequiredPhases(t *testing.T) {
	run := func(*workload) error { return nil }
	withPhases(t, &phase{name: "a", run: run}, &phase{name: "b"}, &phase{name: "c"})
	if got := missingPhases(); !slices.Equal(got, []string{"b", "c"}) {
		t.Errorf("missing %v, want [b c]", got)
	}
	register("b", run, nil)
	register("c", run, oracleFunc(func(image) error { return nil }))
	if got := missingPhases(); len(got) != 0 {
		t.Errorf("missing %v with every phase registered", got)
	}
}

func TestRegisterRefusesUnknownAndRepeatedPhases(t *testing.T) {
	run := func(*workload) error { return nil }
	withPhases(t, &phase{name: "a"})
	register("a", run, nil)
	for _, name := range []string{"a", "z"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("register(%q) did not panic", name)
				}
			}()
			register(name, run, nil)
		}()
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("register with a nil run did not panic")
			}
		}()
		withPhases(t, &phase{name: "b"})
		register("b", nil, nil)
	}()
}

func TestRunPhasesInTableOrder(t *testing.T) {
	var ran []string
	step := func(name string, err error) func(*workload) error {
		return func(*workload) error {
			ran = append(ran, name)
			return err
		}
	}
	boom := errors.New("boom")
	withPhases(t, &phase{name: "a", run: step("a", nil)}, &phase{name: "gap"}, &phase{name: "b", run: step("b", boom)}, &phase{name: "c", run: step("c", nil)})
	err := runPhases(&workload{})
	if !errors.Is(err, boom) || !strings.Contains(err.Error(), "phase b") {
		t.Errorf("err = %v, want boom naming phase b", err)
	}
	if !slices.Equal(ran, []string{"a", "b"}) {
		t.Errorf("ran %v, want [a b]: the missing phase skipped, nothing after a failure", ran)
	}
}

func TestCheckRunsEveryOracle(t *testing.T) {
	run := func(*workload) error { return nil }
	var seen []image
	pass := oracleFunc(func(img image) error {
		seen = append(seen, img)
		return nil
	})
	fail := oracleFunc(func(image) error { return errors.New("acknowledged commit missing") })
	withPhases(t,
		&phase{name: "a", run: run, oracle: pass},
		&phase{name: "b", run: run},
		&phase{name: "c", run: run, oracle: fail},
		&phase{name: "d", run: run, oracle: pass},
	)
	img := image{dir: "/mnt", marks: []string{"open-1", "ack-0"}}
	err := checkImage(img)
	if err == nil || !strings.Contains(err.Error(), "phase c") || !strings.Contains(err.Error(), "acknowledged commit missing") {
		t.Errorf("err = %v, want phase c's failure", err)
	}
	if len(seen) != 2 || seen[0].dir != "/mnt" || !slices.Equal(seen[1].marks, img.marks) {
		t.Errorf("oracles saw %v, want the image twice", seen)
	}
	withPhases(t, &phase{name: "a", run: run, oracle: pass})
	if err := checkImage(img); err != nil {
		t.Errorf("err = %v with every oracle passing", err)
	}
}

func TestMarkWaitsForTheSuitesAnswer(t *testing.T) {
	t.Run("with -sync", func(t *testing.T) {
		inR, inW := io.Pipe()
		var out bytes.Buffer
		w := &workload{sync: true, out: &out, in: bufio.NewReader(inR)}
		done := make(chan error, 1)
		go func() { done <- w.mark("start-3") }()
		select {
		case err := <-done:
			t.Fatalf("mark returned %v before the answer", err)
		case <-time.After(50 * time.Millisecond):
		}
		if _, err := io.WriteString(inW, "ok\n"); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if out.String() != "start-3\n" {
			t.Errorf("wrote %q, want the mark's line", out.String())
		}
		go func() { done <- w.mark("ack-3") }()
		_ = inW.Close()
		if err := <-done; err == nil {
			t.Error("a mark answered by end of input succeeded")
		}
	})
	t.Run("without -sync", func(t *testing.T) {
		var out bytes.Buffer
		w := &workload{out: &out, in: bufio.NewReader(strings.NewReader(""))}
		for _, m := range []string{"open-1", "start-0"} {
			if err := w.mark(m); err != nil {
				t.Fatal(err)
			}
		}
		if out.String() != "open-1\nstart-0\n" {
			t.Errorf("wrote %q", out.String())
		}
	})
	t.Run("concurrent marks each read their own answer", func(t *testing.T) {
		suiteR, workloadW := io.Pipe()
		workloadR, suiteW := io.Pipe()
		w := &workload{sync: true, out: workloadW, in: bufio.NewReader(workloadR)}
		// The suite answers each line before it reads the next, as the
		// real suite does.
		go func() {
			sc := bufio.NewScanner(suiteR)
			for sc.Scan() {
				if _, err := io.WriteString(suiteW, "ok\n"); err != nil {
					return
				}
			}
		}()
		t.Cleanup(func() { _ = suiteW.Close(); _ = workloadW.Close() })
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for i := range 8 {
			wg.Go(func() { errs <- w.mark(fmt.Sprintf("op-%d", i)) })
		}
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("concurrent marks lost an answer and still wait")
		}
		close(errs)
		for err := range errs {
			if err != nil {
				t.Error(err)
			}
		}
	})
	t.Run("a mark the protocol reads as a command is refused", func(t *testing.T) {
		w := &workload{out: io.Discard}
		for _, m := range []string{"", "fault-arm 0+8", "fault-clear", "remount", "two\nlines"} {
			if err := w.mark(m); err == nil {
				t.Errorf("mark(%q) succeeded", m)
			}
		}
	})
}

func TestReadMarks(t *testing.T) {
	path := filepath.Join(t.TempDir(), "marks")
	if err := os.WriteFile(path, []byte("open-1\nattempt 1 op-0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := readMarks(path)
	if err != nil || !slices.Equal(got, []string{"open-1", "attempt 1 op-0"}) {
		t.Errorf("readMarks = %q, %v", got, err)
	}
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := readMarks(path); err != nil || len(got) != 0 {
		t.Errorf("readMarks of an empty file = %q, %v", got, err)
	}
}
