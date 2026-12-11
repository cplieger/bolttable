package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// runWorkload runs every built phase in a fresh directory, as the
// workload does without -sync, and answers the image they leave with
// every mark they wrote.
func runWorkload(t *testing.T) image {
	t.Helper()
	var out bytes.Buffer
	w := &workload{out: &out, dir: t.TempDir(), seed: 1}
	if err := runPhases(w); err != nil {
		t.Fatal(err)
	}
	return image{dir: w.dir, marks: strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")}
}

// between answers the marks after from and before to.
func between(t *testing.T, marks []string, from, to string) []string {
	t.Helper()
	i, j := slices.Index(marks, from), slices.Index(marks, to)
	if i < 0 || j < i {
		t.Fatalf("no %q then %q in the marks %q", from, to, marks)
	}
	return marks[i+1 : j]
}

// operationSteps reads marks as steps whose operations are numbered from
// first: one operation's start then its ack, or a group's starts then
// their acks in the same order. It answers each step's operations.
func operationSteps(t *testing.T, marks []string, first uint64) [][]uint64 {
	t.Helper()
	var steps [][]uint64
	next := first
	for len(marks) > 0 {
		var step []uint64
		for len(marks) > 0 && strings.HasPrefix(marks[0], "start-") {
			if want := fmt.Sprintf("start-%d", next); marks[0] != want {
				t.Fatalf("mark %q, want %q", marks[0], want)
			}
			step = append(step, next)
			next++
			marks = marks[1:]
		}
		if len(step) == 0 || len(marks) < len(step) {
			t.Fatalf("a step's marks %q are no starts followed by their answers", marks)
		}
		for k, i := range step {
			if want := fmt.Sprintf("ack-%d", i); marks[k] != want {
				t.Fatalf("mark %q, want %q", marks[k], want)
			}
		}
		marks = marks[len(step):]
		steps = append(steps, step)
	}
	return steps
}

func TestRowPhasesMarkTheirOperations(t *testing.T) {
	img := runWorkload(t)
	opens := slices.DeleteFunc(slices.Clone(img.marks), func(m string) bool { return !strings.HasPrefix(m, "open-") })
	if want := []string{"open-1", "open-2", "open-3", "open-4", "open-5", "open-6"}; !slices.Equal(opens, want) {
		t.Fatalf("open marks %q, want %q", opens, want)
	}
	commits := operationSteps(t, between(t, img.marks, "open-3", "open-4"), 1)
	if len(commits) != 300 {
		t.Fatalf("the commit phase ran %d steps, want 300 calls", len(commits))
	}
	for n, step := range commits {
		want := 1
		if (n+1)%20 == 0 {
			want = 8
		}
		if len(step) != want {
			t.Errorf("call %d ran %d operations, want %d", n+1, len(step), want)
		}
	}
	last := commits[len(commits)-1]
	if got := last[len(last)-1]; got != 405 {
		t.Errorf("the commit phase's last operation is %d, want 405", got)
	}
	if got := between(t, img.marks, "open-4", "file copy start"); len(got) != 0 {
		t.Errorf("the meta phase wrote the marks %q between its open and the copy", got)
	}
	tail := operationSteps(t, between(t, img.marks, "open-5", "open-6"), 406)
	if len(tail) != 50 || slices.ContainsFunc(tail, func(s []uint64) bool { return len(s) != 1 }) {
		t.Errorf("the rows-and-indexes phase ran %v without -sync, want 50 single operations", tail)
	}
	cascades := operationSteps(t, img.marks[slices.Index(img.marks, "open-6")+1:], 456)
	if len(cascades) != 30 || slices.ContainsFunc(cascades, func(s []uint64) bool { return len(s) != 1 }) {
		t.Errorf("the counters-and-cascades phase ran %v, want 30 single operations", cascades)
	}
	if _, err := os.Lstat(filepath.Join(img.dir, "filler")); err == nil {
		t.Error("the run without -sync left a filler")
	}

	before, err := os.ReadFile(storePath(img.dir))
	if err != nil {
		t.Fatal(err)
	}
	if err := checkImage(img); err != nil {
		t.Errorf("the run's own image fails: %v", err)
	}
	if after, err := os.ReadFile(storePath(img.dir)); err != nil || !bytes.Equal(before, after) {
		t.Errorf("the check changed the image's data file (%v)", err)
	}
}

func TestPayloadIsFixedBySeedAndOperation(t *testing.T) {
	for _, c := range []struct {
		i    uint64
		size int
	}{{1, 16}, {2, 3 << 10}, {3, 40 << 10}, {4, 16}, {50, 1 << 20}, {100, 1 << 20}, {101, 3 << 10}, {102, 40 << 10}} {
		if got := payloadSize(c.i); got != c.size {
			t.Errorf("payloadSize(%d) = %d, want %d", c.i, got, c.size)
		}
	}
	p := payload(1, 7, 3<<10)
	if len(p) != 3<<10 || binary.BigEndian.Uint64(p) != 7 {
		t.Fatalf("payload(1, 7) holds %d bytes starting %x, want 3 KiB starting with the operation", len(p), p[:8])
	}
	if !bytes.Equal(p, payload(1, 7, 3<<10)) {
		t.Error("the payload is not fixed by its seed and operation")
	}
	if bytes.Equal(p, payload(2, 7, 3<<10)) {
		t.Error("two seeds give operation 7 the same payload")
	}
	if got := payload(1, 7, 16); !bytes.Equal(got, p[:16]) {
		t.Error("a payload's bytes depend on its size")
	}
}

func TestDeletionsAreFixedByOperation(t *testing.T) {
	for _, c := range []struct {
		i      uint64
		update bool
		want   uint64 // the row deleted, 0 for none
	}{{7, true, 2}, {14, true, 9}, {8, true, 0}, {7, false, 0}, {21, false, 0}} {
		if got := deletes(c.i, c.update); got != c.want {
			t.Errorf("deletes(%d, update %v) = %d, want %d", c.i, c.update, got, c.want)
		}
	}
}

func TestRecoveryOracleRefusesAnUnrecoverableImage(t *testing.T) {
	recovery := phaseNamed(t, "commit").oracle
	img := runNewStore(t)
	if err := recovery.check(img); err != nil {
		t.Fatalf("a whole store fails recovery: %v", err)
	}
	if err := recovery.check(image{dir: t.TempDir()}); err != nil {
		t.Errorf("an image with no data file fails recovery: %v", err)
	}
	f, err := os.OpenFile(storePath(img.dir), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(make([]byte, 8<<10), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(storePath(img.dir))
	if err != nil {
		t.Fatal(err)
	}
	if err := recovery.check(img); err == nil {
		t.Error("a store with both meta pages zeroed passes recovery")
	}
	if after, err := os.ReadFile(storePath(img.dir)); err != nil || !bytes.Equal(before, after) {
		t.Errorf("recovery wrote the image's data file (%v)", err)
	}
}

func TestRedControlsAreTheTagsList(t *testing.T) {
	var flags []string
	for _, r := range redControls {
		flags = append(flags, r.flag)
	}
	if want := []string{"red-publish", "red"}; !slices.Equal(flags, want) {
		t.Errorf("red controls %q, want %q", flags, want)
	}
}

// TestMarkOpenCountsTheOpens pins the open number in the open marks.
func TestMarkOpenCountsTheOpens(t *testing.T) {
	var out bytes.Buffer
	w := &workload{out: &out}
	for range 3 {
		if err := w.markOpen(); err != nil {
			t.Fatal(err)
		}
	}
	var want strings.Builder
	for n := 1; n <= 3; n++ {
		want.WriteString("open-" + strconv.Itoa(n) + "\n")
	}
	if out.String() != want.String() {
		t.Errorf("marks %q, want %q", out.String(), want.String())
	}
}

func TestCounterOracleReadsTheTotal(t *testing.T) {
	counters := phaseNamed(t, "counters-and-cascades").oracle
	img := runWorkload(t)
	if err := counters.check(img); err != nil {
		t.Fatalf("the whole workload's image fails the counter check: %v", err)
	}
	if err := counters.check(image{dir: t.TempDir()}); err != nil {
		t.Errorf("an image with no data file fails the counter check: %v", err)
	}
	total, err := storedCount(img.dir)
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(len(storedRows(485))); total != want {
		t.Errorf("count's total is %d, want %d rows left by the schedule", total, want)
	}
	f, err := os.OpenFile(storePath(img.dir), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(make([]byte, 8<<10), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := counters.check(img); err == nil {
		t.Error("a store with both meta pages zeroed passes the counter check")
	}
}

// storedRows answers the operations of 1 to last whose row the deletion
// schedule leaves, every operation's Update deleting as deletes says.
func storedRows(last uint64) []uint64 {
	gone := map[uint64]bool{}
	for i := uint64(1); i <= last; i++ {
		if d := deletes(i, !inGroup(i)); d != 0 {
			gone[d] = true
		}
	}
	var out []uint64
	for i := uint64(1); i <= last; i++ {
		if !gone[i] {
			out = append(out, i)
		}
	}
	return out
}

// inGroup reports whether operation i ran in one of the commit phase's
// Batch groups: calls are numbered from 1, every twentieth a group of
// eight operations.
func inGroup(i uint64) bool {
	op := uint64(0)
	for call := 1; call <= commitCalls; call++ {
		n := uint64(1)
		if call%groupEvery == 0 {
			n = groupSize
		}
		if i <= op+n {
			return n == groupSize
		}
		op += n
	}
	return false
}

func TestPartsAreTwoChildrenPerOperation(t *testing.T) {
	keys := partKeys(7)
	if len(keys) != 2 || bytes.Equal(keys[0], keys[1]) {
		t.Fatalf("partKeys(7) = %x, want two keys", keys)
	}
	row := binary.BigEndian.AppendUint64(nil, 7)
	for _, k := range keys {
		if !bytes.HasPrefix(k, row) || len(k) == len(row) {
			t.Errorf("part key %x does not extend its operation's row key %x", k, row)
		}
	}
}
