package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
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
	return image{dir: w.dir, seed: w.seed, marks: strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")}
}

// The workload's operations without -sync: the commit phase's 405,
// rows-and-indexes' 50 and counters-and-cascades' 30, then the sequences
// and stamp phases' up to beforeFence; the write-fence phase's from
// fenceBase, then the Live phases' up to lastOp, the whole run's last.
// maxSyncOps bounds the phases before the write fence with -sync, whose
// rows-and-indexes phase runs up to failureTries failing operations.
const (
	beforeFence = commitOps + tailOps + cascadeOps + sequenceOps + stampOps
	maxSyncOps  = beforeFence + failureTries
	lastOp      = liveReopenFirst + (liveReopens+1)*(1+liveOps) - 1
)

// workloadOps answers every operation the run without -sync starts, in
// order.
func workloadOps() []uint64 {
	var ops []uint64
	for i := uint64(1); i <= beforeFence; i++ {
		ops = append(ops, i)
	}
	for i := uint64(fenceBase + 1); i <= lastOp; i++ {
		ops = append(ops, i)
	}
	return ops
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

// outcomes answers marks without their attempt and commit marks, which
// the writer interleaves with the starts and answers.
func outcomes(marks []string) []string {
	return slices.DeleteFunc(slices.Clone(marks), func(m string) bool {
		return strings.HasPrefix(m, "attempt ") || strings.HasPrefix(m, "commit ")
	})
}

// operationSteps reads marks as steps whose operations are numbered from
// first: one operation's start then its ack, or a group's starts then
// their acks in the same order. It answers each step's operations.
func operationSteps(t *testing.T, marks []string, first uint64) [][]uint64 {
	t.Helper()
	marks = outcomes(marks)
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
	if want := []string{"open-1", "open-2", "open-3", "open-4", "open-5", "open-6", "open-7", "open-8", "open-9", "open-10", "open-11", "open-12", "open-13", "open-14", "open-15", "open-16", "open-17", "open-18", "open-19", "open-20", "open-21", "open-22"}; !slices.Equal(opens, want) {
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
	if got := outcomes(between(t, img.marks, "open-4", "file copy start")); len(got) != 0 {
		t.Errorf("the meta phase wrote the marks %q between its open and the copy", got)
	}
	tail := operationSteps(t, between(t, img.marks, "open-5", "open-6"), 406)
	if len(tail) != 50 || slices.ContainsFunc(tail, func(s []uint64) bool { return len(s) != 1 }) {
		t.Errorf("the rows-and-indexes phase ran %v without -sync, want 50 single operations", tail)
	}
	cascades := operationSteps(t, between(t, img.marks, "open-6", "open-7"), 456)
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
	if want := int64(len(storedRows(fenceBase+10, fenceBase+20, fenceBase+30))); total != want {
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

// storedRows answers the run's operations whose row the deletion
// schedule leaves, every operation but the failed ones committing and
// its Update deleting as deletes says.
func storedRows(failed ...uint64) []uint64 {
	gone := map[uint64]bool{}
	for _, i := range failed {
		gone[i] = true
	}
	for _, i := range workloadOps() {
		if d := deletes(i, !inGroup(i)); d != 0 && !slices.Contains(failed, i) {
			gone[d] = true
		}
	}
	var out []uint64
	for _, i := range workloadOps() {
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

func TestGroupedIsTheCommitPhasesSchedule(t *testing.T) {
	for i := uint64(1); i <= commitOps+50; i++ {
		if grouped(i) != inGroup(i) {
			t.Errorf("grouped(%d) = %v, want %v", i, grouped(i), inGroup(i))
		}
		first, last := groupOf(i)
		if grouped(i) && (last-first+1 != groupSize || !grouped(first) || !grouped(last) || grouped(first-1) || grouped(last+1)) {
			t.Errorf("groupOf(%d) = %d..%d, want its group of %d", i, first, last, groupSize)
		}
	}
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

// damage changes the image's store through a writable open of the
// workload's schema, as no workload operation would.
func damage(t *testing.T, img image, fn func(tx *bolttable.Tx, tb *tables) error) {
	t.Helper()
	w := &workload{out: &bytes.Buffer{}, dir: img.dir}
	s, err := w.open()
	if err != nil {
		t.Fatal(err)
	}
	if err := closing(s, s.db.Update(context.Background(), func(tx *bolttable.Tx) error { return fn(tx, s.t) })); err != nil {
		t.Fatal(err)
	}
}

// withMarks answers img with marks changed by fn.
func withMarks(img image, fn func(marks []string) []string) image {
	img.marks = fn(slices.Clone(img.marks))
	return img
}

func TestRowsOracleJudgesPresenceAndWholeness(t *testing.T) {
	rows := phaseNamed(t, "rows-and-indexes").oracle
	if err := rows.check(image{dir: t.TempDir(), seed: 1}); err != nil {
		t.Errorf("an image with no data file fails the rows check: %v", err)
	}
	const last = lastOp
	for _, c := range []struct {
		change func(t *testing.T, img image) image
		want   string // a part of the failure; empty for a pass
		name   string
	}{
		{name: "the whole workload", change: func(_ *testing.T, img image) image { return img }},
		{name: "an unanswered last operation absent", change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error { return deleteOperation(tx, tb, last) })
			return withMarks(img, func(m []string) []string { return m[:slices.Index(m, fmt.Sprintf("ack-%d", last))] })
		}},
		{name: "an acknowledged operation absent", want: fmt.Sprintf("operation %d", last), change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error { return deleteOperation(tx, tb, last) })
			return img
		}},
		{name: "an acknowledged operation without its row", want: fmt.Sprintf("operation %d", last), change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error { _, err := tb.rows.Delete(tx, last); return err })
			return img
		}},
		{name: "a failed operation present", want: fmt.Sprintf("operation %d", last), change: func(_ *testing.T, img image) image {
			return withMarks(img, func(m []string) []string {
				m[slices.Index(m, fmt.Sprintf("ack-%d", last))] = fmt.Sprintf("failed-%d", last)
				return m
			})
		}},
		{name: "an operation with no start mark present", want: fmt.Sprintf("operation %d", last), change: func(_ *testing.T, img image) image {
			return withMarks(img, func(m []string) []string { return m[:slices.Index(m, fmt.Sprintf("start-%d", last))] })
		}},
		{name: "an earlier operation unanswered", want: "unanswered", change: func(_ *testing.T, img image) image {
			return withMarks(img, func(m []string) []string {
				return slices.DeleteFunc(m, func(s string) bool { return s == fmt.Sprintf("ack-%d", last-1) })
			})
		}},
		{name: "a row without one of its parts", want: "part", change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error { _, err := tb.parts.Delete(tx, partKeys(last)[1]); return err })
			return img
		}},
		{name: "a row with another payload", want: "payload", change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error {
				p := payload(2, last, payloadSize(last))
				return tb.rows.Put(tx, last, &p)
			})
			return img
		}},
		{name: "a deleted row's part left", want: "part", change: func(t *testing.T, img image) image {
			gone := uint64(0)
			for i := uint64(last); i > 5 && gone == 0; i-- {
				gone = deletes(i, !inGroup(i))
			}
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error {
				part := payload(1, gone, payloadSize(gone))[:tagSize]
				return tb.parts.Put(tx, partKeys(gone)[0], &part)
			})
			return img
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			img := c.change(t, runWorkload(t))
			err := rows.check(img)
			switch {
			case c.want == "" && err != nil:
				t.Errorf("the image fails: %v", err)
			case c.want != "" && err == nil:
				t.Error("the image passes")
			case c.want != "" && !strings.Contains(err.Error(), c.want):
				t.Errorf("the failure %q does not name %q", err, c.want)
			}
		})
	}
}

func TestRecoveryOracleKeepsThePresentOperations(t *testing.T) {
	recovery := phaseNamed(t, "commit").oracle
	img := runWorkload(t)
	if err := recovery.check(img); err != nil {
		t.Fatalf("the whole workload fails recovery: %v", err)
	}
	if err := recovery.check(withMarks(img, func(m []string) []string {
		return slices.DeleteFunc(m, func(s string) bool { return s == fmt.Sprintf("ack-%d", lastOp) })
	})); err != nil {
		t.Errorf("an unanswered last operation fails recovery: %v", err)
	}
}

func TestRecoveryKeepsThePresentSetAndTotal(t *testing.T) {
	found := stored{present: map[uint64]logged{1: {key: 1, stamp: 10}, 2: {key: 2, stamp: 11}}, total: 2}
	for _, c := range []struct {
		recovered stored
		name      string
		fails     bool
	}{
		{name: "the same", recovered: stored{present: map[uint64]logged{1: {key: 1, stamp: 10}, 2: {key: 2, stamp: 11}}, total: 2}},
		{name: "an operation lost", fails: true, recovered: stored{present: map[uint64]logged{1: {key: 1, stamp: 10}}, total: 2}},
		{name: "an operation invented", fails: true, recovered: stored{present: map[uint64]logged{1: {key: 1, stamp: 10}, 2: {key: 2, stamp: 11}, 3: {key: 3, stamp: 12}}, total: 2}},
		{name: "a log row moved", fails: true, recovered: stored{present: map[uint64]logged{1: {key: 1, stamp: 10}, 2: {key: 3, stamp: 11}}, total: 2}},
		{name: "another total", fails: true, recovered: stored{present: map[uint64]logged{1: {key: 1, stamp: 10}, 2: {key: 2, stamp: 11}}, total: 1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := recoveredAs(found, c.recovered); (err != nil) != c.fails {
				t.Errorf("recoveredAs = %v, want a failure %v", err, c.fails)
			}
		})
	}
}

func TestCheckVerbTakesTheSeed(t *testing.T) {
	img := runWorkload(t)
	marks := filepath.Join(t.TempDir(), "marks")
	if err := os.WriteFile(marks, []byte(strings.Join(img.marks, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	if rc := realMain([]string{"check", "-dir", img.dir, "-marks", marks}, nil, &bytes.Buffer{}, &stderr); rc != 2 {
		t.Errorf("check with no -seed = %d, want 2", rc)
	}
	if rc := realMain([]string{"check", "-dir", img.dir, "-marks", marks, "-seed", "1"}, nil, &bytes.Buffer{}, &stderr); rc != 0 {
		t.Errorf("check -seed 1 = %d: %s", rc, stderr.String())
	}
	if rc := realMain([]string{"check", "-dir", img.dir, "-marks", marks, "-seed", "2"}, nil, &bytes.Buffer{}, &stderr); rc != 1 {
		t.Errorf("check under another seed = %d, want 1", rc)
	}
}
