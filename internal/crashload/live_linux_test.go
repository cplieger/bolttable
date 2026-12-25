package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// The Live phases' operations as the tests read them: live-open's two
// opens each run the hook's operation, the second then liveOps more;
// live-close runs liveOps and the pinned one; live-reopen's open and each
// of its liveReopens reopens run the hook's operation, then liveOps.
const (
	liveOpenFirst   = fencedOp + liftedOps + 1
	liveCloseFirst  = liveOpenFirst + 2 + liveOps
	liveReopenFirst = liveCloseFirst + liveOps + 1
)

// recordCauses records the cause of every Live open the workload makes
// for the rest of the test.
func recordCauses(t *testing.T) *[]bolttable.OpenCause {
	t.Helper()
	var (
		mu     sync.Mutex
		causes []bolttable.OpenCause
	)
	prev := liveOpenHook
	liveOpenHook = func(c bolttable.OpenCause) {
		mu.Lock()
		defer mu.Unlock()
		causes = append(causes, c)
	}
	t.Cleanup(func() { liveOpenHook = prev })
	return &causes
}

// singleSteps fails the test unless steps are n steps of one operation.
func singleSteps(t *testing.T, what string, steps [][]uint64, n int) {
	t.Helper()
	if len(steps) != n || slices.ContainsFunc(steps, func(s []uint64) bool { return len(s) != 1 }) {
		t.Errorf("%s ran %v, want %d single acknowledged operations", what, steps, n)
	}
}

// firstAttempt fails the test unless the first attempt of an open's marks
// is the open's first, naming the operation i alone.
func firstAttempt(t *testing.T, marks []string, i uint64) {
	t.Helper()
	as := attemptMarks(t, marks)
	if len(as) == 0 || as[0].verb != "attempt" || as[0].n != 1 || !slices.Equal(as[0].ops, []uint64{i}) {
		t.Errorf("the open's first attempt is %+v, want attempt 1 of the hook's operation %d", as, i)
	}
}

func TestLiveOpenPhaseRetriesAFailedHook(t *testing.T) {
	causes := recordCauses(t)
	img := runWorkload(t)
	failed := between(t, img.marks, "open-11", "open-12")
	singleSteps(t, "the open whose hook failed", operationSteps(t, failed, liveOpenFirst), 1)
	firstAttempt(t, failed, liveOpenFirst)
	retried := between(t, img.marks, "open-12", "open-13")
	singleSteps(t, "the retried open", operationSteps(t, retried, liveOpenFirst+1), 1+liveOps)
	firstAttempt(t, retried, liveOpenFirst+1)
	if got := (*causes)[2:4]; !slices.Equal(got, []bolttable.OpenCause{bolttable.OpenStart, bolttable.OpenStart}) {
		t.Errorf("live-open's opens had the causes %v, want two Opens", got)
	}
	got, err := readBack(img)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := got.present[liveOpenFirst]; !ok {
		t.Errorf("the failed open's hook operation %d is absent: a hook's committed write is lost", liveOpenFirst)
	}
}

func TestLiveClosePhaseDrainsAPin(t *testing.T) {
	causes := recordCauses(t)
	img := runWorkload(t)
	singleSteps(t, "live-close", operationSteps(t, between(t, img.marks, "open-13", "open-14"), liveCloseFirst), liveOps+1)
	if got := (*causes)[4]; got != bolttable.OpenStart {
		t.Errorf("live-close's open had the cause %v, want an Open", got)
	}
	got, err := readBack(img)
	if err != nil {
		t.Fatal(err)
	}
	if pinned := uint64(liveCloseFirst + liveOps); !got.rows[pinned] {
		t.Errorf("the pinned operation %d's row is absent after the Live's close", pinned)
	}
}

func TestLiveReopenPhaseRunsItsHooksAtEachOpen(t *testing.T) {
	causes := recordCauses(t)
	img := runWorkload(t)
	at := slices.Index(img.marks, "open-14")
	if at < 0 {
		t.Fatal("no open-14 mark")
	}
	// The clear phase's first fill opens the store before its start mark.
	end := slices.Index(img.marks, markFill(1, "start")) - 1
	if end <= at || !strings.HasPrefix(img.marks[end], "open-") {
		t.Fatalf("no open before the clear phase's first fill in %v", img.marks[at:])
	}
	segs := segments(img.marks[at:end])
	if len(segs) != liveReopens+1 {
		t.Fatalf("live-reopen made %d opens, want %d", len(segs), liveReopens+1)
	}
	for k, seg := range segs {
		first := uint64(liveReopenFirst + k*(1+liveOps))
		singleSteps(t, fmt.Sprintf("open %d of live-reopen", k+1), operationSteps(t, seg, first), 1+liveOps)
		firstAttempt(t, seg, first)
	}
	want := []bolttable.OpenCause{bolttable.OpenStart}
	for range liveReopens {
		want = append(want, bolttable.OpenReopen)
	}
	if got := (*causes)[5:]; !slices.Equal(got, want) {
		t.Errorf("live-reopen's opens had the causes %v, want %v", got, want)
	}
	if last := operationSteps(t, segs[len(segs)-1], lastOp-liveOps); last[len(last)-1][0] != lastOp {
		t.Errorf("the run's last operation is %d, want %d", last[len(last)-1][0], lastOp)
	}
	lock, err := bolttable.TryLockPath(storePath(img.dir), nil)
	if err != nil {
		t.Fatalf("the Live's close left the lease held: %v", err)
	}
	if err := lock.Release(); err != nil {
		t.Fatal(err)
	}
	if err := checkImage(img); err != nil {
		t.Errorf("the run's own image fails: %v", err)
	}
}

// fakeSuite answers every line the workload w writes, recording them;
// on fault-arm it has Faults.AfterMeta fence the fenced operation, as the
// device's failed meta write does, and on fault-clear it stops.
type fakeSuite struct {
	mu    sync.Mutex
	lines []string
}

func newFakeSuite(t *testing.T, w *workload) *fakeSuite {
	t.Helper()
	suiteR, workloadW := io.Pipe()
	workloadR, suiteW := io.Pipe()
	w.out, w.in, w.sync = workloadW, bufio.NewReader(workloadR), true
	f := &fakeSuite{}
	go func() {
		sc := bufio.NewScanner(suiteR)
		for sc.Scan() {
			line := sc.Text()
			f.mu.Lock()
			f.lines = append(f.lines, line)
			f.mu.Unlock()
			switch {
			case strings.HasPrefix(line, "fault-arm "):
				w.fenceOp = fencedOp
			case line == "fault-clear":
				w.fenceOp = 0
			}
			if _, err := io.WriteString(suiteW, "ok\n"); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { _ = suiteW.Close(); _ = workloadW.Close() })
	return f
}

func (f *fakeSuite) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.lines)
}

// withMetaExtents has the workload report extents as the meta pages'.
func withMetaExtents(t *testing.T, extents []string) {
	t.Helper()
	prev := metaExtents
	metaExtents = func(string) ([]string, error) { return extents, nil }
	t.Cleanup(func() { metaExtents = prev })
}

func TestMetaFaultRunArmsClearsAndRemounts(t *testing.T) {
	img := runNewStore(t)
	withMetaExtents(t, []string{"2048+8", "2056+8"})
	causes := recordCauses(t)
	w := &workload{dir: img.dir, seed: 1, opens: 2}
	f := newFakeSuite(t, w)
	if err := runWriteFence(w); err != nil {
		t.Fatal(err)
	}
	lines := f.seen()
	arm := slices.Index(lines, "fault-arm 2048+8 2056+8")
	if arm < 0 || lines[arm+1] != fmt.Sprintf("start-%d", fencedOp) {
		t.Fatalf("no fault-arm of the meta extents just before operation %d starts: %q", fencedOp, lines)
	}
	answered := slices.Index(lines, fmt.Sprintf("unknown-%d", fencedOp))
	if answered < arm || lines[answered+1] != "fault-clear" {
		t.Fatalf("the fault is not cleared right after operation %d answers unknown: %q", fencedOp, lines[arm:])
	}
	if got := *causes; !slices.Equal(got, []bolttable.OpenCause{bolttable.OpenStart, bolttable.OpenReopen}) {
		t.Errorf("the meta-fault run's Live opens had the causes %v, want an Open, then the Reopen", got)
	}
	remount := slices.Index(lines, "remount")
	if remount < 0 {
		t.Fatalf("no remount line: %q", lines[answered:])
	}
	if got := lines[remount-1]; got != fmt.Sprintf("ack-%d", fencedOp+liftedOps) {
		t.Errorf("the remount follows %q, want the reopen's last answer, after the close", got)
	}
	singleSteps(t, "the reopen", operationSteps(t, lines[answered+3:remount], fencedOp+1), liftedOps)
	if got := lines[remount+1:]; !slices.Equal(got, []string{"open-5"}) {
		t.Errorf("after the remount the workload wrote %q, want the cold open's mark alone", got)
	}
	if err := checkImage(image{dir: img.dir, seed: 1, marks: slices.DeleteFunc(append(slices.Clone(img.marks), lines...), isCommandLine)}); err != nil {
		t.Errorf("the run's own image fails: %v", err)
	}
}

func isCommandLine(line string) bool {
	verb, _, _ := strings.Cut(line, " ")
	return isCommand(verb)
}

func TestMetaFaultRunFindsALostAck(t *testing.T) {
	img := runNewStore(t)
	withMetaExtents(t, []string{"2048+16"})
	w := &workload{dir: img.dir, seed: 1, opens: 2}
	lost := uint64(fencedOp + 1)
	lostErr := make(chan error, 1)
	suiteR, workloadW := io.Pipe()
	workloadR, suiteW := io.Pipe()
	w.out, w.in, w.sync = workloadW, bufio.NewReader(workloadR), true
	go func() {
		// The remount finds a device that lost an acknowledged commit.
		sc := bufio.NewScanner(suiteR)
		for sc.Scan() {
			switch sc.Text() {
			case "fault-arm 2048+16":
				w.fenceOp = fencedOp
			case "fault-clear":
				w.fenceOp = 0
			case "remount":
				lostErr <- loseOperation(img.dir, lost)
			}
			if _, err := io.WriteString(suiteW, "ok\n"); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { _ = suiteW.Close(); _ = workloadW.Close() })
	err := runWriteFence(w)
	if lerr := <-lostErr; lerr != nil {
		t.Fatalf("losing operation %d: %v", lost, lerr)
	}
	if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("operation %d", lost)) {
		t.Errorf("a cold open missing acknowledged operation %d answered %v", lost, err)
	}
}

// loseOperation removes operation i wholly from the closed store in dir,
// as a device that lost its commit would.
func loseOperation(dir string, i uint64) error {
	w := &workload{out: io.Discard, dir: dir}
	s, err := w.open()
	if err != nil {
		return err
	}
	return closing(s, s.db.Update(context.Background(), func(tx *bolttable.Tx) error { return deleteOperation(tx, s.t, i) }))
}

func TestMetaFaultRunFailsAnotherAnswer(t *testing.T) {
	img := runNewStore(t)
	withMetaExtents(t, []string{"2048+16"})
	w := &workload{dir: img.dir, seed: 1, opens: 2}
	suiteR, workloadW := io.Pipe()
	workloadR, suiteW := io.Pipe()
	w.out, w.in, w.sync = workloadW, bufio.NewReader(workloadR), true
	go func() {
		// A device that never fails the meta write: the call is acknowledged.
		sc := bufio.NewScanner(suiteR)
		for sc.Scan() {
			if _, err := io.WriteString(suiteW, "ok\n"); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { _ = suiteW.Close(); _ = workloadW.Close() })
	err := runWriteFence(w)
	if want := fmt.Sprintf("operation %d's fenced commit answered %s", fencedOp, acked); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("a meta fault whose operation was acknowledged answered %v, want a workload defect saying %q", err, want)
	}
}

func TestRedRunFencesWithoutTheMetaFault(t *testing.T) {
	img := runNewStore(t)
	withMetaExtents(t, []string{"2048+16"})
	w := &workload{dir: img.dir, seed: 1, opens: 2}
	t.Cleanup(w.applyControls([]string{"red"}))
	f := newFakeSuite(t, w)
	if err := runWriteFence(w); err != nil {
		t.Fatalf("the write-fence phase under the engine's NoSync: %v", err)
	}
	lines := f.seen()
	if i := slices.IndexFunc(lines, isCommandLine); i >= 0 {
		t.Errorf("the -red run wrote the suite command %q, want no meta fault and no remount", lines[i])
	}
	if !slices.Contains(lines, fmt.Sprintf("unknown-%d", fencedOp)) {
		t.Errorf("operation %d did not answer unknown under Faults.AfterMeta: %q", fencedOp, lines)
	}
}

func TestOnlyTheEngineNoSyncControlDropsTheMetaFault(t *testing.T) {
	for _, c := range []struct {
		flags     []string
		metaFault bool
	}{
		{flags: nil, metaFault: true},
		{flags: []string{"red-publish"}, metaFault: true},
		{flags: []string{"red"}, metaFault: false},
	} {
		w := &workload{sync: true}
		restore := w.applyControls(c.flags)
		t.Cleanup(restore)
		if got := w.metaFault(); got != c.metaFault {
			t.Errorf("a -sync run with the controls %q has metaFault %v, want %v", c.flags, got, c.metaFault)
		}
		restore()
		if !w.metaFault() {
			t.Errorf("a -sync run whose controls %q were restored has no meta fault", c.flags)
		}
	}
	if (&workload{}).metaFault() {
		t.Error("a run without -sync has the meta fault, want Faults.AfterMeta")
	}
}

func TestColdOpenFindsEveryAck(t *testing.T) {
	img := runWorkload(t)
	w := &workload{out: io.Discard, dir: img.dir, seed: 1}
	m := markedOf(img.marks)
	for _, i := range workloadOps() {
		if m.answer[i] == markAcked {
			w.acked = append(w.acked, i)
		}
	}
	if err := w.coldOpen(); err != nil {
		t.Fatalf("the cold open of the whole run's store: %v", err)
	}
	w.acked = append(w.acked, lastOp+1)
	if err := w.coldOpen(); err == nil || !strings.Contains(err.Error(), strconv.Itoa(lastOp+1)) {
		t.Errorf("a cold open missing acknowledged operation %d answered %v", lastOp+1, err)
	}
}

func TestExtentsClipToTheMetaPages(t *testing.T) {
	const page = 4096
	for _, c := range []struct {
		name    string
		extents []fiemapExtent
		want    []string
		fail    string
	}{
		{name: "one extent past the meta pages", extents: []fiemapExtent{{logical: 0, physical: 1 << 20, length: 64 << 10, flags: fiemapExtentLast}}, want: []string{"2048+16"}},
		{name: "two extents", extents: []fiemapExtent{{logical: 0, physical: 1 << 20, length: page}, {logical: page, physical: 2 << 20, length: 3 * page, flags: fiemapExtentLast}}, want: []string{"2048+8", "4096+8"}},
		{name: "an extent starting inside a page", extents: []fiemapExtent{{logical: 0, physical: 1 << 20, length: page + 512}, {logical: page + 512, physical: 3 << 20, length: page, flags: fiemapExtentLast}}, want: []string{"2048+9", "6144+7"}},
		{name: "a hole", extents: []fiemapExtent{{logical: page, physical: 1 << 20, length: page, flags: fiemapExtentLast}}, fail: "not mapped"},
		{name: "a delayed allocation", extents: []fiemapExtent{{logical: 0, physical: 0, length: 2 * page, flags: fiemapExtentLast | fiemapExtentDelalloc}}, fail: "flags"},
		{name: "an unaligned extent", extents: []fiemapExtent{{logical: 0, physical: 1<<20 + 100, length: 2 * page, flags: fiemapExtentLast}}, fail: "sector"},
		{name: "no extent", fail: "not mapped"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := sectorExtents(c.extents, 2*page)
			switch {
			case c.fail != "" && (err == nil || !strings.Contains(err.Error(), c.fail)):
				t.Errorf("answered %q, %v; want a failure naming %q", got, err, c.fail)
			case c.fail == "" && (err != nil || !slices.Equal(got, c.want)):
				t.Errorf("answered %q, %v; want %q", got, err, c.want)
			}
		})
	}
}

// TestMetaExtentsAreTheMetaPages reads a synced file's first two pages
// through FIEMAP, where the filesystem answers it.
func TestMetaExtentsAreTheMetaPages(t *testing.T) {
	dir := t.TempDir()
	path := storePath(dir)
	page := os.Getpagesize()
	if err := os.WriteFile(path, make([]byte, 3*page), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := fileMetaExtents(path)
	if errors.Is(err, errNoFiemap) {
		t.Skipf("the filesystem of %s answers no FIEMAP: %v", dir, err)
	}
	if err != nil {
		t.Fatal(err)
	}
	var sectors uint64
	for _, e := range got {
		_, n, ok := strings.Cut(e, "+")
		k, perr := strconv.ParseUint(n, 10, 64)
		if !ok || perr != nil {
			t.Fatalf("extent %q is not start+count", e)
		}
		sectors += k
	}
	if want := uint64(2 * page / 512); sectors != want {
		t.Errorf("the extents %q cover %d sectors, want the two meta pages' %d", got, sectors, want)
	}
}

// TestMetaWritebackFailureReopen runs phase 5's meta-fault run on the
// suite's logged ext4 device: the workload checks every acknowledged
// operation after its cold open, and every image replayed from the run
// must pass the check. It needs root and the suite's kernel targets.
func TestMetaWritebackFailureReopen(t *testing.T) {
	if missing := theHost.missing(t.Context()); len(missing) != 0 {
		t.Skipf("the crash suite needs %s on this host", strings.Join(missing, ", "))
	}
	if len(missingPhases()) != 0 {
		t.Fatalf("the phases %v are not built", missingPhases())
	}
	asChild(t, "")
	dir, err := os.MkdirTemp("", "crashload")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
	defer cancel()
	rc, out := runSections(t, ctx, dir, sections{seed: seeds[0], oneSeed: true})
	if rc != 0 || len(errorLines(out)) != 0 {
		t.Errorf("the meta-fault run answered %d:\n%s", rc, strings.Join(errorLines(out), "\n"))
	}
}
