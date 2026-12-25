package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

// suiteSteps names every step a run takes, in order, and every teardown,
// which shares the name of the step it undoes; a step renamed in the
// suite no longer fails here, which TestSuiteTearsDownAfterEveryFailedStep
// sees as a suite that passed.
var suiteSteps = []string{
	"remove leftovers", "backing files", "format", "baseline", "data loop device", "log loop device",
	"log-writes target", "fault target", "mount", "workload", "unmount", "remove the fault target",
	"remove the log-writes target", "detach loop devices", "read the log", "replay", "remove the backing files",
}

// leftovers lists the state carrying the suite's prefix in work: mounts
// under it, device-mapper targets and loop devices over its files.
func leftovers(ctx context.Context, work, prefix string) ([]string, error) {
	all, err := mountPoints()
	if err != nil {
		return nil, err
	}
	mounts := slices.DeleteFunc(all, func(m string) bool { return m != work && !strings.HasPrefix(m, work+"/") })
	targets, err := prefixedTargets(ctx, prefix)
	if err != nil {
		return nil, err
	}
	loops, err := prefixedLoops(ctx, work, prefix)
	if err != nil {
		return nil, err
	}
	var left []string
	for _, m := range mounts {
		left = append(left, "mount "+m)
	}
	for _, t := range targets {
		left = append(left, "target "+t)
	}
	for _, l := range loops {
		left = append(left, "loop "+l)
	}
	return left, nil
}

// fakeHost models the kernel state the suite changes: loop devices over
// files, device-mapper targets and mounts, stacked as the kernel stacks
// them, with every path resolved as the kernel reports it. Removing a
// log-writes target writes its log to the log device's file, holding one
// data write and every mark the suite sent to that target and the
// kernel's end mark, as the kernel's target does at its removal; cutLog
// leaves the end mark out, as a log device that filled does.
type fakeHost struct {
	mu      sync.Mutex
	nextDev int
	loops   map[string]string // device -> backing file
	targets map[string]string // name -> table
	marks   map[string][]string
	mounts  map[string][]string // mount point -> devices, the top last
	loads   []string            // every table loaded into a live target
	mounted []string            // every mount, in order
	cmds    []string
	ends    []time.Time // each command's context deadline, beside cmds
	starts  []time.Time // when each command ran, beside cmds
	cutLog  bool
	// at, when set, runs before each command; an error fails it.
	at func(cmd string) error
}

func newFakeHost(t *testing.T) *fakeHost {
	t.Helper()
	f := &fakeHost{loops: map[string]string{}, targets: map[string]string{}, marks: map[string][]string{}, mounts: map[string][]string{}}
	prev := theHost
	theHost = host{command: f.command, mountinfo: f.mountinfo, missing: func(context.Context) []string { return nil }}
	t.Cleanup(func() { theHost = prev })
	return f
}

func (f *fakeHost) command(ctx context.Context, stdin, name string, args ...string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cmd := strings.Join(append([]string{name}, args...), " ")
	end, _ := ctx.Deadline()
	f.cmds, f.ends, f.starts = append(f.cmds, cmd), append(f.ends, end), append(f.starts, time.Now())
	if err := ctx.Err(); err != nil {
		return "", fmt.Errorf("%s: %w", cmd, err)
	}
	if f.at != nil {
		if err := f.at(cmd); err != nil {
			return "", err
		}
	}
	switch {
	case name == "mkfs.ext4":
		return "", nil
	case name == "losetup" && args[0] == "--find":
		file, err := filepath.EvalSymlinks(args[2])
		if err != nil {
			return "", err
		}
		dev := fmt.Sprintf("/dev/loop%d", f.nextDev)
		f.nextDev++
		f.loops[dev] = file
		return dev + "\n", nil
	case name == "losetup" && args[0] == "--detach":
		if _, ok := f.loops[args[1]]; !ok {
			return "", fmt.Errorf("losetup: %s: no such device", args[1])
		}
		delete(f.loops, args[1])
		return "", nil
	case name == "losetup" && args[0] == "--list":
		var out strings.Builder
		for _, dev := range slices.Sorted(maps.Keys(f.loops)) {
			fmt.Fprintf(&out, "%s %s\n", dev, f.loops[dev])
		}
		return out.String(), nil
	case name == "dmsetup" && args[0] == "create":
		if _, ok := f.targets[args[1]]; ok {
			return "", fmt.Errorf("dmsetup: %s exists", args[1])
		}
		f.targets[args[1]] = args[3]
		f.marks[args[1]] = nil
		return "", nil
	case name == "dmsetup" && args[0] == "remove":
		table, ok := f.targets[args[1]]
		if !ok {
			return "", fmt.Errorf("dmsetup: %s: no such device", args[1])
		}
		// A log device detached while the target held it is released, as
		// the kernel's lazy detach does, and keeps no log.
		if fields := strings.Fields(table); len(fields) == 5 && fields[2] == "log-writes" && f.loops[fields[4]] != "" {
			b := newLog().write(0, sectors(1, 'w'))
			for _, m := range f.marks[args[1]] {
				b.mark(m)
			}
			b.flush()
			log := b.cut()
			if !f.cutLog {
				log = b.bytes()
			}
			if err := os.WriteFile(f.loops[fields[4]], log, 0o600); err != nil {
				return "", err
			}
		}
		delete(f.targets, args[1])
		return "", nil
	case name == "dmsetup" && args[0] == "ls":
		if len(f.targets) == 0 {
			return "No devices found\n", nil
		}
		var out strings.Builder
		for _, n := range slices.Sorted(maps.Keys(f.targets)) {
			fmt.Fprintf(&out, "%s\t(253:0)\n", n)
		}
		return out.String(), nil
	case name == "dmsetup" && args[0] == "message":
		f.marks[args[1]] = append(f.marks[args[1]], args[4])
		return "", nil
	case name == "dmsetup" && args[0] == "load":
		f.loads = append(f.loads, stdin)
		return "", nil
	case name == "dmsetup" && args[0] == "resume":
		return "", nil
	case name == "mount":
		dev, dir := args[len(args)-2], args[len(args)-1]
		dir, err := filepath.EvalSymlinks(dir)
		if err != nil {
			return "", err
		}
		if len(f.mounts[dir]) > 0 {
			return "", fmt.Errorf("mount: %s busy", dir)
		}
		f.mounts[dir] = []string{dev}
		f.mounted = append(f.mounted, dev)
		return "", nil
	case name == "umount":
		stack := f.mounts[args[0]]
		if len(stack) == 0 {
			return "", fmt.Errorf("umount: %s: not mounted", args[0])
		}
		if f.mounts[args[0]] = stack[:len(stack)-1]; len(stack) == 1 {
			delete(f.mounts, args[0])
		}
		return "", nil
	}
	return "", fmt.Errorf("the fake host has no command %q", cmd)
}

func (f *fakeHost) mountinfo() (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out strings.Builder
	out.WriteString("22 1 8:1 / / rw,relatime - ext4 /dev/sda1 rw\n")
	for _, dir := range slices.Sorted(maps.Keys(f.mounts)) {
		for _, dev := range f.mounts[dir] {
			fmt.Fprintf(&out, "40 22 7:0 / %s rw,relatime - ext4 %s rw\n", strings.ReplaceAll(dir, " ", `\040`), dev)
		}
	}
	return out.String(), nil
}

// state answers what the fake still holds.
func (f *fakeHost) state() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var s []string
	for dev, file := range f.loops {
		s = append(s, "loop "+dev+" "+file)
	}
	for n := range f.targets {
		s = append(s, "target "+n)
	}
	for dir, stack := range f.mounts {
		for range stack {
			s = append(s, "mount "+dir)
		}
	}
	return s
}

// privateDir answers a new directory only this user can reach, with its
// symlinks resolved as the suite resolves its working directory.
func privateDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func runSuite(t *testing.T, ctx context.Context, work string) (int, string) {
	t.Helper()
	return runSections(t, ctx, work, sections{})
}

// runSections is runSuite over the sections sel selects.
func runSections(t *testing.T, ctx context.Context, work string, sel sections) (int, string) {
	t.Helper()
	var out bytes.Buffer
	rc := suite(ctx, work, sel, &out)
	return rc, out.String()
}

// withAllPhases fills every phase of the table with a run that marks its
// name and an oracle that passes, and removes the red controls, so the
// suite has nothing missing and nothing it must detect.
func withAllPhases(t *testing.T) {
	t.Helper()
	prevRed := redControls
	redControls = nil
	t.Cleanup(func() { redControls = prevRed })
	var phases []*phase
	for _, p := range phaseTable {
		phases = append(phases, &phase{name: p.name})
	}
	withPhases(t, phases...)
	for _, p := range phases {
		register(p.name, func(w *workload) error { return w.mark(p.name) }, oracleFunc(func(image) error { return nil }))
	}
}

func errorLines(out string) []string {
	var lines []string
	for l := range strings.SplitSeq(out, "\n") {
		if strings.HasPrefix(l, "::error") {
			lines = append(lines, l)
		}
	}
	return lines
}

func TestSuiteReportsMissingPhasesAndUndetectedRedControls(t *testing.T) {
	asChild(t, "exit=0")
	var missing []*phase
	for _, p := range phaseTable {
		missing = append(missing, &phase{name: p.name})
	}
	withPhases(t, missing...)
	f := newFakeHost(t)
	rc, out := runSuite(t, t.Context(), privateDir(t))
	if rc == 0 {
		t.Error("the suite passed with every required phase missing")
	}
	errs := errorLines(out)
	for _, p := range phaseTable {
		if !slices.ContainsFunc(errs, func(l string) bool { return strings.Contains(l, "required phase "+p.name+" is missing") }) {
			t.Errorf("no ::error names missing phase %s in %q", p.name, errs)
		}
	}
	for _, r := range redControls {
		if !slices.ContainsFunc(errs, func(l string) bool { return strings.Contains(l, "red control -"+r.flag+" passed every image") }) {
			t.Errorf("no ::error names red control %s in %q", r.flag, errs)
		}
	}
	for _, l := range errs {
		if !strings.Contains(l, "required phase") && !strings.Contains(l, "red control") {
			t.Errorf("unexpected failure %q", l)
		}
	}
	if s := f.state(); len(s) != 0 {
		t.Errorf("the suite left %v", s)
	}
}

// withRedControl replaces the red controls with one whose fault the
// scripted workload ignores, so its images fail only where a test plants
// a failing check.
func withRedControl(t *testing.T) string {
	t.Helper()
	const flag = "red-test"
	prev := redControls
	redControls = []redControl{{flag: flag, apply: func() func() { return func() {} }}}
	t.Cleanup(func() { redControls = prev })
	return flag
}

func TestSuiteStopsARedControlAtItsFirstFailingImage(t *testing.T) {
	asChild(t, "open-1;start-0;ack-0")
	withAllPhases(t)
	flag := withRedControl(t)
	prev := failStep
	failStep = "check"
	t.Cleanup(func() { failStep = prev })
	f := newFakeHost(t)
	rc, out := runSuite(t, t.Context(), privateDir(t))
	if rc != 0 {
		t.Fatalf("rc %d, want 0 with the control detected: %s", rc, out)
	}
	first := fmt.Sprintf("::notice title=crashload suite::red control -%s failed first at seed=%d entry=0/5 mark=\"\"\n", flag, seeds[0])
	if !strings.Contains(out, first) {
		t.Errorf("output lacks %q:\n%s", first, out)
	}
	// The fake's log holds five entries. The control's run stops at its
	// failing point 0; seed 1's own run then replays points 0 to 5.
	if n := strings.Count(out, fmt.Sprintf("point seed=%d entry=", seeds[0])); n != 1+6 {
		t.Errorf("seed %d replayed %d points, want 1 for the control and 6 for its run:\n%s", seeds[0], n, out)
	}
	if s := f.state(); len(s) != 0 {
		t.Errorf("the suite left %v", s)
	}
}

func TestSuiteFailsARedControlThatPassesEveryImage(t *testing.T) {
	asChild(t, "open-1;start-0;ack-0")
	withAllPhases(t)
	flag := withRedControl(t)
	f := newFakeHost(t)
	rc, out := runSuite(t, t.Context(), privateDir(t))
	if rc == 0 {
		t.Errorf("the suite passed with red control -%s undetected", flag)
	}
	want := "::error title=crashload suite::red control -" + flag + " passed every image"
	if errs := errorLines(out); len(errs) != 1 || errs[0] != want {
		t.Errorf("errors %q, want only %q", errs, want)
	}
	// An undetected control replays every point: twice seed 1's six.
	if n := strings.Count(out, fmt.Sprintf("point seed=%d entry=", seeds[0])); n != 2*6 {
		t.Errorf("seed %d replayed %d points, want 12:\n%s", seeds[0], n, out)
	}
	if strings.Contains(out, "failed first") {
		t.Errorf("an undetected control reported a failing image:\n%s", out)
	}
	if s := f.state(); len(s) != 0 {
		t.Errorf("the suite left %v", s)
	}
}

func TestSuiteRunsTheSectionsItsFlagsSelect(t *testing.T) {
	undetected := "::error title=crashload suite::red control -red-test passed every image"
	for _, c := range []struct {
		name   string
		sel    sections
		points map[int64]int // the points each seed replays
		red    bool          // the control ran, so its undetected run fails
	}{
		{name: "no flag runs the controls and every seed", points: map[int64]int{1: 12, 2: 6}, red: true},
		{name: "-seed 2 runs seed 2 alone", sel: sections{seed: 2, oneSeed: true}, points: map[int64]int{1: 0, 2: 6}},
		{name: "-seed 1 runs seed 1 alone", sel: sections{seed: 1, oneSeed: true}, points: map[int64]int{1: 6, 2: 0}},
		{name: "-controls-only runs the controls alone", sel: sections{controlsOnly: true}, points: map[int64]int{1: 6, 2: 0}, red: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			asChild(t, "open-1;start-0;ack-0")
			withAllPhases(t)
			withRedControl(t)
			f := newFakeHost(t)
			rc, out := runSections(t, t.Context(), privateDir(t), c.sel)
			if wantRC := map[bool]int{false: 0, true: 1}[c.red]; rc != wantRC {
				t.Errorf("rc %d, want %d:\n%s", rc, wantRC, out)
			}
			if got := slices.Contains(errorLines(out), undetected); got != c.red {
				t.Errorf("the control's failure reported %v, want %v:\n%s", got, c.red, out)
			}
			for seed, n := range c.points {
				if got := strings.Count(out, fmt.Sprintf("point seed=%d entry=", seed)); got != n {
					t.Errorf("seed %d replayed %d points, want %d:\n%s", seed, got, n, out)
				}
			}
			if s := f.state(); len(s) != 0 {
				t.Errorf("the suite left %v", s)
			}
		})
	}
}

func TestSuiteVerbRefusesBadSelections(t *testing.T) {
	for _, args := range [][]string{
		{"suite", "-work", t.TempDir(), "-seed", "1", "-controls-only"},
		{"suite", "-work", t.TempDir(), "-controls-only", "-seed", "2"},
		{"suite", "-work", t.TempDir(), "-seed", "3"},
		{"suite", "-work", t.TempDir(), "-seed", "0"},
	} {
		var stderr bytes.Buffer
		if rc := realMain(args, nil, &bytes.Buffer{}, &stderr); rc != 2 || !strings.Contains(stderr.String(), "usage:") {
			t.Errorf("%q = %d, %q, want 2 with the usage", args, rc, stderr.String())
		}
	}
}

func TestSuiteReplaysEveryEntry(t *testing.T) {
	asChild(t, "open-1;fault-arm 2048+8 4096+16;start-0;fault-clear;remount;ack-0")
	withAllPhases(t)
	f := newFakeHost(t)
	work := privateDir(t)
	rc, out := runSuite(t, t.Context(), work)
	if rc != 0 {
		t.Fatalf("rc %d: %s", rc, out)
	}
	// The fake's log: one write, the three marks, one flush, so each seed
	// replays points 0 to 5.
	for _, seed := range seeds {
		for p, mark := range []string{"", "", "open-1", "start-0", "ack-0", "ack-0"} {
			want := fmt.Sprintf("point seed=%d entry=%d/5 mark=%q ok", seed, p, mark)
			if !strings.Contains(out, want+"\n") {
				t.Errorf("output lacks %q:\n%s", want, out)
			}
		}
	}
	prefix := prefixOf(work)
	armed := fmt.Sprintf("0 2048 linear /dev/mapper/%[1]s-log 0\n2048 8 error\n2056 2040 linear /dev/mapper/%[1]s-log 2056\n4096 16 error\n4112 %[2]d linear /dev/mapper/%[1]s-log 4112\n", prefix, deviceSectors-4112)
	plain := fmt.Sprintf("0 %d linear /dev/mapper/%s-log 0\n", deviceSectors, prefix)
	if len(f.loads) < 2 || f.loads[0] != armed || f.loads[1] != plain {
		t.Errorf("tables loaded %q, want the armed then the plain table", f.loads)
	}
	if n := strings.Count(strings.Join(f.mounted, " "), "/dev/mapper/"+prefix+"-fault"); n != 2*len(seeds) {
		t.Errorf("the filesystem was mounted %d times, want twice per seed (the remount)", n)
	}
	for _, notice := range coverageNotices {
		if !strings.Contains(out, "::notice title=crashload suite::"+notice+"\n") {
			t.Errorf("no ::notice %q", notice)
		}
	}
	if s := f.state(); len(s) != 0 {
		t.Errorf("the suite left %v", s)
	}
	if entries, _ := os.ReadDir(work); len(entries) != 0 {
		t.Errorf("the suite left %v in its working directory", entries)
	}
}

func TestSuiteFailsASeedAtTheImageThatFails(t *testing.T) {
	asChild(t, "open-1;start-0;ack-0")
	withAllPhases(t)
	// Only point 3's image ends with mark start-0, so only its check fails,
	// and the seed run still checks every later point.
	t.Setenv(failMarkEnv, "start-0")
	f := newFakeHost(t)
	rc, out := runSections(t, t.Context(), privateDir(t), sections{seed: 1, oneSeed: true})
	if rc != 1 {
		t.Errorf("rc %d, want 1:\n%s", rc, out)
	}
	if errs := errorLines(out); len(errs) != 1 || !strings.Contains(errs[0], `seed 1 entry 3/5 after mark "start-0": check failed`) {
		t.Errorf("reported %q, want the one failure at entry 3", errs)
	}
	for p := range 6 {
		if want := fmt.Sprintf("point seed=1 entry=%d/5 ", p); !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	if s := f.state(); len(s) != 0 {
		t.Errorf("the fake still holds %v", s)
	}
}

func TestSuiteRefusesAWorkloadDefect(t *testing.T) {
	for _, c := range []struct{ name, script, want string }{
		{"a failing workload", "open-1;exit=2", "workload"},
		{"a malformed fault line", "fault-arm 10", "fault-arm"},
		{"a fault past the device", fmt.Sprintf("fault-arm %d+8", deviceSectors), "fault-arm"},
	} {
		t.Run(c.name, func(t *testing.T) {
			asChild(t, c.script)
			withAllPhases(t)
			f := newFakeHost(t)
			rc, out := runSuite(t, t.Context(), privateDir(t))
			if rc == 0 || !slices.ContainsFunc(errorLines(out), func(l string) bool { return strings.Contains(l, c.want) }) {
				t.Errorf("rc %d, want a failure naming %s:\n%s", rc, c.want, out)
			}
			if s := f.state(); len(s) != 0 {
				t.Errorf("the suite left %v", s)
			}
		})
	}
}

func TestSuiteTearsDownAfterEveryFailedStep(t *testing.T) {
	asChild(t, "open-1;ack-0")
	withAllPhases(t)
	for _, step := range append(slices.Clone(suiteSteps), "check") {
		t.Run(step, func(t *testing.T) {
			f := newFakeHost(t)
			prev := failStep
			failStep = step
			t.Cleanup(func() { failStep = prev })
			rc, out := runSuite(t, t.Context(), privateDir(t))
			if rc == 0 {
				t.Error("the suite passed with a failed step")
			}
			if !slices.ContainsFunc(errorLines(out), func(l string) bool { return strings.Contains(l, step) }) {
				t.Errorf("no ::error names %q:\n%s", step, out)
			}
			if s := f.state(); len(s) != 0 {
				t.Errorf("the suite left %v", s)
			}
		})
	}
}

func TestSuiteTearsDownWhenInterrupted(t *testing.T) {
	asChild(t, "open-1;ack-0")
	withAllPhases(t)
	f := newFakeHost(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	replays, attached := 0, ""
	f.at = func(cmd string) error {
		if strings.HasPrefix(cmd, "losetup --find") && strings.Contains(cmd, "-point.img") {
			if replays++; replays == 2 {
				// The interrupt lands as this attach succeeds, so the
				// loop it makes is the suite's to detach.
				attached = fmt.Sprintf("/dev/loop%d", f.nextDev)
				cancel()
			}
		}
		return nil
	}
	rc, out := runSuite(t, ctx, privateDir(t))
	if rc == 0 || !slices.ContainsFunc(errorLines(out), func(l string) bool { return strings.Contains(l, "interrupted") }) {
		t.Errorf("rc %d, want an interrupted failure:\n%s", rc, out)
	}
	if attached == "" || !slices.Contains(f.cmds, "losetup --detach "+attached) {
		t.Errorf("the suite never detached %q, the loop its interrupted attach made: %q", attached, f.cmds)
	}
	if s := f.state(); len(s) != 0 {
		t.Errorf("the suite left %v", s)
	}
}

func TestSuiteDetachesALoopTheKernelReleasedFirst(t *testing.T) {
	for _, c := range []struct {
		name     string
		released bool
		wantRC   int
	}{
		{"released before the detach", true, 0},
		{"still listed after a failed detach", false, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			asChild(t, "open-1;ack-0")
			withAllPhases(t)
			f := newFakeHost(t)
			failed := false
			f.at = func(cmd string) error {
				dev, ok := strings.CutPrefix(cmd, "losetup --detach ")
				if !ok || failed {
					return nil
				}
				// A released device is one whose lazy detach the kernel
				// finished between the suite's list and its detach.
				failed = true
				if c.released {
					delete(f.loops, dev)
				}
				return fmt.Errorf("losetup: %s: detach failed: No such device or address", dev)
			}
			rc, out := runSuite(t, t.Context(), privateDir(t))
			if !failed {
				t.Fatal("the suite detached no loop device")
			}
			if rc != c.wantRC {
				t.Errorf("rc %d, want %d:\n%s", rc, c.wantRC, out)
			}
			if c.wantRC != 0 && !slices.ContainsFunc(errorLines(out), func(l string) bool { return strings.Contains(l, "detach failed") }) {
				t.Errorf("no ::error names the failed detach:\n%s", out)
			}
			if s := f.state(); len(s) != 0 {
				t.Errorf("the suite left %v", s)
			}
		})
	}
}

func TestSuiteRemovesALeftRunsStateOnly(t *testing.T) {
	asChild(t, "open-1")
	withAllPhases(t)
	f := newFakeHost(t)
	work := privateDir(t)
	prefix := prefixOf(work)
	other := filepath.Join(t.TempDir(), "other.img")
	f.loops["/dev/loop90"] = filepath.Join(work, prefix+"-data.img")
	f.loops["/dev/loop91"] = other
	f.targets[prefix+"-log"] = "0 8 log-writes /dev/loop90 /dev/loop90"
	f.targets[prefix+"-fault"] = "0 8 linear /dev/mapper/" + prefix + "-log 0"
	f.targets["btcl-0123456789ab-log"] = "0 8 zero"
	f.mounts[filepath.Join(work, "mnt")] = []string{"/dev/loop90", "/dev/mapper/" + prefix + "-fault"}
	f.mounts[filepath.Join(work, "kept")] = []string{"/dev/sdc1"}
	f.mounts["/srv/elsewhere"] = []string{"/dev/sdb1"}
	rc, out := runSuite(t, t.Context(), work)
	if rc != 0 {
		t.Fatalf("rc %d: %s", rc, out)
	}
	got := f.state()
	slices.Sort(got)
	want := []string{"loop /dev/loop91 " + other, "mount " + filepath.Join(work, "kept"), "mount /srv/elsewhere", "target btcl-0123456789ab-log"}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("the fake holds %v, want only the other runs' state %v", got, want)
	}
}

// TestSuiteWaitsOutAHeldMountOrTarget: a check a killed run started can
// still hold the mount, and a device probe a target, when the suite
// removes what a killed run left or what a seed's run set up.
func TestSuiteWaitsOutAHeldMountOrTarget(t *testing.T) {
	for _, c := range []struct {
		name     string
		cmd      string
		leftover bool
	}{
		{"a left mount released while the run waits", "umount ", true},
		{"a left target released while the run waits", "dmsetup remove ", true},
		{"a seed's target released while its teardown waits", "dmsetup remove ", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			asChild(t, "open-1;ack-0")
			withAllPhases(t)
			f := newFakeHost(t)
			work := privateDir(t)
			if c.leftover {
				prefix := prefixOf(work)
				f.loops["/dev/loop90"] = filepath.Join(work, prefix+"-point.img")
				f.targets[prefix+"-log"] = "0 8 zero"
				f.mounts[filepath.Join(work, "mnt")] = []string{"/dev/loop90"}
			}
			refused := 0
			f.at = func(cmd string) error {
				if strings.HasPrefix(cmd, c.cmd) && refused < 3 {
					refused++
					return fmt.Errorf("%s: target is busy", cmd)
				}
				return nil
			}
			if rc, out := runSuite(t, t.Context(), work); rc != 0 {
				t.Errorf("rc %d, want 0:\n%s", rc, out)
			}
			if refused != 3 {
				t.Errorf("%d refusals, want 3 before the release", refused)
			}
			if s := f.state(); len(s) != 0 {
				t.Errorf("the suite left %v", s)
			}
		})
	}
}

// TestSuiteNamesAMountHeldPastTheWait: the holder outlasts the start-up
// removal's wait, and a run that never gives up meets the release after 50
// refusals. The bubble's clock moves only while every goroutine in it is
// durably blocked, so the wait passes only in the run's pauses.
func TestSuiteNamesAMountHeldPastTheWait(t *testing.T) {
	withAllPhases(t)
	prev := teardownWait
	teardownWait = time.Second
	t.Cleanup(func() { teardownWait = prev })
	f := newFakeHost(t)
	work := privateDir(t)
	f.loops["/dev/loop90"] = filepath.Join(work, prefixOf(work)+"-point.img")
	f.mounts[filepath.Join(work, "mnt")] = []string{"/dev/loop90"}
	refused := 0
	f.at = func(cmd string) error {
		if strings.HasPrefix(cmd, "umount ") && refused < 50 {
			refused++
			return fmt.Errorf("%s: target is busy", cmd)
		}
		return nil
	}
	synctest.Test(t, func(t *testing.T) {
		var out bytes.Buffer
		ran := false
		start := time.Now()
		rc := runIn(t.Context(), work, &out, func(*suiteRun) { ran = true })
		if waited := time.Since(start); rc != 1 || ran || waited != teardownWait {
			t.Errorf("rc %d after %v, body ran %v; want rc 1 at the wait's end (%v) and no body:\n%s", rc, waited, ran, teardownWait, out.String())
		}
		// Each retry follows a pause of 100 ms, so one wait holds at most
		// this many attempts.
		if most := int(teardownWait/(100*time.Millisecond)) + 1; refused < 2 || refused > most {
			t.Errorf("%d refusals, want retries that stop at one wait's end (2 to %d)", refused, most)
		}
		mnt := filepath.Join(work, "mnt")
		if !slices.ContainsFunc(errorLines(out.String()), func(l string) bool { return strings.Contains(l, "umount "+mnt+": target is busy") }) {
			t.Errorf("no ::error names the busy mount %s:\n%s", mnt, out.String())
		}
	})
}

// TestSuiteGivesEachLeftoverPhaseItsOwnDeadline: a refusal in each of the
// first two phases spends part of a wait, and each phase still starts
// with the whole of its own.
func TestSuiteGivesEachLeftoverPhaseItsOwnDeadline(t *testing.T) {
	f := newFakeHost(t)
	work := privateDir(t)
	prefix := prefixOf(work)
	f.loops["/dev/loop90"] = filepath.Join(work, prefix+"-point.img")
	f.targets[prefix+"-log"] = "0 8 zero"
	f.mounts[filepath.Join(work, "mnt")] = []string{"/dev/loop90"}
	refused := map[string]bool{}
	f.at = func(cmd string) error {
		for _, first := range []string{"umount ", "dmsetup remove "} {
			if strings.HasPrefix(cmd, first) && !refused[first] {
				refused[first] = true
				return fmt.Errorf("%s: target is busy", cmd)
			}
		}
		return nil
	}
	synctest.Test(t, func(t *testing.T) {
		s := &suiteRun{ctx: t.Context(), out: io.Discard, work: work, prefix: prefix}
		if err := s.removeLeftovers(); err != nil {
			t.Fatalf("removeLeftovers: %v", err)
		}
		for _, first := range []string{"umount ", "dmsetup ls", "losetup --list"} {
			i := slices.IndexFunc(f.cmds, func(c string) bool { return strings.HasPrefix(c, first) })
			if i < 0 {
				t.Fatalf("the removal ran no %q", first)
			}
			if left := f.ends[i].Sub(f.starts[i]); left != teardownWait {
				t.Errorf("the phase that starts with %q had %v of its wait left at its start, want its own wait of %v", first, left, teardownWait)
			}
		}
		if left := f.state(); len(left) != 0 {
			t.Errorf("the removal left %v", left)
		}
	})
}

// TestConvergeAnswersWhatIsStillRefused runs converge over fake items in a
// bubble with a deadline of a second; only a removal, or a vanish the case
// scripts, takes an item away. A step that holds answers only once ctx
// ends: its err, or a command ctx cut short when cut is set.
func TestConvergeAnswersWhatIsStillRefused(t *testing.T) {
	busy := func(item string) error { return fmt.Errorf("%s: target is busy", item) }
	type step struct {
		err       error
		hold, cut bool
	}
	for _, c := range []struct {
		name     string
		start    []string
		appear   map[int][]string // the items that appear at each list, by its number
		vanish   map[int][]string // the items another holder removes before each list
		cutList  int              // the list ctx cuts short, by its number
		steps    map[string][]step
		want     []string // the items whose refusals the answer names
		expiry   bool     // the answer is ctx's deadline
		wantGone []string
		took     time.Duration // the bubble's time converge takes, when set
	}{
		{
			name: "an item that refuses once, then goes", start: []string{"a"},
			steps: map[string][]step{"a": {{err: busy("a")}, {}}}, took: 100 * time.Millisecond,
		},
		{
			name: "a refusal its item's removal cleared is not answered", start: []string{"a", "b"}, appear: map[int][]string{2: {"c"}},
			steps: map[string][]step{"a": {{err: busy("a")}, {}}, "b": {{err: busy("b")}}, "c": {{cut: true}}},
			want:  []string{"b"},
		},
		{
			name: "a refusal of an item no longer listed is not answered", start: []string{"a", "b"}, vanish: map[int][]string{2: {"a"}},
			steps: map[string][]step{"a": {{err: busy("a")}}, "b": {{err: busy("b")}}}, want: []string{"b"},
		},
		{
			name: "a refusal answered as ctx ends is kept", start: []string{"a"},
			steps: map[string][]step{"a": {{err: busy("a"), hold: true}}}, want: []string{"a"},
		},
		{
			name: "a removal that succeeds as ctx ends clears its refusal", start: []string{"a"},
			steps: map[string][]step{"a": {{err: busy("a")}, {hold: true}}}, expiry: true, wantGone: []string{"a"},
		},
		{
			name: "a list ctx cuts keeps the refusals", start: []string{"a"}, cutList: 2,
			steps: map[string][]step{"a": {{err: busy("a")}}}, want: []string{"a"},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				present := map[string]bool{}
				for _, item := range c.start {
					present[item] = true
				}
				lists, tries := 0, map[string]int{}
				list := func(ctx context.Context) ([]string, error) {
					lists++
					if lists == c.cutList {
						<-ctx.Done()
						return nil, fmt.Errorf("dmsetup ls: %w", ctx.Err())
					}
					for _, item := range c.appear[lists] {
						present[item] = true
					}
					for _, item := range c.vanish[lists] {
						delete(present, item)
					}
					return slices.Sorted(maps.Keys(present)), nil
				}
				remove := func(ctx context.Context, item string) error {
					st := c.steps[item][min(tries[item], len(c.steps[item])-1)]
					tries[item]++
					if st.hold || st.cut {
						<-ctx.Done()
					}
					if st.cut {
						return fmt.Errorf("dmsetup remove %s: %w", item, ctx.Err())
					}
					if st.err == nil {
						delete(present, item)
					}
					return st.err
				}
				began := time.Now()
				err := converge(ctx, "remove the targets", list, remove)
				var named []string
				for _, item := range []string{"a", "b", "c"} {
					if err != nil && strings.Contains(err.Error(), item+": target is busy") {
						named = append(named, item)
					}
				}
				wantNil := len(c.want) == 0 && !c.expiry
				if (err == nil) != wantNil || !slices.Equal(named, c.want) || errors.Is(err, context.DeadlineExceeded) != c.expiry {
					t.Errorf("converge = %v, want the refusals of %v (expiry %v)", err, c.want, c.expiry)
				}
				for _, item := range c.wantGone {
					if present[item] {
						t.Errorf("%s is still listed, want its removal kept", item)
					}
				}
				if took := time.Since(began); c.took != 0 && took != c.took {
					t.Errorf("converge took %v of the bubble's clock, want %v: one pause after the refusing round", took, c.took)
				}
			})
		})
	}
}

func TestSuiteStopsAtAPointItCannotTearDown(t *testing.T) {
	asChild(t, "open-1;ack-0")
	withAllPhases(t)
	prev := teardownWait
	teardownWait = 300 * time.Millisecond
	t.Cleanup(func() { teardownWait = prev })
	f := newFakeHost(t)
	work := privateDir(t)
	mnt := filepath.Join(work, "mnt")
	f.at = func(cmd string) error {
		if stack := f.mounts[mnt]; cmd == "umount "+mnt && len(stack) > 0 && strings.HasSuffix(f.loops[stack[len(stack)-1]], "-point.img") {
			return fmt.Errorf("umount: %s: target is busy", mnt)
		}
		return nil
	}
	rc, out := runSuite(t, t.Context(), work)
	if rc == 0 || !slices.ContainsFunc(errorLines(out), func(l string) bool { return strings.Contains(l, "unmount failed") }) {
		t.Errorf("rc %d, want an ::error naming the point's failed unmount:\n%s", rc, out)
	}
	if strings.Contains(out, "\npoint ") {
		t.Errorf("a point line for a point whose teardown failed:\n%s", out)
	}
	points := 0
	for _, cmd := range f.cmds {
		if strings.HasPrefix(cmd, "losetup --find") && strings.Contains(cmd, "-point.img") {
			points++
		}
	}
	if points != 1 {
		t.Errorf("%d point images attached, want the suite to stop at the first", points)
	}
}

func TestSuiteRefusesALogCutShort(t *testing.T) {
	asChild(t, "open-1;ack-0")
	withAllPhases(t)
	f := newFakeHost(t)
	f.cutLog = true
	rc, out := runSuite(t, t.Context(), privateDir(t))
	if rc == 0 || !slices.ContainsFunc(errorLines(out), func(l string) bool { return strings.Contains(l, "cut short") }) {
		t.Errorf("rc %d, want the cut log refused:\n%s", rc, out)
	}
	if strings.Contains(out, "point seed=") {
		t.Errorf("points were replayed from a cut log:\n%s", out)
	}
	if s := f.state(); len(s) != 0 {
		t.Errorf("the suite left %v", s)
	}
}

// TestSuiteLimitsTheLogsEntries: a log must stay under the limit, so the
// fake's log of four entries (a write, two marks, a flush) passes a limit
// of 5 and fails one of 4.
func TestSuiteLimitsTheLogsEntries(t *testing.T) {
	asChild(t, "open-1;ack-0")
	withAllPhases(t)
	for _, c := range []struct {
		limit int
		pass  bool
	}{{5, true}, {4, false}} {
		t.Run(fmt.Sprint(c.limit), func(t *testing.T) {
			prev := maxLogEntries
			maxLogEntries = c.limit
			t.Cleanup(func() { maxLogEntries = prev })
			f := newFakeHost(t)
			rc, out := runSuite(t, t.Context(), privateDir(t))
			refused := slices.ContainsFunc(errorLines(out), func(l string) bool {
				return strings.Contains(l, fmt.Sprintf("4 entries, not under the limit of %d", c.limit))
			})
			if (rc == 0) != c.pass || refused == c.pass || strings.Contains(out, "point seed=") != c.pass {
				t.Errorf("limit %d: rc %d, want pass %v:\n%s", c.limit, rc, c.pass, out)
			}
			if s := f.state(); len(s) != 0 {
				t.Errorf("the suite left %v", s)
			}
		})
	}
}

func TestSuiteResolvesAWorkDirThroughASymlink(t *testing.T) {
	asChild(t, "open-1;ack-0")
	withAllPhases(t)
	f := newFakeHost(t)
	real := privateDir(t)
	link := filepath.Join(t.TempDir(), "work")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	rc, out := runSuite(t, t.Context(), link)
	if rc != 0 {
		t.Fatalf("rc %d: %s", rc, out)
	}
	if s := f.state(); len(s) != 0 {
		t.Errorf("the suite left %v", s)
	}
	if entries, _ := os.ReadDir(real); len(entries) != 0 {
		t.Errorf("the suite left %v in its working directory", entries)
	}
}

func TestSuiteRefusesAWorkDirOthersCanChange(t *testing.T) {
	asChild(t, "open-1")
	withAllPhases(t)
	for _, c := range []struct {
		name  string
		setup func(t *testing.T, dir string)
	}{
		{"a group-writable directory", func(t *testing.T, dir string) {
			if err := os.Chmod(dir, 0o770); err != nil {
				t.Fatal(err)
			}
		}},
		{"a directory others can read", func(t *testing.T, dir string) {
			if err := os.Chmod(dir, 0o705); err != nil {
				t.Fatal(err)
			}
		}},
		{"a directory another user owns", func(t *testing.T, dir string) {
			if os.Geteuid() != 0 {
				t.Skip("only root can give a directory to another user; the mode arms run unprivileged")
			}
			if err := os.Chown(dir, 65534, 65534); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFakeHost(t)
			dir := t.TempDir()
			c.setup(t, dir)
			rc, out := runSuite(t, t.Context(), dir)
			if rc == 0 || !slices.ContainsFunc(errorLines(out), func(l string) bool { return strings.Contains(l, "the working directory") }) {
				t.Errorf("rc %d, want the working directory refused:\n%s", rc, out)
			}
			if len(f.cmds) != 0 {
				t.Errorf("the suite ran %q in a refused directory", f.cmds)
			}
			if entries, _ := os.ReadDir(dir); len(entries) != 0 {
				t.Errorf("the suite wrote %v in a refused directory", entries)
			}
		})
	}
}

func watchContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), watchdog)
	t.Cleanup(cancel)
	return ctx
}

// endedUnseen breaks Context's contract on purpose: Err reads as ended
// while Done stays open, so os/exec, which watches only Done, never kills
// the command, as when a context ends between a command's own exit and
// the moment its runner looks.
type endedUnseen struct{ context.Context }

func (endedUnseen) Err() error { return context.Canceled }

func TestRunCommandTellsACutFromARefusal(t *testing.T) {
	t.Run("a command its context ended", func(t *testing.T) {
		ready := filepath.Join(t.TempDir(), "ready")
		ctx, cancel := context.WithCancel(watchContext(t))
		defer cancel()
		answer := make(chan error, 1)
		go func() {
			_, err := runCommand(ctx, "", "sh", "-c", `: >"$0" && exec sleep 600`, ready)
			answer <- err
		}()
		for deadline := time.Now().Add(watchdog); ; time.Sleep(time.Millisecond) {
			if _, err := os.Stat(ready); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the command never reported ready")
			}
		}
		cancel()
		var err error
		select {
		case err = <-answer:
		case <-time.After(watchdog):
			t.Fatal("runCommand still waited at the watchdog after its context ended")
		}
		var exit *exec.ExitError
		if !cut(ctx, err) || !errors.Is(err, context.Canceled) || !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Errorf("runCommand = %v, want the kill of a running command wrapping its context's cancel", err)
		}
	})
	t.Run("a command started on an ended context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := runCommand(ctx, "", "true"); !cut(ctx, err) {
			t.Errorf("runCommand = %v, want a cut", err)
		}
	})
	t.Run("a command that exited on its own", func(t *testing.T) {
		ctx := watchContext(t)
		_, err := runCommand(ctx, "", "sh", "-c", "exit 32")
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 32 || cut(ctx, err) {
			t.Errorf("runCommand = %v, want its own exit status 32", err)
		}
	})
	t.Run("a command a SIGKILL of its own ended", func(t *testing.T) {
		ctx := watchContext(t)
		_, err := runCommand(ctx, "", "sh", "-c", `kill -KILL "$$"`)
		var exit *exec.ExitError
		if !errors.As(err, &exit) || !sigkilled(exit.ProcessState) || cut(ctx, err) {
			t.Errorf("runCommand = %v, want its own SIGKILL, no cut", err)
		}
	})
	t.Run("a command a SIGKILL of its own ended as its context ended", func(t *testing.T) {
		ctx := endedUnseen{watchContext(t)}
		_, err := runCommand(ctx, "", "sh", "-c", `kill -KILL "$$"`)
		var exit *exec.ExitError
		if !errors.As(err, &exit) || !sigkilled(exit.ProcessState) || cut(ctx, err) {
			t.Errorf("runCommand = %v, want its own SIGKILL, no cut: the runner never killed it", err)
		}
	})
}

func TestSigkilledReadsTheStatus(t *testing.T) {
	for _, c := range []struct {
		script, status string
		want           bool
	}{
		{`kill -KILL "$$"`, "signal: killed", true},
		{`kill -TERM "$$"`, "signal: terminated", false},
		{"exit 9", "exit status 9", false},
		{"exit 0", "exit status 0", false},
	} {
		ctx := watchContext(t)
		cmd := exec.CommandContext(ctx, "sh", "-c", c.script)
		_ = cmd.Run()
		if ctx.Err() != nil {
			t.Fatalf("%q still ran at the watchdog", c.script)
		}
		if cmd.ProcessState == nil || cmd.ProcessState.String() != c.status {
			t.Fatalf("%q ended as %v, want %s", c.script, cmd.ProcessState, c.status)
		}
		if got := sigkilled(cmd.ProcessState); got != c.want {
			t.Errorf("sigkilled after %q = %v, want %v", c.script, got, c.want)
		}
	}
	if sigkilled(nil) {
		t.Error("sigkilled(nil) = true, want false: a command that never started")
	}
}

func TestPrefixIsTheWorkDirsHash(t *testing.T) {
	a, b := prefixOf("/work/a"), prefixOf("/work/b")
	if a == b || a != prefixOf("/work/a") {
		t.Errorf("prefixes %q and %q", a, b)
	}
	if !regexp.MustCompile(`^btcl-[0-9a-f]{12}$`).MatchString(a) {
		t.Errorf("prefix %q is not btcl-<12 hex digits>", a)
	}
}

func TestFaultTable(t *testing.T) {
	const base = "/dev/mapper/p-log"
	got, err := faultTable([]string{"16+8", "0+4"}, 64, base)
	want := "0 4 error\n4 12 linear /dev/mapper/p-log 4\n16 8 error\n24 40 linear /dev/mapper/p-log 24\n"
	if err != nil || got != want {
		t.Errorf("faultTable = %q, %v, want %q", got, err, want)
	}
	got, err = faultTable([]string{"56+8"}, 64, base)
	if want := "0 56 linear /dev/mapper/p-log 0\n56 8 error\n"; err != nil || got != want {
		t.Errorf("faultTable at the end = %q, %v, want %q", got, err, want)
	}
	for _, bad := range [][]string{nil, {"8"}, {"x+8"}, {"8+0"}, {"60+8"}, {"0+8", "4+8"}, {"-1+2"}} {
		if _, err := faultTable(bad, 64, base); err == nil {
			t.Errorf("faultTable(%q) succeeded", bad)
		}
	}
}

// TestSuiteLeavesNothingMapped runs the real suite as root on a kernel
// with loop devices and the dm-log-writes, dm-linear and dm-error targets.
func TestSuiteLeavesNothingMapped(t *testing.T) {
	if missing := theHost.missing(t.Context()); len(missing) != 0 {
		t.Skipf("the crash suite needs %s on this host", strings.Join(missing, ", "))
	}
	asChild(t, "")
	work := func(t *testing.T) string {
		t.Helper()
		dir, err := os.MkdirTemp("", "crashload")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		return dir
	}
	// Only a loop device can stay listed after the suite (detachLoops), so
	// a mount or target left fails at once.
	nothingLeft := func(t *testing.T, dir string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		mounts, err := mountPoints()
		mounts = slices.DeleteFunc(mounts, func(m string) bool { return m != dir && !strings.HasPrefix(m, dir+"/") })
		if err != nil || len(mounts) != 0 {
			t.Fatalf("left mounts %v (%v)", mounts, err)
		}
		if targets, err := prefixedTargets(ctx, prefixOf(dir)); err != nil || len(targets) != 0 {
			t.Fatalf("left targets %v (%v)", targets, err)
		}
		for {
			loops, err := prefixedLoops(ctx, dir, prefixOf(dir))
			if err == nil && len(loops) == 0 {
				return
			}
			if err != nil || !pause(ctx) {
				t.Errorf("left loops %v (%v)", loops, err)
				return
			}
		}
	}
	for _, step := range append(slices.Clone(suiteSteps), "check") {
		t.Run("a failed "+step, func(t *testing.T) {
			prev := failStep
			failStep = step
			t.Cleanup(func() { failStep = prev })
			dir := work(t)
			rc, out := runSuite(t, t.Context(), dir)
			if rc == 0 || !slices.ContainsFunc(errorLines(out), func(l string) bool { return strings.Contains(l, step) }) {
				t.Errorf("rc %d, want an ::error naming %s:\n%s", rc, step, out)
			}
			nothingLeft(t, dir)
		})
	}
	signalled := func(t *testing.T, dir string, sig syscall.Signal) (int, string) {
		t.Helper()
		cmd := exec.Command(selfPath, "suite", "-work", dir)
		cmd.Env = append(os.Environ(), scriptEnv+"=")
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		var out strings.Builder
		sc := bufio.NewScanner(stdout)
		sent := false
		for sc.Scan() {
			out.WriteString(sc.Text() + "\n")
			if !sent && strings.HasPrefix(sc.Text(), "point ") {
				_ = cmd.Process.Signal(sig)
				sent = true
			}
		}
		err = cmd.Wait()
		var exit *exec.ExitError
		if !sent || !errors.As(err, &exit) {
			t.Fatalf("the suite was not stopped mid-replay (%v):\n%s", err, out.String())
		}
		return exit.ExitCode(), out.String()
	}
	t.Run("SIGTERM mid-replay", func(t *testing.T) {
		dir := work(t)
		rc, out := signalled(t, dir, syscall.SIGTERM)
		if rc == 0 || !slices.ContainsFunc(errorLines(out), func(l string) bool { return strings.Contains(l, "interrupted") }) {
			t.Errorf("rc %d, want an interrupted ::error:\n%s", rc, out)
		}
		nothingLeft(t, dir)
	})
	t.Run("a rerun after SIGKILL", func(t *testing.T) {
		dir := work(t)
		signalled(t, dir, syscall.SIGKILL)
		if left, err := leftovers(t.Context(), dir, prefixOf(dir)); err != nil || len(left) == 0 {
			t.Errorf("a killed run left %v (%v), want state to remove", left, err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Minute)
		defer cancel()
		rc, out := runSuite(t, ctx, dir)
		for _, l := range errorLines(out) {
			if !strings.Contains(l, "required phase") && !strings.Contains(l, "red control") {
				t.Errorf("the rerun failed: %s", l)
			}
		}
		if len(missingPhases()) == 0 && rc != 0 {
			t.Errorf("the rerun answered %d with every phase built", rc)
		}
		nothingLeft(t, dir)
	})
}

func TestShardsHoldEveryPointOnce(t *testing.T) {
	for n := 1; n <= 4; n++ {
		for p := range 23 {
			held := 0
			for i := 1; i <= n; i++ {
				if (shard{i: i, n: n}).holds(p) {
					held++
				}
			}
			if held != 1 {
				t.Errorf("point %d is in %d of %d shards, want 1", p, held, n)
			}
		}
	}
	for _, c := range []struct {
		arg  string
		want shard
		ok   bool
	}{
		{"1/1", shard{1, 1}, true},
		{"2/3", shard{2, 3}, true},
		{"3/3", shard{3, 3}, true},
		{"0/3", shard{}, false},
		{"4/3", shard{}, false},
		{"1/0", shard{}, false},
		{"3", shard{}, false},
		{"a/3", shard{}, false},
		{"1/b", shard{}, false},
		{"", shard{}, false},
	} {
		if got, ok := parseShard(c.arg); got != c.want || ok != c.ok {
			t.Errorf("parseShard(%q) = %v, %v, want %v, %v", c.arg, got, ok, c.want, c.ok)
		}
	}
}

// recordSeed records seed 1's run of the workload asChild set into a
// record directory under its own working directory and answers that
// directory.
func recordSeed(t *testing.T) string {
	t.Helper()
	work := privateDir(t)
	dir := filepath.Join(work, "record")
	var out bytes.Buffer
	if rc := record(t.Context(), work, dir, 1, &out); rc != 0 {
		t.Fatalf("record rc %d:\n%s", rc, out.String())
	}
	if !strings.Contains(out.String(), "record seed=1 entries=5 points=6\n") || strings.Contains(out.String(), "point seed=") {
		t.Errorf("record printed %q, want its point count and no point", out.String())
	}
	if entries, _ := os.ReadDir(work); len(entries) != 1 || entries[0].Name() != "record" {
		t.Errorf("record left %v in its working directory, want only the record", entries)
	}
	return dir
}

func TestReplayShardsCheckEveryPointOfTheRecordOnce(t *testing.T) {
	asChild(t, "open-1;start-0;ack-0")
	withAllPhases(t)
	f := newFakeHost(t)
	dir := recordSeed(t)
	pointLine := regexp.MustCompile(`(?m)^point seed=1 entry=(\d+)/5 `)
	for n := 1; n <= 4; n++ {
		seen := map[string]int{}
		total := 0
		for i := 1; i <= n; i++ {
			var out bytes.Buffer
			work := privateDir(t)
			if rc := replayRecord(t.Context(), work, dir, 1, shard{i: i, n: n}, &out); rc != 0 {
				t.Fatalf("shard %d/%d rc %d:\n%s", i, n, rc, out.String())
			}
			points := pointLine.FindAllStringSubmatch(out.String(), -1)
			var got, want []string
			for _, m := range points {
				seen[m[1]]++
				got = append(got, m[1])
			}
			for p := range 6 {
				if p%n == i-1 {
					want = append(want, strconv.Itoa(p))
				}
			}
			if !slices.Equal(got, want) {
				t.Errorf("shard %d/%d checked points %v, want %v", i, n, got, want)
			}
			if want := fmt.Sprintf("shard %d/%d seed=1 points=%d of 6\n", i, n, len(points)); !strings.Contains(out.String(), want) {
				t.Errorf("shard %d/%d printed %q, want %q", i, n, out.String(), want)
			}
			total += len(points)
			if entries, _ := os.ReadDir(work); len(entries) != 0 {
				t.Errorf("shard %d/%d left %v in its working directory", i, n, entries)
			}
		}
		for p := range 6 {
			if got := seen[strconv.Itoa(p)]; got != 1 {
				t.Errorf("%d shards checked point %d %d times, want once", n, p, got)
			}
		}
		if total != 6 {
			t.Errorf("%d shards checked %d points, want the record's 6", n, total)
		}
	}
	if s := f.state(); len(s) != 0 {
		t.Errorf("the fake still holds %v", s)
	}
}

func TestReplayFailsTheShardHoldingAFailedPoint(t *testing.T) {
	asChild(t, "open-1;start-0;ack-0")
	withAllPhases(t)
	f := newFakeHost(t)
	dir := recordSeed(t)
	// Only point 3's image ends with mark start-0; of three shards, the
	// first holds it.
	t.Setenv(failMarkEnv, "start-0")
	for i := 1; i <= 3; i++ {
		var out bytes.Buffer
		work := privateDir(t)
		rc := replayRecord(t.Context(), work, dir, 1, shard{i: i, n: 3}, &out)
		errs := errorLines(out.String())
		switch {
		case i == 1 && (rc != 1 || len(errs) != 1 || !strings.Contains(errs[0], `seed 1 entry 3/5 after mark "start-0": check failed`)):
			t.Errorf("shard 1/3 = rc %d, %q, want 1 and the failure at entry 3", rc, errs)
		case i != 1 && (rc != 0 || len(errs) != 0):
			t.Errorf("shard %d/3 = rc %d, %q, want 0", i, rc, errs)
		}
		if entries, _ := os.ReadDir(work); len(entries) != 0 {
			t.Errorf("shard %d/3 left %v in its working directory", i, entries)
		}
	}
	if s := f.state(); len(s) != 0 {
		t.Errorf("the fake still holds %v", s)
	}
}

func TestWriteRecordLeavesAnotherRunsFilesWhole(t *testing.T) {
	src := t.TempDir()
	baseline, logFile := filepath.Join(src, "baseline"), filepath.Join(src, "log")
	for _, f := range []string{baseline, logFile} {
		if err := os.WriteFile(f, []byte("this run's "+filepath.Base(f)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Another run won the race to one of the record's names after this
	// one's check.
	for _, name := range []string{recordLog, recordMarks} {
		t.Run(name, func(t *testing.T) {
			dir := privateDir(t)
			theirs := []byte("another run's " + name)
			if err := os.WriteFile(filepath.Join(dir, name), theirs, 0o600); err != nil {
				t.Fatal(err)
			}
			rec, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = rec.Close() }()
			if err := writeRecord(rec, baseline, logFile, []string{"open-1"}); !errors.Is(err, fs.ErrExist) {
				t.Fatalf("writeRecord = %v, want fs.ErrExist at %s", err, name)
			}
			if got, err := os.ReadFile(filepath.Join(dir, name)); err != nil || !bytes.Equal(got, theirs) {
				t.Errorf("the other run's %s reads %q, %v, want it whole", name, got, err)
			}
			if entries, _ := os.ReadDir(dir); len(entries) != 1 {
				t.Errorf("the record directory holds %v, want only the other run's %s", entries, name)
			}
		})
	}
}

func TestWriteRecordJoinsAFailedRemoval(t *testing.T) {
	src := t.TempDir()
	baseline := filepath.Join(src, "baseline")
	if err := os.WriteFile(baseline, []byte("this run's baseline"), 0o600); err != nil {
		t.Fatal(err)
	}
	stuck := errors.New("the removal failed")
	prev := recordRemove
	recordRemove = func(r *os.Root, name string) error {
		if name == recordBaseline {
			return stuck
		}
		return prev(r, name)
	}
	t.Cleanup(func() { recordRemove = prev })
	dir := privateDir(t)
	rec, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rec.Close() }()
	// The log's source is missing, so the write fails once the baseline
	// and the log exist.
	err = writeRecord(rec, baseline, filepath.Join(src, "missing"), []string{"open-1"})
	if !errors.Is(err, fs.ErrNotExist) || !errors.Is(err, stuck) {
		t.Fatalf("writeRecord = %v, want the write's fs.ErrNotExist joined with the removal's failure", err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 || entries[0].Name() != recordBaseline {
		t.Errorf("the record directory holds %v, want only the baseline whose removal failed", entries)
	}
}

func TestOpenPrivateRefusesAReplacedDirectory(t *testing.T) {
	for _, c := range []struct {
		name    string
		dir     string
		prepare func(t *testing.T, base, dir string) (swap func() error)
		want    error
	}{
		{"a FIFO", "record", func(_ *testing.T, _, dir string) func() error {
			return func() error { return errors.Join(os.Remove(dir), syscall.Mkfifo(dir, 0o600)) }
		}, syscall.ENOTDIR},
		{"a symlink to another private directory", "record", func(t *testing.T, _, dir string) func() error {
			other := privateDir(t)
			return func() error { return errors.Join(os.Remove(dir), os.Symlink(other, dir)) }
		}, syscall.ENOTDIR},
		{"an ancestor moved and linked back", "a/record", func(_ *testing.T, base, _ string) func() error {
			a, b := filepath.Join(base, "a"), filepath.Join(base, "b")
			return func() error { return errors.Join(os.Rename(a, b), os.Symlink(b, a)) }
		}, errMoved},
	} {
		t.Run(c.name, func(t *testing.T) {
			base := privateDir(t)
			dir := filepath.Join(base, c.dir)
			swap := c.prepare(t, base, dir)
			pinHook = func() {
				if err := swap(); err != nil {
					t.Errorf("replace %s: %v", dir, err)
				}
			}
			t.Cleanup(func() { pinHook = nil })
			done := make(chan error, 1)
			go func() {
				root, _, err := openPrivate(dir)
				if root != nil {
					_ = root.Close()
				}
				done <- err
			}()
			select {
			case err := <-done:
				if !errors.Is(err, c.want) {
					t.Errorf("openPrivate = %v, want %v", err, c.want)
				}
			case <-time.After(watchdog):
				// A reader blocked on a FIFO, or one reaching it later, opens
				// while a writer holds it open.
				if f, err := os.OpenFile(dir, os.O_RDWR, 0); err == nil {
					select {
					case <-done:
					case <-time.After(watchdog):
					}
					_ = f.Close()
				}
				t.Fatal("openPrivate blocked on the replacement")
			}
		})
	}
}

func TestRecordDirNameRules(t *testing.T) {
	base := privateDir(t)
	link := filepath.Join(base, "link")
	if err := os.Symlink(filepath.Join(base, "gone", "record"), link); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		dir  string
		want error
	}{
		{"a dangling symlink", link, errDangling},
		{"a name under a dangling symlink", filepath.Join(link, "sub"), errDangling},
	} {
		if _, err := resolveExisting(c.dir); !errors.Is(err, c.want) {
			t.Errorf("resolveExisting of %s = %v, want %v", c.name, err, c.want)
		}
	}
	real, err := filepath.EvalSymlinks(base)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := resolveExisting(filepath.Join(base, "new", "record")); err != nil || got != filepath.Join(real, "new", "record") {
		t.Errorf("resolveExisting of a missing name = %q, %v; want it joined to its resolved ancestor", got, err)
	}
	for _, dir := range []string{"link/../record", "/a/link/../record", ".."} {
		if _, err := absName(dir); !errors.Is(err, errDotDot) {
			t.Errorf("absName(%q) = %v, want %v", dir, err, errDotDot)
		}
	}
	if got, err := absName("/a/b..c/record"); err != nil || got != "/a/b..c/record" {
		t.Errorf("absName of a name holding .. inside a component = %q, %v", got, err)
	}
}

func TestRecordRefusesADirectoryInUse(t *testing.T) {
	asChild(t, "open-1;start-0;ack-0")
	withAllPhases(t)
	f := newFakeHost(t)
	for _, c := range []struct {
		name string
		dir  func(work string) string
	}{
		{"a directory that holds a file", func(work string) string {
			dir := filepath.Join(work, "record")
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, recordLog), []byte("an earlier log"), 0o600); err != nil {
				t.Fatal(err)
			}
			return dir
		}},
		{"the mount point", func(work string) string { return filepath.Join(work, "mnt") }},
		{"a directory under the mount point", func(work string) string { return filepath.Join(work, "mnt", "record") }},
		{"a directory under the mount point through a symlink", func(work string) string {
			link := filepath.Join(t.TempDir(), "work")
			if err := os.Symlink(work, link); err != nil {
				t.Fatal(err)
			}
			return filepath.Join(link, "mnt", "record")
		}},
		{"a name with a .. component", func(work string) string { return work + "/mnt/../record" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			work := privateDir(t)
			dir := c.dir(work)
			var out bytes.Buffer
			rc := record(t.Context(), work, dir, 1, &out)
			if errs := errorLines(out.String()); rc != 1 || len(errs) != 1 || !strings.Contains(errs[0], "the record directory") {
				t.Errorf("record into %s = rc %d, %q, want 1 and the record directory refused", c.name, rc, errs)
			}
			out.Reset()
			rc = replayRecord(t.Context(), work, dir+"/../record", 1, shard{i: 1, n: 1}, &out)
			if errs := errorLines(out.String()); rc != 1 || len(errs) != 1 || !strings.Contains(errs[0], errDotDot.Error()) {
				t.Errorf("replay from %s/../record = rc %d, %q, want 1 and the name refused", c.name, rc, errs)
			}
			if slices.ContainsFunc(f.cmds, func(c string) bool { return strings.HasPrefix(c, "mkfs") }) {
				t.Errorf("record into %s ran the workload", c.name)
			}
			if _, err := os.Lstat(filepath.Join(work, "mnt", "record")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("record into %s left the mount point holding a directory (%v)", c.name, err)
			}
		})
	}
	if s := f.state(); len(s) != 0 {
		t.Errorf("the fake still holds %v", s)
	}
}

func TestRecordAndReplayVerbsRefuseBadCommandLines(t *testing.T) {
	work := t.TempDir()
	for _, args := range [][]string{
		{"record", "-work", work, "-seed", "1"},
		{"record", "-out", work, "-seed", "1"},
		{"record", "-work", work, "-out", work},
		{"record", "-work", work, "-out", work, "-seed", "3"},
		{"record", "-work", work, "-out", work, "-seed", "1", "extra"},
		{"replay", "-work", work, "-in", work, "-seed", "1"},
		{"replay", "-work", work, "-in", work, "-shard", "0/3", "-seed", "1"},
		{"replay", "-work", work, "-in", work, "-shard", "4/3", "-seed", "1"},
		{"replay", "-work", work, "-shard", "1/3", "-seed", "1"},
		{"replay", "-in", work, "-shard", "1/3", "-seed", "1"},
		{"replay", "-work", work, "-in", work, "-shard", "1/3"},
		{"replay", "-work", work, "-in", work, "-shard", "1/3", "-seed", "1", "-controls-only"},
	} {
		var stderr bytes.Buffer
		if rc := realMain(args, nil, &bytes.Buffer{}, &stderr); rc != 2 || !strings.Contains(stderr.String(), "usage:") {
			t.Errorf("%q = %d, %q, want 2 with the usage", args, rc, stderr.String())
		}
	}
}
