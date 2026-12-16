package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cplieger/bolttable/v2/bolttabletest"
	"github.com/cplieger/bolttable/v2/internal/nosync"
)

// phase is one step of the workload with the oracle that checks every
// replayed image of it. A change that adds a durability path fills its row
// of phaseTable from its own file's init function, through register.
type phase struct {
	run    func(w *workload) error
	oracle oracle
	name   string
}

// An oracle checks one replayed image; nil means the image passes.
type oracle interface {
	check(img image) error
}

// image is one replayed point, mounted.
type image struct {
	dir   string   // the mounted copy of the image
	marks []string // the marks logged before the point, in order
	seed  int64    // the run's seed, which derives every payload
}

// phaseTable is the tag's required phases, v2.0.0-dev.1's and then the
// ones added since, in the order the workload runs them; a phase whose run
// is nil is missing from the tree, which fails the suite.
var phaseTable = []*phase{
	{name: "directory-create"},
	{name: "new-store"},
	{name: "publish"},
	{name: "commit"},
	{name: "meta"},
	{name: "copies"},
	{name: "replace"},
	{name: "rows-and-indexes"},
	{name: "counters-and-cascades"},
	{name: "sequences"},
	{name: "stamp"},
	{name: "write-fence"},
	{name: "live-open"},
	{name: "live-close"},
	{name: "live-reopen"},
	{name: "clear"},
}

// register fills the named phase of the table; a name not in it, a phase
// already filled or a nil run is a defect of the build.
func register(name string, run func(w *workload) error, o oracle) {
	if run == nil {
		panic("crashload: phase " + name + " has no run")
	}
	for _, p := range phaseTable {
		if p.name != name {
			continue
		}
		if p.run != nil {
			panic("crashload: phase " + name + " registered twice")
		}
		p.run, p.oracle = run, o
		return
	}
	panic("crashload: no phase " + name + " in the table")
}

// missingPhases names the table's phases the tree has not built.
func missingPhases() []string {
	var missing []string
	for _, p := range phaseTable {
		if p.run == nil {
			missing = append(missing, p.name)
		}
	}
	return missing
}

// redControl is a run whose images the check must fail on some point,
// proving the suite detects what it controls; apply sets its fault in the
// workload's process. The suite runs each before the real workload and
// stops its replay at the first failing image. syncsOff marks a control
// under which no commit syncs its meta write, so the meta-page fault
// cannot fail one at its sync.
type redControl struct {
	apply    func() (restore func())
	flag     string
	syncsOff bool
}

var redControls = []redControl{
	{flag: "red-publish", apply: bolttabletest.SkipPublicationSyncs},
	{flag: "red", apply: engineSyncsOff, syncsOff: true},
}

// engineSyncsOff turns on bbolt's NoSync for every engine open of the run.
func engineSyncsOff() (restore func()) {
	nosync.Set(true)
	return func() { nosync.Set(false) }
}

// workload is one run of the workload over the directory dir.
type workload struct {
	out io.Writer
	// hookErr holds the marks the commit hooks failed to write.
	hookErr error
	in      *bufio.Reader
	dir     string
	// acked are the operations answered nil, in order, which a cold open
	// must find.
	acked []uint64
	seed  int64
	ops   uint64 // the last operation started
	// opens counts the run's writable opens and creations, the n of open-<n>.
	opens int
	// clockBack sets each operation's Op.Now this far behind the clock.
	clockBack time.Duration
	// failOp and fenceOp name the operation Faults.Commit fails and the
	// one Faults.AfterMeta fences, 0 for none; set only between calls.
	failOp, fenceOp uint64
	// mu holds one request and its answer together, so concurrent marks
	// never read each other's answers.
	mu     sync.Mutex
	hookMu sync.Mutex
	sync   bool
	// syncsOff is set under a red control under which no commit syncs its
	// meta write.
	syncsOff bool
	// rev is the revision of scratch's value codec every open declares,
	// 0 for 1; the clear phase raises it.
	rev int
}

// scratchRev is the revision of scratch's codec w's opens declare.
func (w *workload) scratchRev() int { return max(1, w.rev) }

// applyControls sets the faults of the red controls flags names and
// answers the function that restores them and w's syncsOff.
func (w *workload) applyControls(flags []string) (restore func()) {
	prev := w.syncsOff
	var restores []func()
	for _, r := range redControls {
		if slices.Contains(flags, r.flag) {
			restores = append(restores, r.apply())
			w.syncsOff = w.syncsOff || r.syncsOff
		}
	}
	return func() {
		for _, restore := range restores {
			restore()
		}
		w.syncsOff = prev
	}
}

// metaFault reports whether the write-fence phase fences through the
// device's meta-page fault: with -sync and the engine's syncs on.
func (w *workload) metaFault() bool { return w.sync && !w.syncsOff }

// commands are the lines the suite reads as requests, never as marks.
var commands = []string{"fault-arm", "fault-clear", "remount"}

// mark writes one mark line and, with -sync, waits for the suite's answer,
// so the mark sits in the device's log where the workload recorded it.
func (w *workload) mark(line string) error {
	if line == "" || strings.ContainsAny(line, "\n\r") {
		return fmt.Errorf("mark %q is not one line", line)
	}
	if verb, _, _ := strings.Cut(line, " "); isCommand(verb) {
		return fmt.Errorf("mark %q reads as the suite's command", line)
	}
	return w.request(line)
}

// markOpen writes the next open's open-<n> mark.
func (w *workload) markOpen() error {
	if err := w.hookError(); err != nil {
		return err
	}
	w.opens++
	return w.mark("open-" + strconv.Itoa(w.opens))
}

// request writes line and, with -sync, waits for the suite's answer.
func (w *workload) request(line string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := fmt.Fprintln(w.out, line); err != nil {
		return fmt.Errorf("write %q: %w", line, err)
	}
	if !w.sync {
		return nil
	}
	answer, err := w.in.ReadString('\n')
	if err != nil {
		return fmt.Errorf("no answer to %q: %w", line, err)
	}
	if answer != "ok\n" {
		return fmt.Errorf("answer %q to %q", answer, line)
	}
	return nil
}

func isCommand(verb string) bool { return slices.Contains(commands, verb) }

// runPhases runs each built phase in table order, stopping at the first
// failure.
func runPhases(w *workload) error {
	for _, p := range phaseTable {
		if p.run == nil {
			continue
		}
		if err := p.run(w); err != nil {
			return fmt.Errorf("phase %s: %w", p.name, err)
		}
	}
	return nil
}

// checkImage runs every built phase's oracle over img.
func checkImage(img image) error {
	var errs []error
	for _, p := range phaseTable {
		if p.run == nil || p.oracle == nil {
			continue
		}
		if err := p.oracle.check(img); err != nil {
			errs = append(errs, fmt.Errorf("phase %s: %w", p.name, err))
		}
	}
	return errors.Join(errs...)
}

// readMarks reads a marks file, one mark a line.
func readMarks(path string) ([]string, error) {
	b, err := os.ReadFile(path) //nolint:gosec // the suite's own marks file, named on the command line
	if err != nil {
		return nil, err
	}
	var marks []string
	for line := range strings.SplitSeq(strings.TrimSuffix(string(b), "\n"), "\n") {
		if line != "" {
			marks = append(marks, line)
		}
	}
	return marks, nil
}
