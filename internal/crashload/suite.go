package main

import (
	"bufio"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// The device and the run: the data device holds the filesystem the workload
// fills to ENOSPC in the rows-and-indexes phase, and the log device every
// write of a run, both sparse files.
const (
	dataSize      = 256 << 20
	logSize       = 4 << 30
	deviceSectors = dataSize / 512
	mountCmd      = "mount"
)

var (
	// teardownWait bounds each teardown; a variable so a test can wait less.
	teardownWait = 2 * time.Minute
	// seeds is the suite's fixed list; each red control runs the first.
	seeds = []int64{1, 2}
	// maxLogEntries is the entry count a run's log stays under.
	maxLogEntries = 20000
)

// coverageNotices are what the suite cannot cover, one ::notice each.
var coverageNotices = []string{
	"torn and reordered writes inside one flush epoch are not replayed",
	"engine short writes are not covered",
	"a device whose volatile cache acknowledges flushes it has not done is not covered",
	"filesystems other than ext4 are not covered; their claim rests on fsync semantics",
}

// host is the machine the suite changes; tests give it a fake.
type host struct {
	command   func(ctx context.Context, stdin, name string, args ...string) (string, error)
	mountinfo func() (string, error)
	missing   func(ctx context.Context) []string
}

var theHost = host{command: runCommand, mountinfo: readMountinfo, missing: missingEnvironment}

// selfPath is this binary, which the suite runs as the workload and the
// check.
var selfPath = func() string {
	if p, err := os.Executable(); err == nil {
		return p
	}
	return os.Args[0]
}()

// failStep, when set by a test, fails the first run of the step it names.
var failStep string

// runCommand runs name with args. A command ctx refused to start or ctx's
// end killed answers an error wrapping ctx's, so a caller can tell it from
// the command's own answer, which one that exited first keeps, a success
// included.
func runCommand(ctx context.Context, stdin, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var killed atomic.Bool
	cmd.Cancel = func() error {
		err := cmd.Process.Kill()
		killed.Store(err == nil)
		return err
	}
	out, err := cmd.CombinedOutput()
	switch {
	case err == nil:
	case cmd.ProcessState != nil && cmd.ProcessState.Success() && cut(ctx, err):
		err = nil
	case killed.Load() && sigkilled(cmd.ProcessState) && !errors.Is(err, ctx.Err()):
		err = fmt.Errorf("%w (%w)", ctx.Err(), err)
	}
	if err != nil {
		return string(out), fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

// sigkilled reports whether ps is a process a SIGKILL ended.
func sigkilled(ps *os.ProcessState) bool {
	if ps == nil {
		return false
	}
	ws, ok := ps.Sys().(syscall.WaitStatus)
	return ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL
}

func readMountinfo() (string, error) {
	b, err := os.ReadFile("/proc/self/mountinfo")
	return string(b), err
}

// missingEnvironment names what the host lacks for the suite: root, the
// commands it runs, loop devices and the device-mapper targets.
func missingEnvironment(ctx context.Context) []string {
	var missing []string
	if os.Geteuid() != 0 {
		missing = append(missing, "root")
	}
	for _, tool := range []string{"losetup", "dmsetup", "mkfs.ext4", mountCmd, "umount"} {
		if _, err := exec.LookPath(tool); err != nil {
			missing = append(missing, "the "+tool+" command")
		}
	}
	if _, err := os.Stat("/dev/loop-control"); err != nil {
		missing = append(missing, "loop devices (/dev/loop-control)")
	}
	if _, err := os.Stat("/dev/mapper/control"); err != nil {
		return append(missing, "device-mapper (/dev/mapper/control)")
	}
	if slices.Contains(missing, "the dmsetup command") {
		return missing
	}
	out, err := runCommand(ctx, "", "dmsetup", "targets")
	if err != nil {
		return append(missing, "device-mapper targets ("+err.Error()+")")
	}
	for _, target := range []string{"log-writes", "linear", "error"} {
		if !slices.ContainsFunc(strings.Split(out, "\n"), func(l string) bool {
			f := strings.Fields(l)
			return len(f) > 0 && f[0] == target
		}) {
			missing = append(missing, "the dm-"+target+" target")
		}
	}
	return missing
}

// prefixOf names everything the suite creates for the working directory
// work, so it touches nothing it did not create.
func prefixOf(work string) string {
	sum := sha256.Sum256([]byte(work))
	return "btcl-" + hex.EncodeToString(sum[:6])
}

// suiteRun is one suite's state: what it created, as teardowns to run in
// reverse, and whether it failed.
type suiteRun struct {
	ctx       context.Context
	out       io.Writer
	work      string
	prefix    string
	recordDir string   // the directory record writes and replay reads
	marks     []string // the marks of the current run, by index
	teardowns []teardown
	failed    bool
	seamFired bool
}

type teardown struct {
	undo func(ctx context.Context) error
	name string
}

// sections is what one run of the suite runs: every red control and every
// seed, one seed alone (oneSeed), or the red controls alone, so a caller
// can run them as parallel jobs.
type sections struct {
	seed         int64
	oneSeed      bool
	controlsOnly bool
}

// suite runs the sections sel selects in work and answers its exit
// status: 0 when every required phase is built, every red control it ran
// was detected and every image of every seed it ran passed.
func suite(ctx context.Context, work string, sel sections, out io.Writer) int {
	return runIn(ctx, work, out, func(s *suiteRun) { s.runAll(sel) })
}

// record runs seed's workload on a logged device in work and writes the
// log, the baseline image and the marks into dir for replay to check, so
// a seed's points can be checked in parallel; it answers 0 when every
// step passed.
func record(ctx context.Context, work, dir string, seed int64, out io.Writer) int {
	return runIn(ctx, work, out, func(s *suiteRun) {
		if s.setRecordDir(dir) {
			s.record(seed)
		}
	})
}

// replayRecord checks the points sh holds of the record in dir, which
// record wrote for seed, in work; it answers 0 when every one passed.
func replayRecord(ctx context.Context, work, dir string, seed int64, sh shard, out io.Writer) int {
	return runIn(ctx, work, out, func(s *suiteRun) {
		if s.setRecordDir(dir) {
			s.replayRecord(seed, sh)
		}
	})
}

// setRecordDir sets the record directory to dir made absolute, reporting
// whether absName took it.
func (s *suiteRun) setRecordDir(dir string) bool {
	abs, err := absName(dir)
	if err != nil {
		s.fail("the record directory: %v", err)
		return false
	}
	s.recordDir = abs
	return true
}

// runIn runs fn on a suite run in work, after the host's and the phase
// table's checks and with the state a killed run left removed, and
// answers 1 when any of them or fn failed. A start-up removal that fails,
// or that an interrupted run never starts, ends the run there: a sweep at
// its end would wait out the same holder again, and the next run's start
// removes that state.
func runIn(ctx context.Context, work string, out io.Writer, fn func(s *suiteRun)) int {
	s := &suiteRun{ctx: ctx, out: out}
	if missing := theHost.missing(ctx); len(missing) > 0 {
		for _, m := range missing {
			s.fail("the host lacks %s", m)
		}
		return 1
	}
	root, abs, err := openPrivate(work)
	if err != nil {
		s.fail("the working directory: %v", err)
		return 1
	}
	_ = root.Close()
	s.work, s.prefix = abs, prefixOf(abs)
	for _, n := range coverageNotices {
		fmt.Fprintf(out, "::notice title=crashload suite::%s\n", n)
	}
	for _, p := range missingPhases() {
		s.fail("required phase %s is missing", p)
	}
	if s.step("remove leftovers", s.removeLeftovers) != nil {
		return 1
	}
	fn(s)
	s.unwindTo(0)
	if err := s.removeLeftovers(); err != nil {
		s.fail("remove leftovers failed: %v", err)
	}
	if s.failed {
		return 1
	}
	return 0
}

func (s *suiteRun) fail(format string, args ...any) {
	s.failed = true
	fmt.Fprintf(s.out, "::error title=crashload suite::%s\n", fmt.Sprintf(format, args...))
}

// runAll runs each red control on the first seed, then every seed, as
// sel selects, and stops at the first failed step.
func (s *suiteRun) runAll(sel sections) {
	if sel.oneSeed {
		s.runSeed(sel.seed, "")
		return
	}
	for _, r := range redControls {
		detected, ok := s.runSeed(seeds[0], r.flag)
		if !ok {
			return
		}
		if !detected {
			s.fail("red control -%s passed every image", r.flag)
		}
	}
	if sel.controlsOnly {
		return
	}
	for _, seed := range seeds {
		if _, ok := s.runSeed(seed, ""); !ok {
			return
		}
	}
}

// step runs fn as the named step, failing the suite with its error; an
// ended context fails it as interrupted.
func (s *suiteRun) step(name string, fn func() error) error {
	if err := s.ctx.Err(); err != nil {
		s.fail("interrupted before %s: %v", name, err)
		return err
	}
	err := s.seam(name)
	if err == nil {
		err = fn()
	}
	switch {
	case err != nil && s.ctx.Err() != nil:
		s.fail("interrupted during %s: %v", name, err)
	case err != nil:
		s.fail("%s failed: %v", name, err)
	}
	return err
}

func (s *suiteRun) seam(name string) error {
	if name != failStep || s.seamFired {
		return nil
	}
	s.seamFired = true
	return errors.New("the suite's fault seam")
}

// push registers a teardown before the step it undoes acts, so every exit
// path runs it; each is idempotent.
func (s *suiteRun) push(name string, undo func(ctx context.Context) error) int {
	s.teardowns = append(s.teardowns, teardown{undo: undo, name: name})
	return len(s.teardowns) - 1
}

// unwindTo runs the teardowns above depth in reverse, each under its own
// deadline whether or not the suite's context ended; a failure is an
// ::error, and the next teardown still runs.
func (s *suiteRun) unwindTo(depth int) bool {
	ok := true
	for len(s.teardowns) > depth {
		td := s.teardowns[len(s.teardowns)-1]
		s.teardowns = s.teardowns[:len(s.teardowns)-1]
		ctx, cancel := context.WithTimeout(context.Background(), teardownWait)
		err := s.seam(td.name)
		if err == nil {
			err = td.undo(ctx)
		}
		cancel()
		if err != nil {
			s.fail("%s failed: %v", td.name, err)
			ok = false
		}
	}
	return ok
}

func (s *suiteRun) file(name string) string { return filepath.Join(s.work, s.prefix+"-"+name) }

func (s *suiteRun) recordFile(name string) string { return filepath.Join(s.recordDir, name) }

func (s *suiteRun) cmd(name string, args ...string) (string, error) {
	return theHost.command(s.ctx, "", name, args...)
}

// runSeed runs the workload once on a fresh logged device and checks the
// image at every log entry. detected reports that some image failed its
// check; ok is false when a step failed, which ends the suite.
func (s *suiteRun) runSeed(seed int64, red string) (detected, ok bool) {
	base := len(s.teardowns)
	defer s.unwindTo(base)
	wl, ok := s.logSeed(seed, red)
	if !ok {
		return false, false
	}
	detected, _, ok = s.replay(seed, red, wl, s.file("baseline.img"), shard{i: 1, n: 1})
	return detected, ok
}

// The files of a record: the baseline image, the log device and the
// workload's marks, by index.
const (
	recordBaseline = "baseline.img"
	recordLog      = "log.img"
	recordMarks    = "marks"
)

// record logs seed's run as runSeed does and writes it into the record
// directory.
func (s *suiteRun) record(seed int64) {
	base := len(s.teardowns)
	defer s.unwindTo(base)
	var rec *os.Root
	if s.step("open the record directory", func() (err error) {
		rec, err = s.openRecordDir()
		return err
	}) != nil {
		return
	}
	defer func() { _ = rec.Close() }()
	wl, ok := s.logSeed(seed, "")
	if !ok {
		return
	}
	if s.step("write the record", func() error {
		return writeRecord(rec, s.file("baseline.img"), s.file("log.img"), s.marks)
	}) == nil {
		fmt.Fprintf(s.out, "record seed=%d entries=%d points=%d\n", seed, len(wl.entries), len(wl.entries)+1)
	}
}

// openRecordDir opens the record directory as openPrivate does and
// refuses one that is the mount point or under it, or that holds anything.
func (s *suiteRun) openRecordDir() (*os.Root, error) {
	mnt := filepath.Join(s.work, "mnt")
	under := func(dir string) error {
		if rel, err := filepath.Rel(mnt, dir); err == nil && rel != ".." && !strings.HasPrefix(rel, "../") {
			return fmt.Errorf("the record directory %s is the suite's mount point or inside it", dir)
		}
		return nil
	}
	// Checked before openPrivate makes a directory, which could land under
	// the mount point, and again on the directory opened.
	dir, err := resolveExisting(s.recordDir)
	if err == nil {
		err = under(dir)
	}
	if err != nil {
		return nil, err
	}
	root, dir, err := openPrivate(dir)
	if err != nil {
		return nil, err
	}
	err = under(dir)
	var f *os.File
	if err == nil {
		f, err = root.Open(".")
	}
	if err == nil {
		var names []string
		names, err = f.Readdirnames(1)
		_ = f.Close()
		switch {
		case errors.Is(err, io.EOF):
			err = nil
		case err == nil:
			err = fmt.Errorf("the record directory %s holds %s; a record is written into an empty one", dir, names[0])
		}
	}
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	return root, nil
}

var (
	errDotDot   = errors.New("a directory name with a .. component")
	errDangling = errors.New("a dangling symlink")
)

// absName is dir made absolute. It refuses a ".." component: filepath.Abs
// folds it before the symlink ahead of it resolves, where the kernel
// resolves the symlink first.
func absName(dir string) (string, error) {
	if slices.Contains(strings.Split(filepath.ToSlash(dir), "/"), "..") {
		return "", fmt.Errorf("%s: %w", dir, errDotDot)
	}
	return filepath.Abs(dir)
}

// resolveExisting resolves the symlinks of p's longest existing ancestor
// and joins the rest of p to it. Only a name absent from its directory is
// missing: a dangling symlink is refused, since a directory made through
// it lands where the link points.
func resolveExisting(p string) (string, error) {
	var rest []string
	for {
		r, err := filepath.EvalSymlinks(p)
		if err == nil {
			return filepath.Join(append([]string{r}, rest...)...), nil
		}
		parent := filepath.Dir(p)
		_, lerr := os.Lstat(p)
		if lerr == nil && errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("%s: %w", p, errDangling)
		}
		if !errors.Is(lerr, os.ErrNotExist) || parent == p {
			return "", err
		}
		rest = append([]string{filepath.Base(p)}, rest...)
		p = parent
	}
}

// recordRemove removes a record file; a test makes it fail.
var recordRemove = (*os.Root).Remove

// writeRecord writes the baseline image, the log device and the marks
// into rec. Each file is created exclusive and a failed write removes only
// the files it created, so another run's record stays whole.
func writeRecord(rec *os.Root, baseline, logFile string, marks []string) error {
	var created []string
	create := func(name string) (*os.File, error) {
		f, err := rec.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			created = append(created, name)
		}
		return f, err
	}
	err := writeRecordFiles(create, baseline, logFile, marks)
	if err != nil {
		for _, name := range created {
			if rerr := recordRemove(rec, name); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				err = errors.Join(err, rerr)
			}
		}
	}
	return err
}

func writeRecordFiles(create func(name string) (*os.File, error), baseline, logFile string, marks []string) error {
	for _, f := range []struct{ name, src string }{{recordBaseline, baseline}, {recordLog, logFile}} {
		out, err := create(f.name)
		if err != nil {
			return err
		}
		if err := cloneInto(out, f.src); err != nil {
			return err
		}
	}
	out, err := create(recordMarks)
	if err != nil {
		return err
	}
	_, err = out.WriteString(strings.Join(append(slices.Clone(marks), ""), "\n"))
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	return err
}

// replayRecord checks the points sh holds of the record directory's record.
func (s *suiteRun) replayRecord(seed int64, sh shard) {
	base := len(s.teardowns)
	defer s.unwindTo(base)
	s.push("remove the backing files", func(context.Context) error { return s.removeFiles() })
	var wl *writeLog
	if s.step("read the record", func() error {
		err := os.MkdirAll(filepath.Join(s.work, "mnt"), 0o700)
		if err != nil {
			return err
		}
		if s.marks, err = readMarks(s.recordFile(recordMarks)); err != nil {
			return err
		}
		wl, err = s.readLog(s.recordFile(recordLog))
		return err
	}) != nil {
		return
	}
	if _, checked, ok := s.replay(seed, "", wl, s.recordFile(recordBaseline), sh); ok {
		fmt.Fprintf(s.out, "shard %d/%d seed=%d points=%d of %d\n", sh.i, sh.n, seed, checked, len(wl.entries)+1)
	}
}

// shard is the i-th of n shares of a replay's points, from 1: point p is
// in it when p mod n is i-1.
type shard struct{ i, n int }

func (sh shard) holds(p int) bool { return p%sh.n == sh.i-1 }

// parseShard reads "i/n", 1 <= i <= n.
func parseShard(s string) (shard, bool) {
	a, b, ok := strings.Cut(s, "/")
	i, err1 := strconv.Atoi(a)
	n, err2 := strconv.Atoi(b)
	if !ok || err1 != nil || err2 != nil || n < 1 || i < 1 || i > n {
		return shard{}, false
	}
	return shard{i: i, n: n}, true
}

// logSeed runs seed's workload on a fresh logged device and reads its log;
// ok is false when a step failed. The teardowns it pushes are the
// caller's to run.
func (s *suiteRun) logSeed(seed int64, red string) (wl *writeLog, ok bool) {
	data, logFile, mnt := s.file("data.img"), s.file("log.img"), filepath.Join(s.work, "mnt")
	logName, faultName := s.prefix+"-log", s.prefix+"-fault"
	s.marks = nil
	s.push("remove the backing files", func(context.Context) error { return s.removeFiles() })
	devices := s.push("detach loop devices", s.detachLoops)
	s.push("remove the log-writes target", s.removeTarget(logName))
	s.push("remove the fault target", s.removeTarget(faultName))
	s.push("unmount", unmount(mnt))
	var dataDev, logDev string
	steps := []struct {
		fn   func() error
		name string
	}{
		{name: "backing files", fn: func() error { return backingFiles(data, logFile, mnt) }},
		{name: "format", fn: func() error { _, err := s.cmd("mkfs.ext4", "-q", "-F", data); return err }},
		{name: "baseline", fn: func() error { return cloneFile(s.file("baseline.img"), data) }},
		{name: "data loop device", fn: func() (err error) { dataDev, err = s.attach(data); return err }},
		{name: "log loop device", fn: func() (err error) { logDev, err = s.attach(logFile); return err }},
		{name: "log-writes target", fn: func() error {
			_, err := s.cmd("dmsetup", "create", logName, "--table", fmt.Sprintf("0 %d log-writes %s %s", deviceSectors, dataDev, logDev))
			return err
		}},
		{name: "fault target", fn: func() error {
			_, err := s.cmd("dmsetup", "create", faultName, "--table", strings.TrimSuffix(plainTable(logName), "\n"))
			return err
		}},
		{name: "mount", fn: func() error { return s.mount("/dev/mapper/"+faultName, mnt) }},
		{name: "workload", fn: func() error { return s.workload(seed, red, mnt, logName, faultName) }},
	}
	for _, st := range steps {
		if s.step(st.name, st.fn) != nil {
			return nil, false
		}
	}
	// The log's last super block is written when its target is removed.
	if !s.unwindTo(devices) {
		return nil, false
	}
	if s.step("read the log", func() (err error) { wl, err = s.readLog(logFile); return err }) != nil {
		return nil, false
	}
	if len(wl.entries) >= maxLogEntries {
		s.fail("the log of seed %d holds %d entries, not under the limit of %d", seed, len(wl.entries), maxLogEntries)
		return nil, false
	}
	return wl, true
}

func backingFiles(data, logFile, mnt string) error {
	for _, f := range []struct {
		path string
		size int64
	}{{data, dataSize}, {logFile, logSize}} {
		if err := os.WriteFile(f.path, nil, 0o600); err != nil {
			return err
		}
		if err := os.Truncate(f.path, f.size); err != nil {
			return err
		}
	}
	return os.MkdirAll(mnt, 0o700)
}

func (s *suiteRun) removeFiles() error {
	matches, err := filepath.Glob(filepath.Join(s.work, s.prefix+"-*"))
	if err != nil {
		return err
	}
	var errs []error
	for _, m := range matches {
		if err := os.Remove(m); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	if err := os.Remove(filepath.Join(s.work, "mnt")); err != nil && !errors.Is(err, os.ErrNotExist) {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (s *suiteRun) attach(file string) (string, error) {
	out, err := s.cmd("losetup", "--find", "--show", file)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

func (s *suiteRun) mount(dev, dir string) error {
	_, err := s.cmd(mountCmd, "-t", "ext4", "-o", "noauto_da_alloc", dev, dir)
	return err
}

// plainTable maps every sector of the fault target onto the log-writes
// target.
func plainTable(logName string) string {
	return fmt.Sprintf("0 %d linear /dev/mapper/%s 0\n", deviceSectors, logName)
}

// swapTable loads table into the fault target and makes it live.
func (s *suiteRun) swapTable(name, table string) error {
	if _, err := theHost.command(s.ctx, table, "dmsetup", "load", name); err != nil {
		return err
	}
	_, err := s.cmd("dmsetup", "resume", name)
	return err
}

// workload runs the workload on mnt and answers its lines: each mark is
// sent to the log as m<k>, k its index in s.marks, and the three commands
// change the fault target or remount the filesystem.
func (s *suiteRun) workload(seed int64, red, mnt, logName, faultName string) error {
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	args := []string{"run", "-dir", mnt, "-seed", strconv.FormatInt(seed, 10), "-sync"}
	if red != "" {
		args = append(args, "-"+red)
	}
	cmd := exec.CommandContext(ctx, selfPath, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	answerErr := s.answer(bufio.NewScanner(stdout), stdin, mnt, logName, faultName)
	if answerErr != nil {
		cancel()
	}
	_ = stdin.Close()
	waitErr := cmd.Wait()
	switch {
	case answerErr != nil:
		return fmt.Errorf("seed %d: %w", seed, answerErr)
	case waitErr != nil:
		return fmt.Errorf("seed %d: the workload failed: %w: %s", seed, waitErr, lastLine(stderr.String()))
	}
	return nil
}

func (s *suiteRun) answer(lines *bufio.Scanner, stdin io.Writer, mnt, logName, faultName string) error {
	for lines.Scan() {
		line := lines.Text()
		fields := strings.Fields(line)
		var err error
		switch {
		case len(fields) > 0 && fields[0] == "fault-arm":
			var table string
			if table, err = faultTable(fields[1:], deviceSectors, "/dev/mapper/"+logName); err == nil {
				err = s.swapTable(faultName, table)
			}
		case line == "fault-clear":
			err = s.swapTable(faultName, plainTable(logName))
		case line == "remount":
			if _, err = s.cmd("umount", mnt); err == nil {
				err = s.mount("/dev/mapper/"+faultName, mnt)
			}
		default:
			_, err = s.cmd("dmsetup", "message", logName, "0", "mark", "m"+strconv.Itoa(len(s.marks)))
			s.marks = append(s.marks, line)
		}
		if err != nil {
			return fmt.Errorf("the workload's line %q: %w", line, err)
		}
		if _, err := io.WriteString(stdin, "ok\n"); err != nil {
			return fmt.Errorf("answer the workload: %w", err)
		}
	}
	return lines.Err()
}

func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	return lines[len(lines)-1]
}

// faultTable is the fault target's table with an error segment over each
// extent, start+count in 512-byte sectors of the device, and the log-writes
// target linearly everywhere else.
func faultTable(extents []string, sectors uint64, logDev string) (string, error) {
	if len(extents) == 0 {
		return "", errors.New("fault-arm names no extent")
	}
	type extent struct{ start, count uint64 }
	var xs []extent
	for _, e := range extents {
		a, b, ok := strings.Cut(e, "+")
		start, err1 := strconv.ParseUint(a, 10, 64)
		count, err2 := strconv.ParseUint(b, 10, 64)
		if !ok || err1 != nil || err2 != nil || count == 0 || start >= sectors || count > sectors-start {
			return "", fmt.Errorf("fault-arm extent %q is not start+count inside %d sectors", e, sectors)
		}
		xs = append(xs, extent{start, count})
	}
	slices.SortFunc(xs, func(a, b extent) int { return cmp.Compare(a.start, b.start) })
	var table strings.Builder
	at := uint64(0)
	for _, x := range xs {
		if x.start < at {
			return "", fmt.Errorf("fault-arm extents overlap at sector %d", x.start)
		}
		if x.start > at {
			fmt.Fprintf(&table, "%d %d linear %s %d\n", at, x.start-at, logDev, at)
		}
		fmt.Fprintf(&table, "%d %d error\n", x.start, x.count)
		at = x.start + x.count
	}
	if at < sectors {
		fmt.Fprintf(&table, "%d %d linear %s %d\n", at, sectors-at, logDev, at)
	}
	return table.String(), nil
}

func (s *suiteRun) readLog(path string) (*writeLog, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	wl, err := readLog(f, fi.Size())
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	s.push("close the replay files", func(context.Context) error { return f.Close() })
	wl.imageSize = dataSize
	return wl, nil
}

// replay applies the log entry by entry to a copy of baseline and checks
// a disposable copy of the image at every point sh holds, from the
// baseline itself (point 0) to the last entry; detected reports a failed
// check and checked counts the points checked. A red control's run stops
// at its first failed check, which is all it must show.
func (s *suiteRun) replay(seed int64, red string, wl *writeLog, baseline string, sh shard) (detected bool, checked int, ok bool) {
	img, ok := s.replayImage(baseline)
	if !ok {
		return false, 0, false
	}
	mnt := filepath.Join(s.work, "mnt")
	n := len(wl.entries)
	for p := 0; p <= n; p++ {
		if p > 0 && s.step("replay", func() error { return wl.apply(img, wl.entries[p-1]) }) != nil {
			return detected, checked, false
		}
		if !sh.holds(p) {
			continue
		}
		failed, ok := s.checkPoint(seed, red, p, wl, img, mnt)
		if !ok {
			return detected, checked, false
		}
		checked++
		if failed && red != "" {
			return true, checked, true
		}
		detected = detected || failed
	}
	return detected, checked, true
}

// replayImage opens a fresh copy of baseline for the replay; ok is false
// when a step failed.
func (s *suiteRun) replayImage(baseline string) (img *os.File, ok bool) {
	replayed := s.file("replay.img")
	if s.step("replay", func() (err error) {
		if err = cloneFile(replayed, baseline); err == nil {
			img, err = os.OpenFile(replayed, os.O_RDWR, 0)
		}
		return err
	}) != nil {
		return nil, false
	}
	s.push("close the replay files", func(context.Context) error { return img.Close() })
	return img, true
}

// checkPoint checks the image at point p and prints its line; failed
// reports a failed check, ok is false when a step failed. A red control's
// failing check is what it must cause, so it fails nothing and a notice
// names its entry.
func (s *suiteRun) checkPoint(seed int64, red string, p int, wl *writeLog, img *os.File, mnt string) (failed, ok bool) {
	n := len(wl.entries)
	marks, err := s.marksOf(wl.marksBefore(p))
	if err != nil {
		s.fail("seed %d entry %d/%d: %v", seed, p, n, err)
		return false, false
	}
	last := ""
	if len(marks) > 0 {
		last = marks[len(marks)-1]
	}
	stepOK, checkErr := s.point(seed, img, marks, mnt)
	switch {
	case !stepOK:
		return false, false
	case checkErr == nil:
		fmt.Fprintf(s.out, "point seed=%d entry=%d/%d mark=%q ok\n", seed, p, n, last)
		return false, true
	}
	fmt.Fprintf(s.out, "point seed=%d entry=%d/%d mark=%q failed: %v\n", seed, p, n, last, checkErr)
	if red == "" {
		s.fail("seed %d entry %d/%d after mark %q: check failed: %v", seed, p, n, last, checkErr)
	} else {
		fmt.Fprintf(s.out, "::notice title=crashload suite::red control -%s failed first at seed=%d entry=%d/%d mark=%q\n", red, seed, p, n, last)
	}
	return true, true
}

// marksOf maps the log's mark names back to the workload's lines.
func (s *suiteRun) marksOf(names []string) ([]string, error) {
	marks := make([]string, 0, len(names))
	for _, name := range names {
		k, err := strconv.Atoi(strings.TrimPrefix(name, "m"))
		if !strings.HasPrefix(name, "m") || err != nil || k < 0 || k >= len(s.marks) {
			return nil, fmt.Errorf("the log holds mark %q, which the suite never sent", name)
		}
		marks = append(marks, s.marks[k])
	}
	return marks, nil
}

// point mounts a disposable copy of img and runs the check on it under
// the run's seed. stepOK is false when a step failed; checkErr is the
// check's failure.
func (s *suiteRun) point(seed int64, img *os.File, marks []string, mnt string) (stepOK bool, checkErr error) {
	depth := len(s.teardowns)
	defer func() { stepOK = s.unwindTo(depth) && stepOK }()
	copyPath, marksPath := s.file("point.img"), s.file("marks")
	s.push("remove the backing files", func(context.Context) error {
		return errors.Join(removeIfPresent(copyPath), removeIfPresent(marksPath))
	})
	s.push("detach loop devices", s.detachLoops)
	s.push("unmount", unmount(mnt))
	if s.step("replay", func() error {
		if err := cloneFile(copyPath, img.Name()); err != nil {
			return err
		}
		if err := os.WriteFile(marksPath, []byte(strings.Join(append(slices.Clone(marks), ""), "\n")), 0o600); err != nil {
			return err
		}
		dev, err := s.attach(copyPath)
		if err != nil {
			return err
		}
		return s.mount(dev, mnt)
	}) != nil {
		return false, nil
	}
	if err := s.ctx.Err(); err != nil {
		s.fail("interrupted before check: %v", err)
		return false, nil
	}
	if err := s.seam("check"); err != nil {
		return true, err
	}
	out, err := exec.CommandContext(s.ctx, selfPath, "check", "-dir", mnt, "-marks", marksPath, "-seed", strconv.FormatInt(seed, 10)).CombinedOutput()
	if s.ctx.Err() != nil {
		s.fail("interrupted during check: %v", s.ctx.Err())
		return false, nil
	}
	if err != nil {
		return true, fmt.Errorf("%w: %s", err, lastLine(string(out)))
	}
	return true, nil
}

func removeIfPresent(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// removeLeftovers removes the state a killed run left, and the run's own
// at the suite's end: every mount stacked on the suite's mount point, then
// targets, then loop devices, then the prefixed files. Each device phase has its own deadline, so a holder one
// phase waited out leaves the next its whole wait. A mount anywhere else
// in the working directory is not the suite's, and stays.
func (s *suiteRun) removeLeftovers() error {
	for _, phase := range []func(context.Context) error{unmount(filepath.Join(s.work, "mnt")), s.removeTargets, s.detachLoops} {
		ctx, cancel := context.WithTimeout(context.Background(), teardownWait)
		err := phase(ctx)
		cancel()
		if err != nil {
			return err
		}
	}
	return s.removeFiles()
}

// converge removes the items list answers until it answers none, pausing
// after a round that held a refusal, since a check a killed run left can
// hold the mount and a device probe a target for a moment. When ctx ends
// it answers the refusal of each item last seen refused, so the holder of
// what is left stays named; a command ctx cut short is no refusal.
func converge(ctx context.Context, what string, list func(context.Context) ([]string, error), remove func(context.Context, string) error) error {
	refused := map[string]error{}
	for ctx.Err() == nil {
		items, err := list(ctx)
		if err != nil && !cut(ctx, err) {
			return err
		}
		if err == nil && len(items) == 0 {
			return nil
		}
		if err == nil {
			maps.DeleteFunc(refused, func(item string, _ error) bool { return !slices.Contains(items, item) })
		}
		removeEach(ctx, items, refused, remove)
		if ctx.Err() != nil || len(refused) > 0 && !pause(ctx) {
			break
		}
	}
	if len(refused) == 0 {
		return fmt.Errorf("%s: %w", what, ctx.Err())
	}
	var errs []error
	for _, item := range slices.Sorted(maps.Keys(refused)) {
		errs = append(errs, refused[item])
	}
	return errors.Join(errs...)
}

func removeEach(ctx context.Context, items []string, refused map[string]error, remove func(context.Context, string) error) {
	for _, item := range items {
		if ctx.Err() != nil {
			return
		}
		switch err := remove(ctx, item); {
		case err == nil:
			delete(refused, item)
		case !cut(ctx, err):
			refused[item] = err
		}
	}
}

// cut reports whether err is a command's end that ctx caused rather than
// the command's own answer, which runCommand wraps ctx's error into.
func cut(ctx context.Context, err error) bool {
	return ctx.Err() != nil && errors.Is(err, ctx.Err())
}

func pause(ctx context.Context) bool {
	t := time.NewTimer(100 * time.Millisecond)
	defer t.Stop()
	select {
	case <-t.C:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

// removeTargets removes the prefixed targets; one another is stacked on
// refuses until that one is gone, and goes in a later round.
func (s *suiteRun) removeTargets(ctx context.Context) error {
	return converge(ctx, "remove the targets", func(ctx context.Context) ([]string, error) {
		return prefixedTargets(ctx, s.prefix)
	}, dmRemove)
}

func (s *suiteRun) removeTarget(name string) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		return converge(ctx, "remove "+name, func(ctx context.Context) ([]string, error) {
			targets, err := prefixedTargets(ctx, s.prefix)
			return slices.DeleteFunc(targets, func(t string) bool { return t != name }), err
		}, dmRemove)
	}
}

func dmRemove(ctx context.Context, name string) error {
	_, err := theHost.command(ctx, "", "dmsetup", "remove", name)
	return err
}

// unmount answers a teardown that unmounts every mount stacked on dir. The
// item is the stack's depth, so a refusal of a layer gone is dropped. Only
// the suite mounts on its own mount point, so no other mount takes a
// refused layer's depth between two lists.
func unmount(dir string) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		return converge(ctx, "unmount "+dir, func(context.Context) ([]string, error) {
			n, err := mountsAt(dir)
			if n == 0 {
				return nil, err
			}
			return []string{strconv.Itoa(n)}, err
		}, func(ctx context.Context, _ string) error {
			_, err := theHost.command(ctx, "", "umount", dir)
			return err
		})
	}
}

// detachLoops detaches the prefixed loop devices. A device a probe still
// holds needs no retry: the kernel's detach of a busy device answers
// success and frees it once its last holder closes it (loop_clr_fd sets
// LO_FLAGS_AUTOCLEAR: https://github.com/torvalds/linux/blob/v6.12/drivers/block/loop.c).
func (s *suiteRun) detachLoops(ctx context.Context) error {
	loops, err := prefixedLoops(ctx, s.work, s.prefix)
	if err != nil {
		return err
	}
	var errs []error
	for _, l := range loops {
		dev, _, _ := strings.Cut(l, " ")
		if _, err := theHost.command(ctx, "", "losetup", "--detach", dev); err != nil && s.loopListed(ctx, l) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// loopListed reports whether loop ("device file") is still listed, so a
// failed detach of a device the kernel released after the list counts as
// detached (detachLoops).
func (s *suiteRun) loopListed(ctx context.Context, loop string) bool {
	loops, err := prefixedLoops(ctx, s.work, s.prefix)
	return err != nil || slices.Contains(loops, loop)
}

// mountPoints answers every mount point of the mount table, one per
// mount, from its fifth field with its octal escapes decoded.
func mountPoints() ([]string, error) {
	info, err := theHost.mountinfo()
	if err != nil {
		return nil, err
	}
	var mounts []string
	for line := range strings.SplitSeq(info, "\n") {
		if f := strings.Fields(line); len(f) >= 5 {
			mounts = append(mounts, unescapeMount(f[4]))
		}
	}
	return mounts, nil
}

// mountsAt answers how many mounts are stacked on dir.
func mountsAt(dir string) (int, error) {
	mounts, err := mountPoints()
	n := 0
	for _, m := range mounts {
		if m == dir {
			n++
		}
	}
	return n, err
}

func unescapeMount(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if n, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(n))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func prefixedTargets(ctx context.Context, prefix string) ([]string, error) {
	out, err := theHost.command(ctx, "", "dmsetup", "ls")
	if err != nil {
		return nil, err
	}
	var names []string
	for line := range strings.SplitSeq(out, "\n") {
		if f := strings.Fields(line); len(f) > 0 && strings.HasPrefix(f[0], prefix+"-") {
			names = append(names, f[0])
		}
	}
	return names, nil
}

// prefixedLoops answers "device file" for each loop device over a file of
// work carrying prefix.
func prefixedLoops(ctx context.Context, work, prefix string) ([]string, error) {
	out, err := theHost.command(ctx, "", "losetup", "--list", "--noheadings", "--output", "NAME,BACK-FILE")
	if err != nil {
		return nil, err
	}
	var loops []string
	for line := range strings.SplitSeq(out, "\n") {
		dev, file, ok := strings.Cut(strings.TrimSpace(line), " ")
		file = strings.TrimSuffix(strings.TrimSpace(file), " (deleted)")
		if ok && filepath.Dir(file) == work && strings.HasPrefix(filepath.Base(file), prefix+"-") {
			loops = append(loops, dev+" "+file)
		}
	}
	return loops, nil
}
