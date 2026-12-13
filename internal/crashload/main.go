// Command crashload is bolttable's crash-image suite: "crashload suite
// -work <dir>" runs the workload on a logged ext4 device and checks an
// image replayed to every log entry, or with -seed and -shard i/n only
// every n-th entry from entry i-1; "crashload run" is the workload and
// "crashload check" the check of one image.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"regexp"
	"slices"
	"strconv"
	"syscall"
)

func main() {
	os.Exit(realMain(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

const usage = `usage:
  crashload suite -work <dir> [-seed <n> [-shard <i>/<n>] | -controls-only]
  crashload run -dir <dir> -seed <n> [-sync] [-red | -red-publish]
  crashload check -dir <dir> -marks <file> -seed <n>`

// realMain runs one verb and answers the exit status: 0 when it passed, 1
// when it failed and 2 for a command line it refuses.
func realMain(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	fs := flag.NewFlagSet("crashload "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	switch args[0] {
	case "suite":
		return suiteVerb(fs, args[1:], stdout, stderr)
	case "run":
		return runVerb(fs, args[1:], stdin, stdout, stderr)
	case "check":
		return checkVerb(fs, args[1:], stderr)
	}
	fmt.Fprintln(stderr, usage)
	return 2
}

func suiteVerb(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	work := fs.String("work", "", "the suite's working directory")
	var sel sections
	fs.Int64Var(&sel.seed, "seed", 0, "run only this seed's workload and replay")
	fs.BoolVar(&sel.controlsOnly, "controls-only", false, "run only the red controls")
	shard := fs.String("shard", "", "with -seed, check only share i of n of the seed's entries")
	if fs.Parse(args) != nil || *work == "" || fs.NArg() != 0 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	sel.oneSeed = flagSet(fs, "seed")
	if sel.oneSeed && (sel.controlsOnly || !slices.Contains(seeds, sel.seed)) {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	if flagSet(fs, "shard") {
		var ok bool
		sel.shard, sel.shards, ok = parseShard(*shard)
		if !ok || !sel.oneSeed {
			fmt.Fprintln(stderr, usage)
			return 2
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return suite(ctx, *work, sel, stdout)
}

func runVerb(fs *flag.FlagSet, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	w := &workload{out: stdout, in: bufio.NewReader(stdin)}
	fs.StringVar(&w.dir, "dir", "", "the directory the store lives in")
	fs.Int64Var(&w.seed, "seed", 0, "the run's seed")
	fs.BoolVar(&w.sync, "sync", false, "wait for the suite's answer after each line")
	red := make([]*bool, len(redControls))
	for i, r := range redControls {
		red[i] = fs.Bool(r.flag, false, "the "+r.flag+" red control")
	}
	if fs.Parse(args) != nil || w.dir == "" || fs.NArg() != 0 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	var on []string
	for i, r := range redControls {
		if *red[i] {
			on = append(on, r.flag)
		}
	}
	defer w.applyControls(on)()
	if err := runPhases(w); err != nil {
		fmt.Fprintln(stderr, "crashload run:", err)
		return 1
	}
	return 0
}

func checkVerb(fs *flag.FlagSet, args []string, stderr io.Writer) int {
	dir := fs.String("dir", "", "the mounted image")
	marksFile := fs.String("marks", "", "the marks logged before the image's point")
	seed := fs.Int64("seed", 0, "the seed of the run that wrote the image")
	if fs.Parse(args) != nil || *dir == "" || *marksFile == "" || fs.NArg() != 0 || !flagSet(fs, "seed") {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	marks, err := readMarks(*marksFile)
	if err == nil {
		err = checkImage(image{dir: *dir, marks: marks, seed: *seed})
	}
	if err != nil {
		fmt.Fprintln(stderr, "crashload check:", err)
		return 1
	}
	return 0
}

var shardForm = regexp.MustCompile(`^([1-9][0-9]{0,3})/([1-9][0-9]{0,3})$`)

// parseShard reads -shard's i/n, 1 <= i <= n.
func parseShard(s string) (i, n int, ok bool) {
	m := shardForm.FindStringSubmatch(s)
	if m == nil {
		return 0, 0, false
	}
	i, _ = strconv.Atoi(m[1])
	n, _ = strconv.Atoi(m[2])
	return i, n, i <= n
}

// flagSet reports whether the command line set the flag name.
func flagSet(fs *flag.FlagSet, name string) bool {
	set := false
	fs.Visit(func(f *flag.Flag) { set = set || f.Name == name })
	return set
}
