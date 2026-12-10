package storecmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/snapshot"
)

// The exit codes, storecmd's one exit table.
const (
	exitDone     = 0 // the command's work is complete and durable
	exitRefused  = 1 // the store cannot do what was asked as asked; nothing changed
	exitUsage    = 2 // the arguments do not parse; nothing changed
	exitLocked   = 3 // the app or another command holds a part's lease or the key file's
	exitCheck    = 4 // a check failed; nothing installed
	exitUnfinish = 5 // an I/O failure, a lack of space or a signal stopped the command
)

// runFunc runs a parsed command on the held store, printing its outcome
// to stdout.
type runFunc func(ctx context.Context, o *snapshot.Offline, stdout io.Writer) error

// command is one row of the command table: parse checks its arguments, and
// opens any input file they name, before OpenOffline.
type command struct {
	parse func(args []string) (runFunc, error)
}

// commands is the command table, by name; each engine unit adds its rows.
var commands = map[string]command{}

// openOffline is snapshot.OpenOffline; tests replace it.
var openOffline = snapshot.OpenOffline

// Run parses args before OpenOffline, so a usage error touches nothing;
// then it runs the command, printing to stdout first what OpenOffline
// finished or abandoned and then the command's outcome, and to stderr a
// refusal's cause, and answers its exit code. ctx needs no deadline:
// main's signal context is the intended one.
//
//nolint:gocritic // hugeParam: the API takes the configuration by value, so the caller keeps its own
func Run(ctx context.Context, c Config, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return usage(stderr, "no command")
	}
	cmd, ok := commands[args[0]]
	if !ok {
		return usage(stderr, "unknown command "+args[0])
	}
	run, err := cmd.parse(args[1:])
	if err != nil {
		return usage(stderr, args[0]+": "+err.Error())
	}
	o, err := openOffline(ctx, c.Offline)
	if err != nil {
		return fail(stderr, args[0], err)
	}
	if out, ok := o.Finished(); ok {
		printFinished(stdout, &out)
	}
	err = errors.Join(run(ctx, o, stdout), o.Close())
	if err != nil {
		return fail(stderr, args[0], err)
	}
	return exitDone
}

func usage(stderr io.Writer, problem string) int {
	names := slices.Sorted(maps.Keys(commands))
	_, _ = fmt.Fprintf(stderr, "store: %s\nusage: store <command> [arguments]\ncommands: %s\n", problem, strings.Join(names, ", "))
	return exitUsage
}

// fail prints err and answers the exit code its class names.
func fail(stderr io.Writer, name string, err error) int {
	_, _ = fmt.Fprintf(stderr, "store %s: %v\n", name, err)
	switch {
	case errors.Is(err, bolttable.ErrLocked):
		return exitLocked
	case errors.Is(err, snapshot.ErrDamaged):
		return exitCheck
	case errors.Is(err, bolttable.ErrMisuse):
		return exitRefused
	}
	return exitUnfinish
}

// printFinished prints the interrupted install OpenOffline finished or
// abandoned: its operation ID and parts.
func printFinished(stdout io.Writer, out *snapshot.Outcome) {
	verb := "finished"
	if out.Abandoned {
		verb = "abandoned"
	}
	parts := make([]string, len(out.Parts))
	for i, p := range out.Parts {
		parts[i] = string(p.Part)
	}
	_, _ = fmt.Fprintf(stdout, "%s the interrupted %s %s: %s\n", verb, out.Op, out.ID, strings.Join(parts, ", "))
}
