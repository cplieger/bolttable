package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

func init() {
	childActions["batch-runner-panic-nil"] = batchRunnerPanicNil
}

// Under GODEBUG=panicnil=1, recover answers nil for panic(nil), as it does
// for no panic: these callers' panic(nil) must still read as a failure.

func TestBatchMemberPanickingNilStoresNothing(t *testing.T) {
	t.Setenv("GODEBUG", "panicnil=1")
	db, _ := loggedStore(t)
	errPanicked := errors.New("the panic reached the caller")
	answer := make(chan error, 1)
	go func() {
		returned := false
		defer func() {
			if !returned {
				_ = recover()
				answer <- errPanicked
			}
		}()
		err := db.Batch(t.Context(), func(tx *bolttable.Tx) error {
			if err := put(tx, "p"); err != nil {
				return err
			}
			panic(nil)
		})
		returned = true
		answer <- err
	}()
	if err := await(t, answer, "the member's answer"); err == nil {
		t.Error("Batch = nil, want the member's panic or a failure")
	}
	if stored(t, db, "p") {
		t.Error("the member that panicked stored its write")
	}
}

func TestBatchRunnerPanickingNilGoesOn(t *testing.T) {
	cmd := exec.CommandContext(watchContext(t), os.Args[0])
	cmd.Env = append(os.Environ(), "GODEBUG=panicnil=1", childEnv+"=batch-runner-panic-nil", childEnv+"_PATH="+newStore(t))
	cmd.Stdin = strings.NewReader("")
	out, err := cmd.CombinedOutput()
	if ee, ok := errors.AsType[*exec.ExitError](err); !ok || ee.ExitCode() != 2 || !strings.Contains(string(out), "panic") {
		t.Errorf("child = %v: %s; want the runner's panic to end the process", err, out)
	}
}

// batchRunnerPanicNil runs one Batch whose group commit's BeforeMeta
// panics with nil and whose solo rerun's would not; it returns only when
// the runner took the panic for a Goexit.
func batchRunnerPanicNil(path string) error {
	s, err := newStoreSchema()
	if err != nil {
		return err
	}
	var calls atomic.Int32
	o := bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{BeforeMeta: func(bolttabletest.Commit) {
		if calls.Add(1) == 1 {
			panic(nil)
		}
	}})
	db, err := bolttable.Open(context.Background(), path, s, o)
	if err != nil {
		return err
	}
	err = db.Batch(context.Background(), func(tx *bolttable.Tx) error { return put(tx, "p") })
	return fmt.Errorf("batch returned %v", err)
}
