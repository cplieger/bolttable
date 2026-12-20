package bolttable_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

func init() {
	childActions["health-past-fsize"] = healthPastFileSizeLimit
}

func TestWriteHealthCountsStorageFailuresOnly(t *testing.T) {
	var f metaFault
	faults := f.faults()
	commitErr := errors.New("commit fault")
	failNext := false
	faults.Commit = func(context.Context) error {
		if failNext {
			failNext = false
			return commitErr
		}
		return nil
	}
	db, users, _ := callbackStoreAt(t, bolttabletest.WithFaults(storeOptions(), faults))
	h := db.WriteHealth()
	if h != db.WriteHealth() {
		t.Error("DB.WriteHealth answers another value at a second call")
	}
	if r := h.Record(); !h.Healthy() || r.Failures != 0 || r.Failing || r.Fenced || r.LastErr != nil {
		t.Fatalf("a new open's record = %+v, want empty and healthy", r)
	}
	if err := db.Update(t.Context(), putRow(users, 1, 1)); err != nil {
		t.Fatal(err)
	}
	if r := h.Record(); r.LastOK.IsZero() || r.Failures != 0 {
		t.Errorf("after a success: %+v, want LastOK set and no failure", r)
	}
	appErr := errors.New("app")
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	noFailure := map[string]func() error{
		"fn's own error": func() error {
			return db.Update(t.Context(), func(tx *bolttable.Tx) error { _ = put(tx, "x"); return appErr })
		},
		"a clean refusal": func() error {
			_ = db.Update(t.Context(), putRow(users, 5, 1))
			return db.Update(t.Context(), func(tx *bolttable.Tx) error { return users.Insert(tx, 5, &row{N: 2}) })
		},
		"ErrMisuse": func() error { return db.Update(t.Context(), nil) },
		"a context": func() error { return db.Update(cancelled, putRow(users, 6, 1)) },
		"a poisoned run": func() error {
			return db.Update(t.Context(), func(tx *bolttable.Tx) error { return users.Put(tx, 7, nil) })
		},
	}
	for name, call := range noFailure {
		if err := call(); err == nil {
			t.Fatalf("%s answered nil", name)
		}
		if r := h.Record(); r.Failures != 0 || r.Failing {
			t.Errorf("after %s: %+v, want no failure recorded", name, r)
		}
	}
	failNext = true
	if err := db.Update(t.Context(), putRow(users, 2, 1)); !errors.Is(err, bolttable.ErrCommit) {
		t.Fatalf("a Faults.Commit failure = %v, want ErrCommit", err)
	}
	r := h.Record()
	if r.Failures != 1 || !r.Failing || r.Fenced || !errors.Is(r.LastErr, bolttable.ErrCommit) || r.FirstFailed.IsZero() || h.Healthy() {
		t.Errorf("after ErrCommit: %+v, want one failure, failing, unfenced, unhealthy", r)
	}
	failNext = true
	if err := db.Update(t.Context(), putRow(users, 2, 1)); !errors.Is(err, bolttable.ErrCommit) {
		t.Fatalf("a second Faults.Commit failure = %v, want ErrCommit", err)
	}
	if r2 := h.Record(); r2.Failures != 2 || !r2.FirstFailed.Equal(r.FirstFailed) || r2.LastFailed.Before(r.LastFailed) {
		t.Errorf("after a second failure: %+v, want two failures, FirstFailed kept at %v", r2, r.FirstFailed)
	}
	if err := db.Update(t.Context(), putRow(users, 3, 1)); err != nil {
		t.Fatal(err)
	}
	if r := h.Record(); r.Failures != 2 || r.Failing || !r.FirstFailed.IsZero() || !errors.Is(r.LastErr, bolttable.ErrCommit) || !h.Healthy() {
		t.Errorf("after the next success: %+v, want healthy, the failure kept in Failures and LastErr", r)
	}
	f.armed.Store(true)
	_ = db.Update(t.Context(), putRow(users, 4, 1))
	f.armed.Store(false)
	r = h.Record()
	if r.Failures != 3 || !r.Failing || !r.Fenced || !errors.Is(r.LastErr, bolttable.ErrCommitUnknown) {
		t.Errorf("after ErrCommitUnknown: %+v, want three failures, failing and fenced", r)
	}
	for range 2 {
		wantFenced(t, "a fenced Update", db.Update(t.Context(), putRow(users, 9, 1)))
	}
	if r := h.Record(); r.Failures != 3 || !r.Fenced {
		t.Errorf("after fenced refusals: %+v, want no failure added", r)
	}
}

func TestWriteHealthMemoryFaultCounts(t *testing.T) {
	db := openStore(t, newStore(t))
	t.Cleanup(bolttable.SetCommitHook(func(func() error) error {
		memoryFault()
		return nil
	}))
	err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "x") })
	if !errors.Is(err, bolttable.ErrCommit) || !errors.Is(err, bolttable.ErrReadFault) {
		t.Fatalf("the faulted commit = %v, want ErrCommit and ErrReadFault", err)
	}
	if r := db.WriteHealth().Record(); r.Failures != 1 || !r.Failing || !r.Fenced {
		t.Errorf("record = %+v, want one failure, fenced: the engine did not finish the commit", r)
	}
}

func TestWriteHealthCommitOrder(t *testing.T) {
	t.Run("across a Live reopen", liveWriteHealthAcrossReopen)
	commitErr := errors.New("commit fault")
	failing := make(chan struct{})
	faults := bolttabletest.Faults{Commit: func(ctx context.Context) error {
		if ctx.Value(commitKey{}) != nil {
			close(failing)
			return commitErr
		}
		return nil
	}}
	hold, inHold := make(chan struct{}), make(chan struct{})
	o := bolttabletest.WithFaults(storeOptions(), faults)
	first := true
	o.OnCommit = func(context.Context, bolttable.Change) {
		if first {
			first = false
			close(inHold)
			<-hold
		}
	}
	db, users := callbackStore(t, o)
	done := make(chan error, 1)
	go func() { done <- db.Update(t.Context(), putRow(users, 1, 1)) }()
	await(t, inHold, "the blocked OnCommit")
	later := make(chan error, 1)
	go func() { later <- db.Update(context.WithValue(t.Context(), commitKey{}, true), putRow(users, 2, 1)) }()
	await(t, failing, "the commit fault")
	close(hold)
	if err := await(t, done, "the blocked call"); err != nil {
		t.Fatal(err)
	}
	if err := await(t, later, "the later commit"); !errors.Is(err, bolttable.ErrCommit) {
		t.Fatalf("the later commit = %v, want ErrCommit", err)
	}
	if r := db.WriteHealth().Record(); !r.Failing {
		t.Errorf("record = %+v, want failing: the blocked call's success was recorded before the later failure", r)
	}
}

func TestPreMetaFailureHealsByItself(t *testing.T) {
	path := newStore(t)
	cmd := exec.CommandContext(watchContext(t), os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"=health-past-fsize", childEnv+"_PATH="+path)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = stdin.Close()
	if out, err := cmd.Output(); err != nil || string(out) != "ready\n" {
		t.Fatalf("child: %v, %q: %s", err, out, stderr.String())
	}
}

// healthPastFileSizeLimit runs in a child process: a commit that grows the
// file past RLIMIT_FSIZE records one failure and no fence, a no-op Update
// leaves the value failing, and the next real commit heals it.
func healthPastFileSizeLimit(path string) error {
	ctx := context.Background()
	s, err := newStoreSchema()
	if err != nil {
		return err
	}
	db, err := bolttable.Open(ctx, path, s, storeOptions())
	if err != nil {
		return err
	}
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	restoreLimit, err := limitFileSize(fi.Size())
	if err != nil {
		return err
	}
	grow := func(tx *bolttable.Tx) error {
		return bolttable.TxPut(tx, []byte("big"), make([]byte, fi.Size()+1<<20))
	}
	if err := db.Update(ctx, grow); !errors.Is(err, bolttable.ErrCommit) {
		return errors.New("the commit past RLIMIT_FSIZE did not answer ErrCommit")
	}
	h := db.WriteHealth()
	if r := h.Record(); r.Failures != 1 || !r.Failing || r.Fenced || db.Err() != nil {
		return errors.New("the growth failure did not record exactly one unfenced failure")
	}
	if err := restoreLimit(); err != nil {
		return err
	}
	if err := db.Update(ctx, func(*bolttable.Tx) error { return nil }); err != nil {
		return err
	}
	if h.Healthy() {
		return errors.New("a no-op Update healed the value")
	}
	if err := db.Update(ctx, grow); err != nil {
		return err
	}
	if !h.Healthy() {
		return errors.New("the next real commit did not heal the value")
	}
	closeCtx, cancel := context.WithTimeout(ctx, waitLimit())
	defer cancel()
	if err := db.Close(closeCtx); err != nil {
		return err
	}
	holdUntilStdinCloses()
	return nil
}

// limitFileSize sets RLIMIT_FSIZE to size with SIGXFSZ ignored, and
// answers the function that lifts it again.
func limitFileSize(size int64) (restore func() error, err error) {
	signal.Ignore(syscall.SIGXFSZ)
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		return nil, err
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: uint64(size), Max: limit.Max}); err != nil {
		return nil, err
	}
	return func() error { return syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit) }, nil
}
