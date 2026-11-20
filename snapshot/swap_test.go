package snapshot

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/internal/wirestand"
)

// The fixture job's record, the row its later transactions write, and the
// poller's row; the source archive's rows never use these keys.
const (
	jobRecord   = 900
	jobProgress = 901
	pollerRow   = 902
)

// A job record's states, held as the record item's name.
const (
	jobRunning     = "job running"
	jobInterrupted = "job interrupted"
)

// interruptJobs is the fixture job runner's OnOpen hook: a record still
// running in the opened file reads interrupted, as at a restart.
func interruptJobs(db *bolttable.DB) error {
	return db.Update(context.Background(), func(tx *bolttable.Tx) error {
		rec, found, err := productItems.Get(tx.Read(), jobRecord)
		if err != nil || !found || rec.Name != jobRunning {
			return err
		}
		return productItems.Put(tx, jobRecord, &item{Name: jobInterrupted})
	})
}

// poller is an internal writer whose tick writes one product row: an
// ErrClosed answer is a skipped tick, any other error a failure.
type poller struct {
	live                   *bolttable.Live
	wrote, skipped, failed int
}

func (p *poller) tick(ctx context.Context) error {
	err := p.live.Update(ctx, func(tx *bolttable.Tx) error {
		return productItems.Put(tx, pollerRow, &item{Name: "polled"})
	})
	switch {
	case err == nil:
		p.wrote++
	case errors.Is(err, bolttable.ErrClosed):
		p.skipped++
	default:
		p.failed++
	}
	return err
}

// itemIn is the name of the item at key in the product file at path,
// which no process holds open.
func itemIn(t *testing.T, path string, key uint64) (string, bool) {
	t.Helper()
	db, err := bolttable.OpenReadOnly(path, productSchema, bolttable.ReadOptions{})
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = db.Close() }()
	name, found := itemOf(t, db.View, key)
	return name, found
}

// itemOf is the name of the item at key read through view.
func itemOf(t *testing.T, view func(context.Context, func(*bolttable.ReadTx) error) error, key uint64) (string, bool) {
	t.Helper()
	var name string
	var found bool
	if err := view(t.Context(), func(tx *bolttable.ReadTx) error {
		rec, ok, err := productItems.Get(tx, key)
		name, found = rec.Name, ok
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return name, found
}

// fileServed names the product file tx reads: "old" for the process's
// own, "new" for the source archive's, "mixed" otherwise.
func fileServed(tx *bolttable.ReadTx) (string, error) {
	_, own, err := productItems.Get(tx, targetItem)
	if err != nil {
		return "", err
	}
	_, source, err := productItems.Get(tx, 1)
	switch {
	case err != nil:
		return "", err
	case own && !source:
		return "old", nil
	case source && !own:
		return "new", nil
	}
	return "mixed", nil
}

// waitSwapping waits until l refuses calls for a swap.
func waitSwapping(t *testing.T, l *bolttable.Live) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := l.Pin(); errors.Is(err, bolttable.ErrClosed) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the handle did not start swapping within 10 s")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestWriteDuringSwapIsSkippedTick(t *testing.T) {
	hfs := &hookFS{}
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) { c.fs = hfs }})
	p := &poller{live: lf.c.data.live}
	var during error
	var ticked bool
	hfs.fail = func(_ []fsCall, c fsCall) error {
		if c.op == "rename" && c.paths[0] == lf.paths.Data && !ticked {
			ticked = true
			during = p.tick(t.Context())
		}
		return nil
	}
	lf.mustImport(t, sourceArchive(t, partData), partData)
	if !ticked {
		t.Fatal("the data file was never set aside")
	}
	if !errors.Is(during, bolttable.ErrClosed) {
		t.Errorf("a tick during the swap = %v, want ErrClosed", during)
	}
	if p.failed != 0 || p.skipped != 1 {
		t.Errorf("the poller counted %d failures and %d skipped ticks, want 0 and 1", p.failed, p.skipped)
	}
	if lf.itemFound(t, pollerRow) {
		t.Error("the tick during the swap wrote into the imported file")
	}
	if _, found := itemIn(t, preImportName(lf.paths.Data), pollerRow); found {
		t.Error("the tick during the swap wrote into the replaced file")
	}
	if err := p.tick(t.Context()); err != nil {
		t.Errorf("a tick after the import = %v", err)
	}
	if !lf.itemFound(t, pollerRow) {
		t.Error("a tick after the import did not land in the imported file")
	}
}

func TestPinnedJobCommitsNothingAcrossImport(t *testing.T) {
	hfs := &hookFS{}
	lf := importFixture(t, liveOptions{edit: func(c *engineConfig) {
		c.fs = hfs
		c.data.live.OnOpen(interruptJobs)
	}})
	pin, err := lf.c.data.live.Pin()
	if err != nil {
		t.Fatal(err)
	}
	if err := pin.Update(t.Context(), func(tx *bolttable.Tx) error {
		return productItems.Put(tx, jobRecord, &item{Name: jobRunning})
	}); err != nil {
		t.Fatal(err)
	}
	// Exported while the job runs, so the archive holds its record running.
	archive := exportBytes(t, lf.s, partData)

	// The job's next transaction is in flight when the swap starts, and its
	// commit callback is slow work the swap's close waits for.
	entered, release := make(chan struct{}), make(chan struct{})
	releaseJob := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseJob)
	var callbackDone, doneAtRename atomic.Bool
	second := make(chan error, 1)
	go func() {
		second <- pin.Update(context.WithoutCancel(t.Context()), func(tx *bolttable.Tx) error {
			tx.AfterCommit(func() {
				time.Sleep(200 * time.Millisecond)
				callbackDone.Store(true)
			})
			close(entered)
			<-release
			return productItems.Put(tx, jobProgress, &item{Name: "before the swap"})
		})
	}()
	waitClosed(t, entered, "the job's transaction")
	hfs.fail = func(_ []fsCall, c fsCall) error {
		if c.op == "rename" && c.paths[0] == lf.paths.Data {
			doneAtRename.Store(callbackDone.Load())
		}
		return nil
	}
	imported := make(chan error, 1)
	go func() {
		_, err := lf.run(context.WithoutCancel(t.Context()), archive, []string{partData}, false, false)
		imported <- err
	}()
	waitSwapping(t, lf.c.data.live)
	releaseJob()
	if err := <-second; err != nil {
		t.Errorf("the job's transaction in flight at the swap = %v", err)
	}
	if err := <-imported; err != nil {
		t.Fatalf("the import = %v", err)
	}
	if !doneAtRename.Load() {
		t.Error("the data file was renamed before the pinned transaction's commit returned")
	}

	err = pin.Update(t.Context(), func(tx *bolttable.Tx) error {
		return productItems.Put(tx, jobProgress, &item{Name: "after the swap"})
	})
	if !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("the job's write after the swap = %v, want ErrClosed", err)
	}
	if lf.itemFound(t, jobProgress) {
		t.Error("the job's write landed in the imported file")
	}
	if name, found := itemOf(t, lf.c.data.live.View, jobRecord); name != jobInterrupted {
		t.Errorf("the job's record in the opened file = %q (found %v), want %q", name, found, jobInterrupted)
	}
	if name, _ := itemIn(t, preImportName(lf.paths.Data), jobProgress); name != "before the swap" {
		t.Errorf("the replaced file's progress row = %q, want the commit made before the swap", name)
	}
}

func TestReadBeforeSwapFromOldFile(t *testing.T) {
	hfs := &hookFS{}
	var lf *liveFixture
	var atCommit string
	atQuietAll := make(chan string, 1)
	readEntered, readRelease := make(chan struct{}), make(chan struct{})
	releaseRead := sync.OnceFunc(func() { close(readRelease) })
	held := make(chan string, 1)
	var readReturned, returnedAtRename atomic.Bool
	lf = importFixture(t, liveOptions{edit: func(c *engineConfig) {
		c.fs = hfs
		r := &recorder{ev: &events{}, name: "api", hooks: map[quiet]func(context.Context) error{
			quietAll: func(ctx context.Context) error {
				got, err := servedBy(ctx, lf.c.data.live)
				if err != nil {
					return err
				}
				atQuietAll <- got
				// A read still in flight when the swap starts.
				go func() {
					var served string
					err := lf.c.data.live.View(context.WithoutCancel(ctx), func(tx *bolttable.ReadTx) error {
						close(readEntered)
						<-readRelease
						var err error
						served, err = fileServed(tx)
						return err
					})
					readReturned.Store(true)
					if err != nil {
						served = err.Error()
					}
					held <- served
				}()
				<-readEntered
				return nil
			},
		}}
		c.quiet = []wirestand.Quiescer{r}
	}})
	t.Cleanup(releaseRead)
	hfs.fail = func(_ []fsCall, c fsCall) error {
		switch {
		case c.op == "writeAtomic" && c.paths[0] == lf.s.c.paths.Marker:
			var err error
			atCommit, err = servedBy(t.Context(), lf.c.data.live)
			return err
		case c.op == "rename" && c.paths[0] == lf.paths.Data:
			returnedAtRename.Store(readReturned.Load())
		}
		return nil
	}
	archive := sourceArchive(t, partData)
	imported := make(chan error, 1)
	go func() {
		_, err := lf.run(context.WithoutCancel(t.Context()), archive, []string{partData}, false, false)
		imported <- err
	}()
	if got := <-atQuietAll; got != "old" {
		t.Errorf("a read at QuietAll answered from the %q file, want old", got)
	}
	waitClosed(t, readEntered, "the read held across the swap's start")
	waitSwapping(t, lf.c.data.live)
	releaseRead()
	if served := <-held; served != "old" {
		t.Errorf("the read in flight at the swap's start answered from the %s file, want old", served)
	}
	if err := <-imported; err != nil {
		t.Fatalf("the import = %v", err)
	}
	if atCommit != "old" {
		t.Errorf("a read at the commit point answered from the %q file, want old", atCommit)
	}
	if !returnedAtRename.Load() {
		t.Error("the data file was renamed while a read on it was in flight")
	}
	if got, err := servedBy(t.Context(), lf.c.data.live); got != "new" || err != nil {
		t.Errorf("a read after the swap answered from the %q file (%v), want new", got, err)
	}
}

// servedBy is fileServed through l.
func servedBy(ctx context.Context, l *bolttable.Live) (string, error) {
	var got string
	err := l.View(ctx, func(tx *bolttable.ReadTx) error {
		var err error
		got, err = fileServed(tx)
		return err
	})
	return got, err
}
