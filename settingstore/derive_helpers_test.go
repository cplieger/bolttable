package settingstore

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
)

// The product file of the derive tests: one table of named rows.
var (
	productSchema = bolttable.NewSchema("product")
	productNS     = bolttable.Must(productSchema.Namespace("product"))
	productRows   = bolttable.Must(bolttable.Define(productNS, 1, "rows", stringKey{}, rawValue{}, bolttable.TableOptions{}))
)

var errBoom = errors.New("boom")

// call is one run the product saw and what it answered.
type call struct {
	err     error
	prev    *testDoc
	changed map[string]time.Time
	doc     testDoc
	rev     tag
}

// product derives state from the settings as an app's run does, keyed by
// the tag it records: row "tag" holds it, "writes" counts the recomputes
// that committed, "ceiling" is the library ceiling, and "indexer:<id>" is
// one row per indexer of the arr section.
type product struct {
	live *bolttable.Live
	// before, when set, runs first in run n (from 0); its error is the
	// run's, and nothing is written.
	before func(ctx context.Context, n int) error
	ran    chan call
	path   string
	calls  []call
	mu     sync.Mutex
}

func newProduct(t *testing.T, path string) *product {
	t.Helper()
	live, err := bolttable.NewLive(path, productSchema, bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	return &product{live: live, path: path, ran: make(chan call, 64)}
}

// noRun is a run that derives nothing.
func noRun(context.Context, *testDoc, *testDoc, tag, map[string]time.Time) (struct{}, error) {
	return struct{}{}, nil
}

func (p *product) run(ctx context.Context, doc, prev *testDoc, rev tag, changed map[string]time.Time) (struct{}, error) {
	p.mu.Lock()
	n, before := len(p.calls), p.before
	p.calls = append(p.calls, call{})
	p.mu.Unlock()
	var err error
	if before != nil {
		err = before(ctx, n)
	}
	if err == nil {
		err = p.live.Update(ctx, func(tx *bolttable.Tx) error { return recompute(tx, doc, prev, rev) })
	}
	c := call{err: err, doc: cloneDoc(doc), rev: rev, changed: maps.Clone(changed)}
	if prev != nil {
		pc := cloneDoc(prev)
		c.prev = &pc
	}
	p.mu.Lock()
	p.calls[n] = c
	p.mu.Unlock()
	p.ran <- c
	return struct{}{}, err
}

// recompute writes nothing when rev is recorded; otherwise it derives every
// row from doc and records rev. With prev it deletes only the indexers prev
// names and doc does not; without it, every indexer row doc does not name.
func recompute(tx *bolttable.Tx, doc, prev *testDoc, rev tag) error {
	recorded, _, err := productRows.Get(tx.Read(), "tag")
	if err != nil || string(recorded) == rev.String() {
		return err
	}
	keep := map[string]bool{}
	for _, ix := range doc.Arr.Indexers {
		keep["indexer:"+ix.ID] = true
	}
	var stale []string
	if prev != nil {
		for _, ix := range prev.Arr.Indexers {
			if !keep["indexer:"+ix.ID] {
				stale = append(stale, "indexer:"+ix.ID)
			}
		}
	} else if err := productRows.Scan(tx.Read(), bolttable.Range{}, func(k string, _ *[]byte) (bool, error) {
		if strings.HasPrefix(k, "indexer:") && !keep[k] {
			stale = append(stale, k)
		}
		return true, nil
	}); err != nil {
		return err
	}
	for _, k := range stale {
		if _, err := productRows.Delete(tx, k); err != nil {
			return err
		}
	}
	for k := range keep {
		if err := putText(tx, k, "1"); err != nil {
			return err
		}
	}
	writes, _, err := productRows.Get(tx.Read(), "writes")
	if err != nil {
		return err
	}
	n, _ := strconv.Atoi(string(writes))
	if err := putText(tx, "writes", strconv.Itoa(n+1)); err != nil {
		return err
	}
	if err := putText(tx, "ceiling", strconv.Itoa(doc.Library.Ceiling)); err != nil {
		return err
	}
	return putText(tx, "tag", rev.String())
}

func putText(tx *bolttable.Tx, k, v string) error {
	b := []byte(v)
	return productRows.Put(tx, k, &b)
}

// rowsOf reads every row of the open product file.
func (p *product) rowsOf(t *testing.T) map[string]string {
	t.Helper()
	rows := map[string]string{}
	if err := p.live.View(t.Context(), func(r *bolttable.ReadTx) error {
		return productRows.Scan(r, bolttable.Range{}, func(k string, v *[]byte) (bool, error) {
			rows[k] = string(*v)
			return true, nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return rows
}

// indexerRows answers the indexer ids the product file holds, sorted.
func (p *product) indexerRows(t *testing.T) []string {
	t.Helper()
	var ids []string
	for k := range p.rowsOf(t) {
		if id, ok := strings.CutPrefix(k, "indexer:"); ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func (p *product) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.calls)
}

func (p *product) setBefore(fn func(ctx context.Context, n int) error) {
	p.mu.Lock()
	p.before = fn
	p.mu.Unlock()
}

// awaitRun answers the next run the product saw.
func (p *product) awaitRun(t *testing.T) call {
	t.Helper()
	select {
	case c := <-p.ran:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a derive run")
		return call{}
	}
}

// noRun fails the test when a run arrives within a short window.
func (p *product) noRun(t *testing.T, why string) {
	t.Helper()
	select {
	case c := <-p.ran:
		t.Errorf("a run at %s (err %v) %s, want none", c.rev, c.err, why)
	case <-time.After(100 * time.Millisecond):
	}
}

// deriveConfig is testConfig over a settings file in a fresh directory, its
// derived state in a product file beside it.
func deriveConfig(t *testing.T) (*engineConfig[testDoc], *product, string) {
	t.Helper()
	dir := t.TempDir()
	c, p := deriveConfigAt(t, filepath.Join(dir, "settings.db"), filepath.Join(dir, "data.db"))
	return c, p, filepath.Join(dir, "settings.db")
}

func deriveConfigAt(t *testing.T, settings, data string) (*engineConfig[testDoc], *product) {
	t.Helper()
	p := newProduct(t, data)
	c, _ := testConfigAt(t, settings)
	c.derive = deriveOf(p.live, p.run, 0)
	return c, p
}

// openDerived opens the store over c, then the product file.
func openDerived(t *testing.T, c *engineConfig[testDoc], p *product) *Store[testDoc] {
	t.Helper()
	s := openStore(t, c)
	if err := p.live.Open(); err != nil {
		t.Fatal(err)
	}
	return s
}

// settle waits until a run has committed at the document's tag and none is
// due or running, so nothing runs again without a trigger.
func settle(t *testing.T, s *Store[testDoc]) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for s.DerivePending() {
		if time.Now().After(deadline) {
			t.Fatalf("derived state still pending, last error %v", s.Derived())
		}
		time.Sleep(time.Millisecond)
	}
}

// docTagOf is the document's tag, failing the test while the handle is
// closed.
func docTagOf(t *testing.T, s *Store[testDoc]) tag {
	t.Helper()
	tg, ok := s.tag()
	if !ok {
		t.Fatal("tag() = false, want the open document's tag")
	}
	return tg
}

// gate is a run's before that blocks run n until released, closing entered
// when it does; every other run passes.
func gate(n int) (before func(context.Context, int) error, entered <-chan struct{}, release func()) {
	in, out := make(chan struct{}), make(chan struct{})
	return func(_ context.Context, i int) error {
		if i == n {
			close(in)
			<-out
		}
		return nil
	}, in, sync.OnceFunc(func() { close(out) })
}

// cancelGate is a run's before that holds run n until its context ends and
// answers the context's error.
func cancelGate(n int) (before func(context.Context, int) error, entered <-chan struct{}) {
	in := make(chan struct{})
	return func(ctx context.Context, i int) error {
		if i == n {
			close(in)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}, in
}

func await(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// answerAtOnce makes c's saves answer without waiting for their run, for a
// test that saves while a run is held and pins the runs, not the answer.
func answerAtOnce(c *engineConfig[testDoc]) { c.derive.wait = time.Nanosecond }

// shortRetry sets the retry interval for one test, which must not run in
// parallel.
func shortRetry(t *testing.T, d time.Duration) {
	t.Helper()
	old := retryInterval
	retryInterval = d
	t.Cleanup(func() { retryInterval = old })
}

const arrIndexers = `{"url":"http://arr.local","api_key":null,"indexers":[%s]}`

// logBuffer is a log destination the runner's goroutine writes and a test
// reads.
type logBuffer struct {
	b  bytes.Buffer
	mu sync.Mutex
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// logTo points c's logger at a new buffer.
func logTo(c *engineConfig[testDoc]) *logBuffer {
	l := &logBuffer{}
	c.logger = slog.New(slog.NewTextHandler(l, nil))
	return l
}

// derivedIs waits until Derived answers an error matching want, which the
// runner records after its run returns.
func derivedIs(t *testing.T, s *Store[testDoc], want error) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !errors.Is(s.Derived(), want) {
		if time.Now().After(deadline) {
			t.Fatalf("Derived = %v, want %v", s.Derived(), want)
		}
		time.Sleep(time.Millisecond)
	}
}
