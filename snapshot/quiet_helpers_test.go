package snapshot

import (
	"context"
	"io/fs"
	"slices"
	"strings"
	"sync"

	"github.com/cplieger/bolttable/internal/wirestand"
)

// events is an ordered log shared by an operation's test doubles.
type events struct {
	log []string
	mu  sync.Mutex
}

func (e *events) add(s string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.log = append(e.log, s)
}

func (e *events) list() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.log)
}

// recorder is a Quiescer that logs each Quiesce and each resume under its
// name. A hook at a level runs before the answer; its error refuses the
// level, holding nothing.
type recorder struct {
	ev    *events
	hooks map[quiet]func(ctx context.Context) error
	name  string
}

var _ wirestand.Quiescer = (*recorder)(nil)

func levelName(q quiet) string {
	if q == quietAll {
		return "all"
	}
	return "writes"
}

func (r *recorder) Quiesce(ctx context.Context, q quiet) (func(), error) {
	level := levelName(q)
	r.ev.add(r.name + " " + level)
	if h := r.hooks[q]; h != nil {
		if err := h(ctx); err != nil {
			return nil, err
		}
	}
	var once sync.Once
	return func() { once.Do(func() { r.ev.add(r.name + " resume " + level) }) }, nil
}

// fsCall is one call through hookFS: its operation and its paths.
type fsCall struct {
	op    string
	paths []string
}

func (c fsCall) String() string { return c.op + " " + strings.Join(c.paths, " -> ") }

// hookFS is the operating system's fsys that logs every call; fail, when
// set, sees the calls before and this one, and its error fails this one
// unmade.
type hookFS struct {
	fail  func(prev []fsCall, c fsCall) error
	calls []fsCall
	osFS
	mu sync.Mutex
}

func (h *hookFS) call(op string, paths ...string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := fsCall{op: op, paths: paths}
	prev := slices.Clone(h.calls)
	h.calls = append(h.calls, c)
	if h.fail == nil {
		return nil
	}
	return h.fail(prev, c)
}

// log is every call made so far.
func (h *hookFS) log() []fsCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.calls)
}

func (h *hookFS) create(path string) (syncWriter, error) {
	if err := h.call("create", path); err != nil {
		return nil, err
	}
	w, err := h.osFS.create(path)
	if err != nil {
		return nil, err
	}
	return &hookWriter{syncWriter: w, h: h, path: path}, nil
}

// hookWriter is a created file whose Sync goes through its hookFS.
type hookWriter struct {
	syncWriter
	h    *hookFS
	path string
}

func (w *hookWriter) Sync() error {
	if err := w.h.call("fileSync", w.path); err != nil {
		return err
	}
	return w.syncWriter.Sync()
}

func (h *hookFS) rename(from, to string) error {
	if err := h.call("rename", from, to); err != nil {
		return err
	}
	return h.osFS.rename(from, to)
}

func (h *hookFS) remove(path string) error {
	if err := h.call("remove", path); err != nil {
		return err
	}
	return h.osFS.remove(path)
}

func (h *hookFS) syncDir(dir string) error {
	if err := h.call("syncDir", dir); err != nil {
		return err
	}
	return h.osFS.syncDir(dir)
}

func (h *hookFS) lstat(path string) (fs.FileInfo, error) {
	if err := h.call("lstat", path); err != nil {
		return nil, err
	}
	return h.osFS.lstat(path)
}

func (h *hookFS) readBounded(ctx context.Context, path string, maxBytes int64) ([]byte, error) {
	if err := h.call("readBounded", path); err != nil {
		return nil, err
	}
	return h.osFS.readBounded(ctx, path, maxBytes)
}

func (h *hookFS) writeAtomic(ctx context.Context, path string, data []byte) error {
	if err := h.call("writeAtomic", path); err != nil {
		return err
	}
	return h.osFS.writeAtomic(ctx, path, data)
}

// failOnce is a hookFS fail that answers err for the first call matching
// match, and nil for every other.
func failOnce(err error, match func(prev []fsCall, c fsCall) bool) func([]fsCall, fsCall) error {
	var done bool
	return func(prev []fsCall, c fsCall) error {
		if !done && match(prev, c) {
			done = true
			return err
		}
		return nil
	}
}

// lastIs reports whether the call before c was op on path.
func lastIs(prev []fsCall, op, path string) bool {
	if len(prev) == 0 {
		return false
	}
	last := prev[len(prev)-1]
	return last.op == op && len(last.paths) > 0 && last.paths[0] == path
}
