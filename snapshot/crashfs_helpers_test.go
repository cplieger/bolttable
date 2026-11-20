package snapshot

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/cplieger/go/filesafe"
)

// errCrash is every call of a process the crash double stopped.
var errCrash = errors.New("crash double: the process stopped")

// The directory entry operations the crash double records.
const (
	entryCreate = "create"
	entryRename = "rename"
	entryRemove = "remove"
)

// crashOp is one directory entry operation that no syncDir of its
// directory has covered yet.
type crashOp struct {
	kind string
	dir  string
	// from and to are entry names in dir; a create or a remove names to.
	from, to string
	// inode is the store link holding the entry's file.
	inode string
}

// crashFile is a file the process wrote through create or writeAtomic.
type crashFile struct {
	written, synced int64
}

// crashMode is what a crash leaves of the operations no fsync covered.
type crashMode struct {
	// keep admits an uncovered entry operation; nil admits none, as a power
	// loss would.
	keep func(op crashOp) bool
	// truncate is the length a file keeps of what it wrote past its last
	// sync; nil keeps what was synced.
	truncate func(f crashFile) int64
	name     string
}

// The modes every crash test runs: a power loss drops every uncovered
// entry operation and unsynced byte, a killed process loses nothing the
// kernel took, and a torn write keeps the entries and half of each
// unsynced write.
var crashModes = []crashMode{
	{name: "power_loss"},
	{name: "kill", keep: keepEveryOp, truncate: keepWritten},
	{name: "torn", keep: keepEveryOp, truncate: func(f crashFile) int64 { return f.synced + (f.written-f.synced)/2 }},
}

func keepEveryOp(crashOp) bool { return true }

func keepWritten(f crashFile) int64 { return f.written }

// crashFS is fsys over a real tree that numbers every call and, from the
// chosen one on, fails each with errCrash, as a process stopped there. It
// records per watched directory the entry operations since its last
// syncDir, each named file kept through a hard link in a private store, so
// restart can rewrite the directories to what a crash leaves. writeAtomic
// is filesafe's own steps, so a crash inside it leaves its temporary or an
// uncovered rename. bbolt's writes and bolttable's lock files are not
// modelled: bbolt syncs its pages and a lease file persists.
type crashFS struct {
	durable map[string]map[string]string
	pending map[string][]crashOp
	files   map[string]*crashFile
	// atomic is the bytes each writeAtomic was given, by path.
	atomic map[string][]byte
	// wrote is the bytes written to each file create made, by path.
	wrote map[string][]byte
	root  string
	store string
	calls []fsCall
	at    int
	links int
	mu    sync.Mutex
	dead  bool
}

var _ fsys = (*crashFS)(nil)

// newCrashFS is a crash double over dirs, logging paths relative to root,
// that stops nothing until armed.
func newCrashFS(t *testing.T, root string, dirs ...string) *crashFS {
	t.Helper()
	c := &crashFS{root: root, store: t.TempDir(), at: -1, durable: map[string]map[string]string{}}
	for _, d := range dirs {
		c.durable[d] = nil
	}
	return c
}

// arm takes the tree as it is as durable, forgets the calls so far and
// stops the process at call at, -1 for never.
func (c *crashFS) arm(t *testing.T, at int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at, c.dead, c.calls = at, false, nil
	c.pending, c.files, c.atomic, c.wrote = map[string][]crashOp{}, map[string]*crashFile{}, map[string][]byte{}, map[string][]byte{}
	for d := range c.durable {
		listed, err := c.list(d)
		if err != nil {
			t.Fatal(err)
		}
		c.durable[d] = listed
	}
}

// stopAt forgets the calls so far and stops the process at call at, -1
// for never, leaving uncovered every entry operation no syncDir covered.
func (c *crashFS) stopAt(at int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at, c.dead, c.calls = at, false, nil
}

// stop stops the process at once, between two calls.
func (c *crashFS) stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dead = true
}

// log is every call made since arm, each path relative to root and each
// filesafe temporary named "<temp>".
func (c *crashFS) log() []fsCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.calls)
}

// atomicData is what writeAtomic was given for path.
func (c *crashFS) atomicData(path string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	b, ok := c.atomic[path]
	return b, ok
}

// written is what the process wrote to the file create made at path.
func (c *crashFS) written(path string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	b, ok := c.wrote[path]
	return b, ok
}

// call numbers one call, answering errCrash from the chosen one on.
func (c *crashFS) call(op string, paths ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	rel := make([]string, 0, len(paths))
	for _, p := range paths {
		rel = append(rel, c.rel(p))
	}
	c.calls = append(c.calls, fsCall{op: op, paths: rel})
	if c.dead || len(c.calls)-1 == c.at {
		c.dead = true
		return errCrash
	}
	return nil
}

func (c *crashFS) rel(p string) string {
	r, err := filepath.Rel(c.root, p)
	if err != nil {
		return p
	}
	if filesafe.IsPackageTemp(filepath.Base(r)) {
		return filepath.Join(filepath.Dir(r), "<temp>")
	}
	return r
}

// link keeps the file at path in the store, answering its link.
func (c *crashFS) link(path string) (string, error) {
	c.links++
	l := filepath.Join(c.store, fmt.Sprint(c.links))
	if err := os.Link(path, l); err != nil {
		return "", err
	}
	return l, nil
}

// record notes an entry operation in path's directory, if watched.
func (c *crashFS) record(kind, from, to, inode string) {
	dir := filepath.Dir(to)
	if _, ok := c.durable[dir]; !ok {
		return
	}
	c.pending[dir] = append(c.pending[dir], crashOp{kind: kind, dir: dir, from: filepath.Base(from), to: filepath.Base(to), inode: inode})
}

// list is every regular file in dir, each kept in the store, reusing a
// durable link of the same file.
func (c *crashFS) list(dir string) (map[string]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		path := filepath.Join(dir, e.Name())
		if prev, ok := c.durable[dir][e.Name()]; ok && sameFile(prev, path) {
			out[e.Name()] = prev
			continue
		}
		l, err := c.link(path)
		if err != nil {
			return nil, err
		}
		out[e.Name()] = l
	}
	return out, nil
}

func sameFile(a, b string) bool {
	ai, aerr := os.Lstat(a)
	bi, berr := os.Lstat(b)
	return aerr == nil && berr == nil && os.SameFile(ai, bi)
}

func (c *crashFS) create(path string) (syncWriter, error) {
	if err := c.call("create", path); err != nil {
		return nil, err
	}
	return c.createFile(path)
}

// createFile makes path at 0600 and records it as created.
func (c *crashFS) createFile(path string) (*crashWriter, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	l, err := c.link(path)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	c.record(entryCreate, path, path, l)
	cf := &crashFile{}
	c.files[l] = cf
	return &crashWriter{f: f, c: c, cf: cf, path: path}, nil
}

// crashWriter is a file the process writes through the crash double.
type crashWriter struct {
	f    *os.File
	c    *crashFS
	cf   *crashFile
	path string
}

func (w *crashWriter) Write(p []byte) (int, error) {
	w.c.mu.Lock()
	dead := w.c.dead
	w.c.mu.Unlock()
	if dead {
		return 0, errCrash
	}
	n, err := w.f.Write(p)
	w.c.mu.Lock()
	w.cf.written += int64(n)
	w.c.wrote[w.path] = append(w.c.wrote[w.path], p[:n]...)
	w.c.mu.Unlock()
	return n, err
}

func (w *crashWriter) Sync() error {
	if err := w.c.call("fileSync", w.path); err != nil {
		return err
	}
	return w.sync()
}

func (w *crashWriter) sync() error {
	if err := w.f.Sync(); err != nil {
		return err
	}
	w.c.mu.Lock()
	w.cf.synced = w.cf.written
	w.c.mu.Unlock()
	return nil
}

func (w *crashWriter) Close() error { return w.f.Close() }

func (c *crashFS) rename(from, to string) error {
	if err := c.call("rename", from, to); err != nil {
		return err
	}
	return c.renameFile(from, to)
}

func (c *crashFS) renameFile(from, to string) error {
	if filepath.Dir(from) != filepath.Dir(to) {
		return fmt.Errorf("crash double: rename across directories %s -> %s", from, to)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	l, err := c.link(from)
	if err != nil {
		return err
	}
	if err := os.Rename(from, to); err != nil {
		return err
	}
	c.record(entryRename, from, to, l)
	return nil
}

func (c *crashFS) remove(path string) error {
	if err := c.call("remove", path); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	l, err := c.link(path)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	c.record(entryRemove, path, path, l)
	return nil
}

func (c *crashFS) syncDir(dir string) error {
	if err := c.call("syncDir", dir); err != nil {
		return err
	}
	return c.coverDir(dir)
}

// coverDir makes dir's entries as they are now durable.
func (c *crashFS) coverDir(dir string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.durable[dir]; !ok {
		return osFS{}.syncDir(dir)
	}
	listed, err := c.list(dir)
	if err != nil {
		return err
	}
	c.durable[dir], c.pending[dir] = listed, nil
	return nil
}

func (c *crashFS) lstat(path string) (fs.FileInfo, error) {
	if err := c.call("lstat", path); err != nil {
		return nil, err
	}
	return os.Lstat(path)
}

func (c *crashFS) readDir(dir string) ([]fs.DirEntry, error) {
	if err := c.call("readDir", dir); err != nil {
		return nil, err
	}
	return os.ReadDir(dir)
}

func (c *crashFS) readBounded(ctx context.Context, path string, maxBytes int64) ([]byte, error) {
	if err := c.call("readBounded", path); err != nil {
		return nil, err
	}
	return filesafe.ReadBounded(ctx, path, maxBytes)
}

// writeAtomic is filesafe's WriteFile as its steps: a temporary created,
// written and synced, renamed over path, and path's directory synced.
func (c *crashFS) writeAtomic(ctx context.Context, path string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	c.atomic[path] = slices.Clone(data)
	c.mu.Unlock()
	tmp := filepath.Join(filepath.Dir(path), filesafe.TempName())
	if err := c.call("atomicCreate", path); err != nil {
		return err
	}
	w, err := c.createFile(tmp)
	if err != nil {
		return err
	}
	if _, err := w.Write(data); err != nil {
		_ = w.Close()
		return err
	}
	if err := c.call("atomicSync", path); err != nil {
		_ = w.Close()
		return err
	}
	if err := errors.Join(w.sync(), w.Close()); err != nil {
		return err
	}
	if err := c.call("atomicRename", path); err != nil {
		return err
	}
	if err := c.renameFile(tmp, path); err != nil {
		return err
	}
	if err := c.call("atomicSyncDir", path); err != nil {
		return err
	}
	return c.coverDir(filepath.Dir(path))
}

func (c *crashFS) mkdirPrivate(dir string) error {
	if err := c.call("mkdirPrivate", dir); err != nil {
		return err
	}
	return osFS{}.mkdirPrivate(dir)
}

// restart rewrites each watched directory to its entries at its last
// syncDir with the uncovered operations mode keeps replayed in order, and
// cuts each file written past its last sync to the length mode keeps. The
// dead process's handles and locks must be closed first.
func (c *crashFS) restart(t *testing.T, mode crashMode) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	referenced := map[string]bool{}
	for dir, durable := range c.durable {
		want := maps.Clone(durable)
		modelled := maps.Clone(durable)
		for _, op := range c.pending[dir] {
			modelled[op.from], modelled[op.to] = "", ""
			if mode.keep == nil || !mode.keep(op) {
				continue
			}
			switch op.kind {
			case entryCreate:
				want[op.to] = op.inode
			case entryRename:
				delete(want, op.from)
				want[op.to] = op.inode
			case entryRemove:
				delete(want, op.to)
			}
		}
		for name := range modelled {
			if err := rewriteEntry(filepath.Join(dir, name), want[name]); err != nil {
				t.Fatal(err)
			}
		}
		for _, l := range want {
			referenced[l] = true
		}
	}
	for l, f := range c.files {
		if !referenced[l] || f.written == f.synced {
			continue
		}
		n := f.synced
		if mode.truncate != nil {
			n = mode.truncate(*f)
		}
		if err := os.Truncate(l, n); err != nil {
			t.Fatal(err)
		}
	}
	c.pending = map[string][]crashOp{}
}

// rewriteEntry makes path the file kept at link, or absent for "".
func rewriteEntry(path, link string) error {
	if link != "" && sameFile(link, path) {
		return nil
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if link == "" {
		return nil
	}
	return os.Link(link, path)
}

// callIndex is the index of the first call in log at or after from whose
// op is op and whose first path satisfies match, or -1.
func callIndex(log []fsCall, from int, op string, match func(path string) bool) int {
	for i := from; i < len(log); i++ {
		if log[i].op == op && len(log[i].paths) > 0 && match(log[i].paths[0]) {
			return i
		}
	}
	return -1
}

func isStaged(p string) bool { return strings.HasSuffix(p, ".import") }

func isPreImport(p string) bool { return strings.HasSuffix(p, ".pre-import") }
