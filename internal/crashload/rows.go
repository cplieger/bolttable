package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/filesafe"
)

// The row phases: commits and growth through Update
// and Batch, a clean close and a writable reopen, and real ENOSPC failures
// before the meta write. One oracle, the recovery check, checks every
// image of the three, since it reads the whole store.
func init() {
	register("commit", runCommits, checkFunc(checkRecovery))
	register("meta", runCloseReopen, nil)
	register("rows-and-indexes", runSpaceFailures, checkFunc(checkRows))
	register("counters-and-cascades", runCascades, checkFunc(checkCount))
}

// cascadeOps is the counters-and-cascades phase's operation count.
const cascadeOps = 30

// The commit phase's calls; every groupEvery-th is a group of groupSize
// concurrent Batch calls, each its own operation.
const (
	commitCalls = 300
	groupEvery  = 20
	groupSize   = 8
	// commitOps is the commit phase's operation count.
	commitOps = commitCalls + commitCalls/groupEvery*(groupSize-1)
	// groupStride is the operations from one group's first to the next's.
	groupStride = groupEvery - 1 + groupSize
)

// grouped reports whether operation i is a member of a commit phase's
// Batch group: group k (from 1) is operations 27k-7 to 27k.
func grouped(i uint64) bool {
	return i >= groupEvery && i <= commitOps && (i+groupSize-1)%groupStride < groupSize
}

// groupOf answers the operations of the step i belongs to: its group, or
// i alone.
func groupOf(i uint64) (first, last uint64) {
	if !grouped(i) {
		return i, i
	}
	first = i - (i+groupSize-1)%groupStride
	return first, first + groupSize - 1
}

// The rows-and-indexes phase: 1 MiB operations until failuresWanted
// answer ErrCommit, at most failureTries of them, then tailOps more.
const (
	failuresWanted = 5
	failureTries   = 200
	tailOps        = 50
	fillChunk      = 1 << 20
	failSize       = 1 << 20 // a failing operation's payload size
)

// tagSize is the payload's leading operation number, its by_tag key.
const tagSize = 8

// payloadSize is operation i's payload size: 16 bytes, 3 KiB and 40 KiB
// (overflow pages) in turn, and 1 MiB every fiftieth operation; the
// write-fence phase's fenced operation writes 16 bytes and the reopen's
// after it 40 KiB each.
func payloadSize(i uint64) int {
	switch {
	case i == fencedOp:
		return 16
	case i > fencedOp && i <= fencedOp+liftedOps:
		return 40 << 10
	case i%50 == 0:
		return 1 << 20
	}
	return [...]int{16, 3 << 10, 40 << 10}[(i-1)%3]
}

// payload is operation i's row value: i, then bytes drawn from the seed
// and i, so a size cuts one fixed sequence.
func payload(seed int64, i uint64, size int) []byte {
	p := make([]byte, size)
	binary.BigEndian.PutUint64(p, i)
	r := rand.New(rand.NewPCG(uint64(seed), i)) //nolint:gosec // a fixture's reproducible bytes, no secret
	for k := tagSize; k < size; k += 8 {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], r.Uint64())
		copy(p[k:], b[:])
	}
	return p
}

// deletes is the row operation i deletes, 0 for none: an Update whose i is
// a multiple of seven deletes row i - 5, the fenced operation the row
// fencedDeletes, and a Batch member nothing, so no deletion shares a group
// with its target.
func deletes(i uint64, update bool) uint64 {
	switch {
	case !update:
		return 0
	case i == fencedOp:
		return fencedDeletes
	case i%7 != 0 || i <= 5:
		return 0
	}
	return i - 5
}

// overwrites is the blob operation i overwrites, 0 for none: an Update
// whose i is a multiple of eleven overwrites blob i - 3, and a Batch
// member nothing, so no overwrite shares a group with the write of its
// target.
func overwrites(i uint64, update bool) uint64 {
	if !update || i%11 != 0 {
		return 0
	}
	return i - 3
}

// blob is blob target as operation writer writes it: Base at writer
// nanoseconds after the Unix epoch, and a payload of target, writer, then
// eight bytes drawn from the seed, target and writer.
func (w *workload) blob(target, writer uint64) *bolttable.Blob {
	r := rand.New(rand.NewPCG(uint64(w.seed)^writer, target)) //nolint:gosec // a fixture's reproducible bytes, no secret
	p := binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, target), writer)
	p = binary.LittleEndian.AppendUint64(p, r.Uint64())
	return &bolttable.Blob{Base: time.Unix(0, int64(writer)).UTC(), Data: p} //nolint:gosec // G115: an operation number is far below 2^63
}

// writeBlobs is operation i's blob writes: blob i, then blob over when
// over is not 0 and row over is stored in tx.
func (w *workload) writeBlobs(tx *bolttable.Tx, t *tables, i, over uint64) error {
	if err := t.blobs.Put(tx, i, w.blob(i, i)); err != nil || over == 0 {
		return err
	}
	if _, found, err := t.rows.Get(tx.Read(), over); err != nil || !found {
		return err
	}
	return t.blobs.Put(tx, over, w.blob(over, i))
}

// outcome is an operation's answer as its mark records it.
type outcome int

const (
	acked outcome = iota
	failed
	unknown
)

func (o outcome) String() string { return [...]string{markAcked, markFailed, markUnknown}[o] }

// The answer marks' kinds, each followed by "-<i>".
const (
	markAcked   = "ack"
	markUnknown = "unknown"
	markFailed  = "failed"
)

// store is the workload's writable open with the tables it writes: a
// plain open or a DB a Live hands out, or a Live.
type store struct {
	db   *bolttable.DB
	live *bolttable.Live
	t    *tables
}

// writer is what an operation writes through, a DB or a Live.
type writer interface {
	Update(ctx context.Context, fn func(*bolttable.Tx) error) error
	Batch(ctx context.Context, fn func(*bolttable.Tx) error) error
	Err() error
}

// writes answers s's Live, else its DB.
func (s *store) writes() writer {
	if s.live != nil {
		return s.live
	}
	return s.db
}

// open opens the store for writing and writes its open mark.
func (w *workload) open() (*store, error) {
	s, t, err := declare(w.scratchRev())
	if err != nil {
		return nil, err
	}
	db, err := bolttable.Open(context.Background(), storePath(w.dir), s, w.options())
	if err != nil {
		return nil, err
	}
	if err := w.markOpen(); err != nil {
		_ = closeStore(db)
		return nil, err
	}
	return &store{db: db, t: t}, nil
}

// write is operation i's transaction: its Op and stamp, row i with its
// payload, which the pipeline indexes and counts, its log row, its two
// parts, blob i, the scheduled overwrite of an earlier blob when its row
// is stored, and the scheduled deletion, which cascades to the deleted
// row's parts and blob.
func (w *workload) write(t *tables, i uint64, size int, update bool) func(*bolttable.Tx) error {
	p := payload(w.seed, i, size)
	gone, over := deletes(i, update), overwrites(i, update)
	open, back := w.opens, w.clockBack
	return func(tx *bolttable.Tx) error {
		stamp, stampErr := stampFirst(tx, back)
		if stampErr != nil {
			return stampErr
		}
		if err := t.rows.Put(tx, i, &p); err != nil {
			return err
		}
		entry := logRow(i, stamp, open)
		if err := putLog(tx, t, &entry); err != nil {
			return err
		}
		for _, k := range partKeys(i) {
			part := p[:tagSize]
			if err := t.parts.Put(tx, k, &part); err != nil {
				return err
			}
		}
		if err := w.writeBlobs(tx, t, i, over); err != nil {
			return err
		}
		if gone != 0 {
			_, err := t.rows.Delete(tx, gone)
			return err
		}
		return nil
	}
}

// answer writes operation i's answer mark: ack for nil, unknown for
// ErrCommitUnknown and failed for ErrCommit. Any other answer is a
// workload defect.
func (w *workload) answer(i uint64, err error) (outcome, error) {
	o, mark := acked, markAcked
	switch {
	case err == nil:
	case errors.Is(err, bolttable.ErrCommitUnknown):
		o, mark = unknown, markUnknown
	case errors.Is(err, bolttable.ErrCommit):
		o, mark = failed, markFailed
	default:
		return o, fmt.Errorf("operation %d: %w", i, err)
	}
	if err := w.hookError(); err != nil {
		return o, err
	}
	if o == acked {
		w.acked = append(w.acked, i)
	}
	return o, w.mark(fmt.Sprintf("%s-%d", mark, i))
}

// update runs the next operation as one Update of size bytes.
func (w *workload) update(s *store, size int) (outcome, error) {
	return w.updateIn(context.Background(), s, size)
}

// updateIn is update with its call's context derived from parent.
func (w *workload) updateIn(parent context.Context, s *store, size int) (outcome, error) {
	w.ops++
	i := w.ops
	if err := w.mark(fmt.Sprintf("start-%d", i)); err != nil {
		return acked, err
	}
	return w.answer(i, s.writes().Update(opContext(parent, i), w.write(s.t, i, size, true)))
}

// runOps runs n operations of the cycle's sizes, each acknowledged.
func (w *workload) runOps(s *store, n int) error {
	for range n {
		if err := mustAck(w.update(s, payloadSize(w.ops+1))); err != nil {
			return err
		}
	}
	return nil
}

// group runs the next groupSize operations as concurrent Batch calls and
// marks their answers once every call answered.
func (w *workload) group(s *store) error {
	first := w.ops + 1
	for range groupSize {
		w.ops++
		if err := w.mark(fmt.Sprintf("start-%d", w.ops)); err != nil {
			return err
		}
	}
	errs := make([]error, groupSize)
	var wg sync.WaitGroup
	for k := range errs {
		i := first + uint64(k)
		wg.Go(func() {
			errs[k] = s.writes().Batch(opContext(context.Background(), i), w.write(s.t, i, payloadSize(i), false))
		})
	}
	wg.Wait()
	for k, callErr := range errs {
		if err := mustAck(w.answer(first+uint64(k), callErr)); err != nil {
			return err
		}
	}
	return nil
}

// mustAck is a workload defect for an operation no fault should fail.
func mustAck(o outcome, err error) error {
	if err == nil && o != acked {
		err = errors.New("an operation with no fault answered a failed commit")
	}
	return err
}

// closing closes s and keeps the first error.
func closing(s *store, err error) error {
	var cerr error
	if s.live != nil {
		cerr = closeLive(s.live)
	} else {
		cerr = closeStore(s.db)
	}
	if err == nil {
		err = cerr
	}
	return err
}

// runCommits is the commit phase: 300 calls whose scheduled deletions free
// pages later commits reuse, every twentieth a group of Batch calls, as
// inGroup places them.
func runCommits(w *workload) error {
	s, err := w.open()
	if err != nil {
		return err
	}
	for w.ops < commitOps && err == nil {
		if grouped(w.ops + 1) {
			err = w.group(s)
		} else {
			err = mustAck(w.update(s, payloadSize(w.ops+1)))
		}
	}
	return closing(s, err)
}

// runCloseReopen is the meta phase's writable reopen after the commit
// phase's clean close; it closes again, since the install's phases take the
// lease.
func runCloseReopen(w *workload) error {
	s, err := w.open()
	if err != nil {
		return err
	}
	return closing(s, nil)
}

// runSpaceFailures is the rows-and-indexes phase: with -sync, on the
// suite's small device, the filler takes the free space and 1 MiB
// operations fail before their meta write; then 50 operations on the same
// open reuse the pages the failures gave back. Without -sync the directory
// may be the host's own filesystem, so the fill and its failures are not
// run.
func runSpaceFailures(w *workload) error {
	s, err := w.open()
	if err != nil {
		return err
	}
	if w.sync {
		if s, err = w.failForSpace(s); err != nil {
			return err
		}
	}
	for range tailOps {
		if err = mustAck(w.update(s, payloadSize(w.ops+1))); err != nil {
			break
		}
	}
	return closing(s, err)
}

// failForSpace fills the directory and runs 1 MiB operations until five
// answer ErrCommit, then frees the space. An ErrCommitUnknown answer
// frees it at once and reopens, so the phase goes on on a new open; it
// answers the open the phase goes on with, closed on an error.
func (w *workload) failForSpace(s *store) (*store, error) {
	filler := filepath.Join(w.dir, "filler")
	if err := fill(filler); err != nil {
		return nil, closing(s, err)
	}
	fails := 0
	for n := 0; n < failureTries && fails < failuresWanted; n++ {
		o, err := w.update(s, failSize)
		if err != nil {
			return nil, closing(s, err)
		}
		switch o {
		case acked:
		case failed:
			fails++
		case unknown:
			if err := closing(s, unfill(filler, w.dir)); err != nil {
				return nil, err
			}
			return w.open()
		}
	}
	err := unfill(filler, w.dir)
	if err == nil && fails == 0 {
		err = fmt.Errorf("%d operations of 1 MiB on a full filesystem met no ErrCommit", failureTries)
	}
	if err != nil {
		return nil, closing(s, err)
	}
	return s, nil
}

// fill writes path in 1 MiB chunks until the filesystem answers ENOSPC.
func fill(path string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	chunk := make([]byte, fillChunk)
	for err == nil {
		_, err = f.Write(chunk)
	}
	if errors.Is(err, syscall.ENOSPC) {
		err = nil
	}
	if cerr := f.Close(); err == nil && !errors.Is(cerr, syscall.ENOSPC) {
		err = cerr
	}
	return err
}

// unfill deletes the filler and syncs dir, so the space is free on disk
// before the next commit.
func unfill(path, dir string) error {
	if err := os.Remove(path); err != nil {
		return err
	}
	_, err := filesafe.SyncDir(dir)
	return err
}

// checkRecovery checks that a writable Open of a copy of the image's
// store succeeds, that the copy then holds the same present operations
// and count total as the image read as found, and that a second open
// succeeds after it closed. The image itself is never written. An image
// whose read-back fails is the rows check's failure, so recovery then
// checks the opens alone.
func checkRecovery(img image) error {
	if _, err := os.Lstat(storePath(img.dir)); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	found, foundErr := readBack(img)
	tmp, err := os.MkdirTemp("", "crashload-recovery-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	if err := copyStoreSet(img.dir, tmp); err != nil {
		return fmt.Errorf("copy the image's store: %w", err)
	}
	if err := reopenCopy(tmp, "the recovery"); err != nil {
		return err
	}
	if foundErr == nil {
		recovered, err := readBack(image{dir: tmp, marks: img.marks, seed: img.seed})
		if err != nil {
			return fmt.Errorf("the recovered copy: %w", err)
		}
		if err := recoveredAs(found, recovered); err != nil {
			return err
		}
	}
	return reopenCopy(tmp, "a second")
}

// reopenCopy opens the image's copy in dir for writing and closes it;
// which names the open in its failure.
func reopenCopy(dir, which string) error {
	rev, err := storedScratchRev(storePath(dir))
	if err != nil {
		return fmt.Errorf("%s writable open of the image's copy: %w", which, err)
	}
	w := &workload{out: io.Discard, dir: dir, rev: rev}
	s, err := w.open()
	if err != nil {
		return fmt.Errorf("%s writable open of the image's copy: %w", which, err)
	}
	if err := closing(s, nil); err != nil {
		return fmt.Errorf("%s writable open's close: %w", which, err)
	}
	return nil
}

// recoveredAs is check 8's comparison: recovery neither lost nor invented
// an operation, nor changed a log row or count's total.
func recoveredAs(found, recovered stored) error {
	if !maps.Equal(recovered.present, found.present) || recovered.total != found.total {
		return fmt.Errorf("recovery holds %d operations and a total of %d, the image %d and %d", len(recovered.present), recovered.total, len(found.present), found.total)
	}
	return nil
}

// copyStoreSet copies the store's set from src to dst with its modes: the
// data file, the lock file when present and the private directory's tree.
func copyStoreSet(src, dst string) error {
	if err := copyFile(storePath(src), storePath(dst)); err != nil {
		return err
	}
	lock := storePath(src) + ".lock"
	if err := copyFile(lock, storePath(dst)+".lock"); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	priv := privateDirOf(src)
	if _, err := os.Lstat(priv); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return filepath.WalkDir(priv, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		return copyEntry(path, filepath.Join(dst, rel), d)
	})
}

// copyEntry copies the private directory's entry d at path to the new
// name to, a directory with its mode or a regular file.
func copyEntry(path, to string, d fs.DirEntry) error {
	switch {
	case d.IsDir():
		fi, err := d.Info()
		if err != nil {
			return err
		}
		if err := os.Mkdir(to, fi.Mode().Perm()); err != nil {
			return err
		}
		return os.Chmod(to, fi.Mode().Perm())
	case d.Type().IsRegular():
		return copyFile(path, to)
	}
	return fmt.Errorf("%s is no directory or regular file", path)
}

// copyFile copies the regular file src to the new name dst with its mode.
func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	fi, err := in.Stat()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, fi.Mode().Perm())
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(dst, fi.Mode().Perm())
	}
	return err
}

// runCascades is the counters-and-cascades phase: on a new open, 30
// operations, each counting its row in count, whose scheduled deletions
// cascade to the deleted rows' parts and lower count in the same commit.
func runCascades(w *workload) error {
	s, err := w.open()
	if err != nil {
		return err
	}
	for range cascadeOps {
		if err = mustAck(w.update(s, payloadSize(w.ops+1))); err != nil {
			break
		}
	}
	return closing(s, err)
}

// checkCount is the counter arm of the check's read-only open: the store
// opens read-only and count answers its stored total. That the total
// equals the rows present is the read-back check's, with the row reads.
func checkCount(img image) error {
	if _, err := os.Lstat(storePath(img.dir)); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	_, err := storedCount(img.dir)
	return err
}

// storedCount answers count's total in the store in dir, opened read-only.
func storedCount(dir string) (int64, error) {
	s, t, err := declareStored(storePath(dir))
	if err != nil {
		return 0, err
	}
	db, err := bolttable.OpenReadOnly(context.Background(), storePath(dir), s, bolttable.ReadOptions{})
	if err != nil {
		return 0, fmt.Errorf("the store does not open read-only: %w", err)
	}
	var n int64
	err = db.View(context.Background(), func(r *bolttable.ReadTx) (err error) {
		n, err = t.count.Total(r)
		return err
	})
	if cerr := closeReadDB(db); err == nil {
		err = cerr
	}
	if err != nil {
		return 0, fmt.Errorf("count's total: %w", err)
	}
	return n, nil
}
