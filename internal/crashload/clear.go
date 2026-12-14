package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// The clear phase: clears reopens, each declaring
// scratch's value codec one revision higher, so each open clears scratch,
// writes its journal entry and links its copy, and each later one prunes
// the copy before it (Keep 1). Before each clearing reopen an open fills
// scratch, and after it one Update acknowledges the entry, as an app's
// hook reconciles a clear. Then a last fill, and one Update whose first
// write is Tx.Clear of scratch, which acknowledges its entry in the same
// transaction and takes no copy.
func init() { register("clear", runClears, checkFunc(checkClears)) }

const (
	clears      = lastScratch - 1 // the phase's clearing reopens
	scratchFill = 64              // the rows each fill writes into scratch

	scratchNS    = "scratch"         // scratch's namespace ID
	scratchTable = "scratch.scratch" // scratch's table ID
)

// The clear phase's marks, each with the clear's number k from 1.
func markFill(k int, step string) string  { return "scratch fill " + strconv.Itoa(k) + " " + step }
func markClear(k int, step string) string { return "file clear " + strconv.Itoa(k) + " " + step }
func markAck(k int, step string) string   { return "reset ack " + strconv.Itoa(k) + " " + step }

// markTxClear is the Tx.Clear step's mark; its fill is fill clears+1.
func markTxClear(step string) string { return "tx clear " + step }

// clearCopyName is the copy clear k links: the install's copy holds
// number 1, so clear k's is old-<k+1>.
func clearCopyName(k int) string { return "old-" + strconv.Itoa(k+1) }

func clearCopyPath(dir string, k int) string {
	return filepath.Join(privateDirOf(dir), "copies", clearCopyName(k))
}

func runClears(w *workload) error {
	for k := 1; k <= clears; k++ {
		if err := w.fillScratch(k); err != nil {
			return err
		}
		if err := w.clearingReopen(k); err != nil {
			return err
		}
	}
	if err := w.fillScratch(clears + 1); err != nil {
		return err
	}
	return w.txClear()
}

// fillScratch opens the store and writes scratchFill rows into scratch in
// one Update.
func (w *workload) fillScratch(k int) error {
	s, err := w.open()
	if err != nil {
		return err
	}
	if err = w.mark(markFill(k, "start")); err != nil {
		return closing(s, err)
	}
	err = s.db.Update(context.Background(), func(tx *bolttable.Tx) error {
		for j := uint64(1); j <= scratchFill; j++ {
			p := payload(w.seed, j, tagSize)
			if perr := s.t.scratch.Put(tx, j, &p); perr != nil {
				return perr
			}
		}
		return nil
	})
	if err == nil {
		err = w.mark(markFill(k, "ok"))
	}
	return closing(s, err)
}

// clearingReopen opens the store with scratch's codec one revision
// higher, which clears scratch, and acknowledges the clear's entry in one
// Update. Any other report is a workload defect.
func (w *workload) clearingReopen(k int) error {
	w.rev = k + 1
	if err := w.mark(markClear(k, "start")); err != nil {
		return err
	}
	s, err := w.open()
	if err != nil {
		return err
	}
	if err = w.mark(markClear(k, "ok")); err != nil {
		return closing(s, err)
	}
	r := s.db.UpgradeReport()
	if r.Copy != clearCopyPath(w.dir, k) || len(r.Cleared) != 1 || r.Cleared[0].Table != scratchTable || r.Cleared[0].Reason != bolttable.ClearCodec {
		return closing(s, fmt.Errorf("clear %d reported the copy %q and the entries %+v, want %s and one codec clear of scratch", k, r.Copy, r.Cleared, clearCopyName(k)))
	}
	if err = w.mark(markAck(k, "start")); err != nil {
		return closing(s, err)
	}
	err = s.db.Update(context.Background(), func(tx *bolttable.Tx) error {
		entries, rerr := tx.Read().PendingResets()
		if rerr != nil {
			return rerr
		}
		if len(entries) != 1 {
			return fmt.Errorf("clear %d left %d pending entries, want 1", k, len(entries))
		}
		return tx.AckClear(entries[0].Namespace, entries[0].Table, entries[0].Generation)
	})
	if err == nil {
		err = w.mark(markAck(k, "ok"))
	}
	return closing(s, err)
}

// txClear opens the store and runs one Update that binds an Op, clears
// scratch with Tx.Clear and acknowledges the clear's one requested entry.
// Any other entry is a workload defect.
func (w *workload) txClear() error {
	s, err := w.open()
	if err != nil {
		return err
	}
	if err = w.mark(markTxClear("start")); err != nil {
		return closing(s, err)
	}
	err = s.db.Update(context.Background(), func(tx *bolttable.Tx) error {
		if oerr := tx.SetOp(bolttable.Op{Now: time.Now()}); oerr != nil {
			return oerr
		}
		if cerr := tx.Clear(s.t.scratch); cerr != nil {
			return cerr
		}
		entries, rerr := tx.Read().PendingResets()
		if rerr != nil {
			return rerr
		}
		if len(entries) != 1 || entries[0].Table != scratchTable || entries[0].Reason != bolttable.ClearRequested {
			return fmt.Errorf("the Tx.Clear left the entries %+v, want one requested clear of scratch", entries)
		}
		return tx.AckClear(entries[0].Namespace, entries[0].Table, entries[0].Generation)
	})
	if err == nil {
		err = w.mark(markTxClear("ok"))
	}
	return closing(s, err)
}

// checkClears is the clear phase's oracle. Each clear commits its new
// revision, its journal entry and scratch's emptying together, so an
// image holds scratch's rows and no entry before a clear's commit point,
// and after it the entry and no row until the acknowledgement removes the
// entry and the next fill writes the rows: never a mix. The Tx.Clear
// commits its clear with its acknowledgement, so after the last fill
// scratch holds the fill's rows until its commit and none after it, and
// no entry either side. Each clear's copy
// stands from its ok until the next clear's start, may be pruned between
// that clear's marks, and is gone after its ok; a copy present opens
// whole.
func checkClears(img image) error {
	path := storePath(img.dir)
	if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	rev, err := storedScratchRev(path)
	if err != nil {
		return err
	}
	if merr := clearMarksAllow(img.marks, rev); merr != nil {
		return merr
	}
	for k := 1; k <= clears; k++ {
		if cerr := checkClearCopy(img, k); cerr != nil {
			return cerr
		}
	}
	entries, rows, err := storedScratch(path, rev)
	if err != nil {
		return err
	}
	return clearStateAllowed(img.marks, rev-1, entries, rows)
}

// clearMarksAllow checks scratch's stored revision against the marks:
// at least k+1 after clear k's ok, at most k before its start.
func clearMarksAllow(marks []string, rev int) error {
	for k := 1; k <= clears; k++ {
		switch {
		case slices.Contains(marks, markClear(k, "ok")) && rev <= k:
			return fmt.Errorf("after %q scratch is stored at revision %d", markClear(k, "ok"), rev)
		case !slices.Contains(marks, markClear(k, "start")) && rev > k:
			return fmt.Errorf("before %q scratch is stored at revision %d", markClear(k, "start"), rev)
		}
	}
	return nil
}

// clearStateAllowed is the never-a-mix rule for the image whose last
// committed clear is k (0 for none), holding entries pending entries of
// scratch and rows rows in it.
func clearStateAllowed(marks []string, k int, entries []bolttable.JournalEntry, rows int) error {
	for i := range entries {
		if e := &entries[i]; e.Namespace != scratchNS || e.Table != scratchTable || e.Reason != bolttable.ClearCodec {
			return fmt.Errorf("a pending entry %+v is no codec clear of scratch", *e)
		}
	}
	if err := clearEntriesAllowed(marks, k, len(entries)); err != nil {
		return err
	}
	switch {
	case rows != 0 && rows != scratchFill:
		return fmt.Errorf("scratch holds %d rows, a fill's part", rows)
	case len(entries) == 1 && rows != 0:
		return fmt.Errorf("clear %d's entry is pending with scratch holding %d rows", k, rows)
	case rows != 0 && !slices.Contains(marks, markFill(k+1, "start")):
		return fmt.Errorf("scratch holds rows clear %d's commit point emptied", k)
	}
	return fillRowsAllowed(marks, k, rows)
}

// fillRowsAllowed is clearStateAllowed's rule for scratch's rows after
// clear k's next fill: they stand from its ok, unless the Tx.Clear after
// the last fill has started, and are gone after that Tx.Clear's ok.
func fillRowsAllowed(marks []string, k, rows int) error {
	txCleared := k == clears && slices.Contains(marks, markTxClear("start"))
	switch {
	case rows == 0 && slices.Contains(marks, markFill(k+1, "ok")) && !txCleared:
		return fmt.Errorf("after %q scratch is empty", markFill(k+1, "ok"))
	case rows != 0 && k == clears && slices.Contains(marks, markTxClear("ok")):
		return errors.New("scratch holds rows the Tx.Clear's commit emptied")
	}
	return nil
}

// clearEntriesAllowed is clearStateAllowed's rule for the n entries
// pending after clear k: none before any clear, then the one clear k
// wrote until its acknowledgement removes it.
func clearEntriesAllowed(marks []string, k, n int) error {
	switch {
	case k == 0 && n != 0:
		return fmt.Errorf("%d entries pending before any clear committed", n)
	case k > 0 && n > 1:
		return fmt.Errorf("%d entries pending after clear %d, want at most its one", n, k)
	case k > 0 && n == 0 && !slices.Contains(marks, markAck(k, "start")):
		return fmt.Errorf("clear %d committed with no entry before its acknowledgement", k)
	case k > 0 && n == 1 && slices.Contains(marks, markAck(k, "ok")):
		return fmt.Errorf("clear %d's entry is pending after %q", k, markAck(k, "ok"))
	}
	return nil
}

// checkClearCopy checks clear k's copy against the marks. Clear k+1's
// pruning removes it, and pruning syncs nothing, so a crash may undo the
// removal until clear k+2 publishes its copy, which syncs copies/.
func checkClearCopy(img image, k int) error {
	path := clearCopyPath(img.dir, k)
	_, err := os.Lstat(path)
	present := err == nil
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	switch {
	case present && k+2 <= clears && slices.Contains(img.marks, markClear(k+2, "ok")):
		return fmt.Errorf("after %q clear %d's copy is not pruned", markClear(k+2, "ok"), k)
	case !present && slices.Contains(img.marks, markClear(k, "ok")) && (k == clears || !slices.Contains(img.marks, markClear(k+1, "start"))):
		return fmt.Errorf("after %q clear %d's copy is gone", markClear(k, "ok"), k)
	case present && !slices.Contains(img.marks, markClear(k, "start")):
		return fmt.Errorf("clear %d's copy is present before its start", k)
	case present:
		if err := opensWhole(path); err != nil {
			return fmt.Errorf("clear %d's copy: %w", k, err)
		}
	}
	return nil
}

// storedScratch reads the pending journal entries and scratch's row count
// of the store at path, opened read-only with scratch at revision rev.
func storedScratch(path string, rev int) (entries []bolttable.JournalEntry, rows int, err error) {
	s, t, err := declare(rev)
	if err != nil {
		return nil, 0, err
	}
	db, err := bolttable.OpenReadOnly(context.Background(), path, s, bolttable.ReadOptions{})
	if err != nil {
		return nil, 0, fmt.Errorf("the store does not open read-only: %w", err)
	}
	err = db.View(context.Background(), func(r *bolttable.ReadTx) (err error) {
		if entries, err = r.PendingResets(); err != nil {
			return err
		}
		return t.scratch.Scan(r, bolttable.Range{}, func(uint64, *[]byte) (bool, error) {
			rows++
			return true, nil
		})
	})
	if cerr := closeReadDB(db); err == nil {
		err = cerr
	}
	return entries, rows, err
}

// storedScratchRev answers the revision of scratch's codec the store file
// at path stores: the revision whose declaration digest of the namespace
// scratch equals the stored one. A read-only open serves a file whose
// clearable table differs from the build's, so the first revision's
// schema reads the stored digests.
func storedScratchRev(path string) (int, error) {
	s, err := workloadSchema(1)
	if err != nil {
		return 0, err
	}
	db, err := bolttable.OpenReadOnly(context.Background(), path, s, bolttable.ReadOptions{})
	if err != nil {
		return 0, fmt.Errorf("the store does not open read-only: %w", err)
	}
	var stored []bolttable.DeclarationDigest
	err = db.View(context.Background(), func(r *bolttable.ReadTx) (err error) {
		stored, err = r.Declarations()
		return err
	})
	if cerr := closeReadDB(db); err == nil {
		err = cerr
	}
	if err != nil {
		return 0, err
	}
	at := slices.IndexFunc(stored, func(d bolttable.DeclarationDigest) bool { return d.Namespace == scratchNS })
	if at < 0 {
		return 0, errors.New("the store holds no namespace scratch")
	}
	for rev := 1; rev <= lastScratch; rev++ {
		s, err := workloadSchema(rev)
		if err != nil {
			return 0, err
		}
		want, err := s.Declarations()
		if err != nil {
			return 0, err
		}
		if i := slices.IndexFunc(want, func(d bolttable.DeclarationDigest) bool { return d.Namespace == scratchNS }); i >= 0 && want[i].Digest == stored[at].Digest {
			return rev, nil
		}
	}
	return 0, errors.New("scratch's stored declaration is no revision the workload declares")
}

// declareStored is declare with scratch at the revision the store file at
// path stores.
func declareStored(path string) (*bolttable.Schema, *tables, error) {
	rev, err := storedScratchRev(path)
	if err != nil {
		return nil, nil, err
	}
	return declare(rev)
}
