package bolttable

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"go.etcd.io/bbolt"
)

// swapHook, nil outside tests, runs before each step that puts the second
// file in place; its error ends the open there, as a crash would.
var swapHook func(step string) error

// update brings the store to the form op.schema declares: it writes a second
// file beside the live one, links the live one under copies/ and renames the
// second over it. The live file is never written, so it is the copy.
func (op *opening) update(p *plan) error {
	// One update holds little but makes much garbage, which a small computer
	// has no room for.
	defer debug.SetGCPercent(debug.SetGCPercent(25))
	for {
		op.discardDamaged()
		err := op.replace(p)
		g, ok := errors.AsType[*groupFault](err)
		if !ok {
			return err
		}
		// What can be fetched again never keeps a store from opening.
		p.emptied[g.ns] = g.Error()
	}
}

// groupFault is a fault of the records of ns, a refetchable group, which the
// update then empties.
type groupFault struct { //nolint:errname // the name an app reads
	ns *Namespace
	error
}

// ofRecords reports whether err is about the stored records, not about the
// disk or the caller.
func ofRecords(err error) bool {
	return slices.ContainsFunc([]error{ErrUpgradeBlocked, errCallback, ErrCorrupt, errCounterRange, ErrInvalidFile, ErrTooLarge, ErrMisuse}, func(s error) bool { return errors.Is(err, s) })
}

// replace is one attempt of update.
func (op *opening) replace(p *plan) error { //nolint:gocognit,gocyclo // one pass whose steps stand in the order they happen
	name := freshWorkName("next")
	f, err := op.priv.work.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fileError(filePrivateDir, op.priv.work.path(name), err)
	}
	err = ownerOnly(op.logger, f)
	if err == nil {
		err = lockData(f, true)
	}
	if err != nil {
		closeDescriptor(f)
		_ = op.priv.work.Remove(name)
		return err
	}
	e, err := startEngine(f, false, op.logger)
	if err != nil {
		_ = op.priv.work.Remove(name)
		return outOfSpace(err, "upgrade", op.priv.work, 0)
	}
	swapped, again := false, false
	op.stuck, op.renamed = false, false
	defer func() {
		if swapped {
			return
		}
		if !again {
			op.discardDamaged()
		}
		if op.stuck {
			releaseEngineFile(f)
		} else {
			_ = engineClose(e.Close)
		}
		_ = op.priv.work.Remove(name)
		if op.kept != "" && !op.renamed { // nothing was dropped after all
			_ = op.priv.copies.Remove(filepath.Base(op.kept))
			op.kept = ""
		}
	}()
	if fail := op.fillSecond(p, e); fail != nil {
		return fail
	}
	if op.marked {
		if fail := op.runInSecond(e, op.opts.Restored, callbackRestored); fail != nil {
			return fail
		}
	}
	if op.opts.rewrite != nil {
		if fail := op.runInSecond(e, op.opts.rewrite, callbackRewrite); fail != nil {
			return fail
		}
	}
	// What such a function replaced lies in free pages of e, an open secret or
	// one sealed with the old key: then a third file, written from e, is the one
	// that counts.
	if op.opts.rewrite != nil || op.marked && op.opts.Restored != nil && op.opts.Key.ID != "" {
		again = true
		return op.afresh(p, e)
	}
	if op.kept, err = op.keepDamaged(); err != nil {
		return err
	}
	if op.copy, err = op.swapIn(name); err != nil {
		return err
	}
	swapped = true
	old := op.engine
	op.engine, op.ef = e, f
	if op.file != nil { // the replaced file, which did not open
		closeDescriptor(op.file)
		op.file = nil
	}
	if old != nil {
		if err := engineClose(old.Close); err != nil {
			return fmt.Errorf("%w: %w", errCloseFailed, err)
		}
	}
	if op.noCopy {
		return nil
	}
	if err := prune(op.priv.copies, time.Now()); err != nil { // the store is in place, so this keeps nobody from it
		eventCopiesLeft.log(op.logger, "error", err.Error())
	}
	return nil
}

// fillSecond writes the whole store into e, in the form p plans.
func (op *opening) fillSecond(p *plan, e *bbolt.DB) error {
	read, err := beginEngine(op.from(), false)
	if err != nil {
		return engineFault("begin the update's read", err)
	}
	defer func() { _ = read.Rollback() }()
	s := &secondFile{
		p: p, schema: op.schema, read: read, work: op.priv.work, fp: op.fp, keyID: op.newKeyID(),
		w: &copyWriter{done: op.ctx.Done(), dst: e},
	}
	if op.opts.DropDamaged {
		s.drop = op.drop
	}
	if op.source != nil && op.engine != nil {
		if s.floor, err = beginEngine(op.engine, false); err != nil {
			return engineFault("begin the read of the replaced file", err)
		}
		defer func() { _ = s.floor.Rollback() }()
	}
	err = s.fill(op.ctx, op.from(), "upgrade")
	op.stuck = s.stuck
	return err
}

// from is the file the second one is written from: a copy that is being
// restored, or the live file.
func (op *opening) from() *bbolt.DB { return cmp.Or(op.source, op.engine) }

// fill writes the whole store of src, which s reads, into s's file.
func (s *secondFile) fill(ctx context.Context, src *bbolt.DB, what string) error {
	need, err := guardRead(func() (int64, error) {
		if s.p.only != nil {
			return 0, nil // a few of its records; the disk says when it is full
		}
		return copyEstimate(src, s.read), nil
	})
	if err != nil {
		return err
	}
	avail, err := freeSpace(s.work.Name())
	if err != nil {
		return err
	}
	if avail < need {
		return &SpaceError{Op: what, Dir: s.work.path("."), Need: need, Free: avail}
	}
	_, err = guardRead(func() (struct{}, error) { return struct{}{}, s.write() })
	if err == nil {
		err = s.w.commit()
	}
	if err != nil {
		if errors.Is(err, errCopyEnded) {
			err = ctx.Err()
		}
		if pe := s.w.rollback(); pe != nil {
			s.stuck = true
			err = errors.Join(err, pe)
		}
		return outOfSpace(err, what, s.work, need)
	}
	return nil
}

// ofOlder reports whether the file about to be replaced is one an older
// program wrote and can be gone back to.
func (op *opening) ofOlder() bool {
	if op.source == nil {
		return op.plan != nil && op.plan.changed
	}
	older := false
	if op.engine != nil { // a restore: the plan is about the copy
		_ = readLibrary(op.engine, func(tx *bbolt.Tx) error {
			stored, raw, err := checkLibrary(tx, op.schema)
			if err == nil {
				var p *plan
				if p, err = compare(stored, raw, op.schema); err == nil {
					older = p.changed
				}
			}
			return err
		})
	}
	return older
}

// swapIn puts the finished work/ file name in the live file's place and
// answers where the old one stays. Both names are durable in turn, so at
// every moment the data path names a whole file, the old or the new.
func (op *opening) swapIn(name string) (string, error) { //nolint:gocognit // one pass whose steps stand in the order they happen
	at := func(step string) error {
		if swapHook != nil {
			return swapHook(step)
		}
		return nil
	}
	anchor, private := dataDir(op.lock.anchor), privateDirName(op.base)
	n, err := nextCopyNumber(op.priv.copies)
	if err != nil {
		return "", err
	}
	prefix := replacedPrefix
	if op.ofOlder() {
		prefix = updatedPrefix
	}
	old := copyFileName(prefix, n, time.Now())
	if err := at("link"); err != nil {
		return "", err
	}
	switch _, err := anchor.Lstat(op.base); {
	case op.noCopy:
		old = ""
	case errors.Is(err, fs.ErrNotExist): // a copy takes the place of a lost file
		old = ""
	case err != nil:
		return "", fileError(fileData, op.abs, err)
	default:
		if err := linkNew(anchor, op.base, filepath.Join(private, copiesDir, old), op.priv.copies); err != nil {
			return "", err
		}
	}
	if err := at("rename"); err != nil {
		return "", err
	}
	if err := publishReplace(anchor, filepath.Join(private, workDir, name), op.base); err != nil {
		if fe, ok := errors.AsType[*FileError](err); ok && fe.Check == fileReplace {
			if old != "" {
				_ = op.priv.copies.Remove(old)
			}
			return "", err
		}
		op.renamed = true
		return "", err
	}
	op.renamed = true
	if old == "" {
		return "", at("serve")
	}
	return joinRoot(op.priv.copies.Root, old), at("serve")
}

// dropAlias removes a copy that is the live file under a second name, which
// an update that ended between its link and its rename leaves: a later write
// to the live file would change that copy too.
func (op *opening) dropAlias() error {
	names, err := copyNames(op.priv.copies)
	if err != nil {
		return err
	}
	live, err := op.lock.anchor.Lstat(op.base)
	if err != nil {
		return fileError(fileData, op.abs, err)
	}
	for _, c := range names {
		fi, err := op.priv.copies.Lstat(c.name)
		if err != nil {
			return fileError(filePrivateDir, op.priv.copies.path(c.name), err)
		}
		if !os.SameFile(fi, live) {
			continue
		}
		if err := op.priv.copies.Remove(c.name); err != nil {
			return fileError(fileCleanup, op.priv.copies.path(c.name), err)
		}
		if err := syncDir(op.priv.copies); err != nil {
			return err
		}
	}
	return nil
}

// secondFile writes one read of a store into another file in the form a plan
// gives it: rows as stored, every index and counter built from the rows.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type secondFile struct { //nolint:gocritic // typeDefFirst: it stands beside its writers
	p      *plan
	schema *Schema
	read   *bbolt.Tx
	w      *copyWriter
	work   dirRoot
	stuck  bool // the engine's rollback panicked, and its close would wait forever
	fp     fingerprintKey
	floor  *bbolt.Tx                                   // the file a restore replaces, whose numbers are not given out again; nil for none
	mark   *copyMark                                   // written into a copy; nil for a store
	keyID  string                                      // the number of the key its sealed fields belong to
	bare   bool                                        // a copy: records alone, no lists and no totals
	drop   func(table string, key, value []byte) error // keeps a damaged record aside; nil when one refuses the update
}

func (s *secondFile) write() error {
	if err := s.library(); err != nil {
		return err
	}
	c := s.read.Cursor()
	for ns, _ := c.First(); ns != nil; ns, _ = c.Next() {
		if bytes.Equal(ns, libraryBucket) || s.schema.declares(string(ns)) || s.p.only != nil {
			continue
		}
		if err := s.w.bucket(nil, bytes.Clone(ns), s.read.Bucket(ns)); err != nil {
			return err
		}
	}
	for _, ns := range s.schema.namespaces {
		if err := s.namespace(ns); err != nil {
			return err
		}
	}
	return nil
}

// sortFile makes a file in work/ that has no name once it is open, so
// nothing is left of it however the update ends.
func (s *secondFile) sortFile() (*os.File, error) {
	name := freshWorkName("sort")
	f, err := s.work.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	if err := s.work.Remove(name); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func (s *Schema) declares(ns string) bool {
	return slices.ContainsFunc(s.namespaces, func(n *Namespace) bool { return n.id == ns })
}

// library writes the library bucket: its records as stored, but for
// the description of each table and the groups to fill, which the plan gives.
func (s *secondFile) library() error { //nolint:gocognit,gocyclo // one pass whose steps stand in the order they happen
	src := s.read.Bucket(libraryBucket)
	if err := s.w.create(nil, libraryBucket, src.Sequence()); err != nil {
		return err
	}
	path := [][]byte{libraryBucket}
	fill := map[string]string{}
	c := src.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		var err error
		switch {
		case bytes.Equal(k, tablesBucket), bytes.Equal(k, copyKeyName), bytes.Equal(k, keyIDName):
		case bytes.Equal(k, toFillBucket):
			err = src.Bucket(k).ForEach(func(ns, why []byte) error { fill[string(ns)] = string(why[recordSum:]); return nil })
		case v == nil:
			err = s.w.bucket(path, bytes.Clone(k), src.Bucket(k))
		default:
			err = s.w.put(path, k, v)
		}
		if err != nil {
			return err
		}
	}
	for ns, why := range s.p.emptied {
		fill[ns.id] = why
	}
	if s.keyID != "" {
		if err := s.w.put(path, keyIDName, sealed(libraryName, keyIDName, []byte(s.keyID))); err != nil {
			return err
		}
	}
	if s.mark != nil {
		if err := s.w.put(path, copyKeyName, sealed(libraryName, copyKeyName, s.mark.encode())); err != nil {
			return err
		}
	}
	if err := s.w.create(path, tablesBucket, 0); err != nil {
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(s.p.forms)) {
		if err := s.w.put([][]byte{libraryBucket, tablesBucket}, []byte(id), sealed(libraryName, []byte(id), s.p.forms[id])); err != nil {
			return err
		}
	}
	if err := s.w.create(path, toFillBucket, 0); err != nil {
		return err
	}
	for _, ns := range slices.Sorted(maps.Keys(fill)) {
		if err := s.w.put([][]byte{libraryBucket, toFillBucket}, []byte(ns), sealed(libraryName, []byte(ns), []byte(fill[ns]))); err != nil {
			return err
		}
	}
	return nil
}

// namespace writes ns: the tables this build declares, and as stored those
// it does not know.
func (s *secondFile) namespace(ns *Namespace) error { //nolint:gocognit // one pass whose steps stand in the order they happen
	if err := s.w.create(nil, []byte(ns.id), 0); err != nil {
		return err
	}
	path := [][]byte{[]byte(ns.id)}
	declared := map[string]bool{}
	for _, d := range s.schema.tables {
		if d.ns != ns {
			continue
		}
		declared[d.id] = true
		if err := s.table(d); err != nil {
			if s.p.refetch[ns] && ofRecords(err) {
				return &groupFault{ns: ns, error: err}
			}
			return err
		}
	}
	src := s.read.Bucket([]byte(ns.id))
	if src == nil {
		return nil
	}
	c := src.Cursor()
	for id, _ := c.First(); id != nil; id, _ = c.Next() {
		if declared[string(id)] || s.p.only != nil {
			continue
		}
		if err := s.w.bucket(path, bytes.Clone(id), src.Bucket(id)); err != nil {
			return err
		}
	}
	return nil
}

// table writes d's rows and builds everything derived from them. The rows
// bucket keeps its sequence, so no number is given out twice, a cleared
// table's included.
func (s *secondFile) table(d *tableDef) error { //nolint:gocognit,gocyclo // one pass whose steps stand in the order they happen
	path := [][]byte{[]byte(d.ns.id), []byte(d.id)}
	if err := s.w.create(path[:1], path[1], 0); err != nil {
		return err
	}
	var rows *bbolt.Bucket
	if tb := tableBucket(s.read, d); tb != nil {
		if rows = tb.Bucket(rowsBucket); rows == nil && !s.p.clears(d) {
			return &CorruptError{Namespace: d.ns.name, Table: d.name, What: corruptMissing}
		}
	}
	names := d.bucketNames()
	if s.bare {
		names = [][]byte{rowsBucket}
	}
	for _, name := range names {
		var seq uint64
		if bytes.Equal(name, rowsBucket) {
			seq = s.lastNumber(d, rows)
		}
		if err := s.w.create(path, name, seq); err != nil {
			return err
		}
	}
	if s.bare {
		if rows == nil || s.p.clears(d) {
			return nil
		}
		return s.whole(d, rows, func(k, v []byte) error { return s.w.put(append(path, rowsBucket), k, v) })
	}
	lists := make([]*sorter, len(d.indexes))
	for i := range lists {
		lists[i] = &sorter{create: s.sortFile}
		defer lists[i].close() //nolint:gocritic // deferInLoop: one a list, closed together
	}
	sums := make([]wide, len(d.counters))
	if rows != nil && !s.p.clears(d) {
		if err := s.rows(d, rows, append(path, rowsBucket), lists, sums); err != nil {
			return err
		}
	}
	for i, ix := range d.indexes {
		if err := s.index(ix, lists[i], append(path, ix.bucket)); err != nil {
			return err
		}
		lists[i].close()
	}
	for i, c := range d.counters {
		total, ok := sums[i].total(0)
		if !ok {
			return fmt.Errorf("%w: counter %s", errCounterRange, c.qualified())
		}
		if err := s.w.put(append(path, countersBucket), []byte(c.name), c.sealed(total)); err != nil {
			return err
		}
	}
	return nil
}

// lastNumber is the highest record number d gave out, in rows, nil for none,
// and in the file a restore replaces.
func (s *secondFile) lastNumber(d *tableDef, rows *bbolt.Bucket) uint64 {
	var seq uint64
	if rows != nil {
		seq = rows.Sequence()
	}
	if s.floor != nil {
		if tb := tableBucket(s.floor, d); tb != nil {
			if live := tb.Bucket(rowsBucket); live != nil {
				seq = max(seq, live.Sequence())
			}
		}
	}
	return seq
}

// clears reports whether the plan empties d.
func (p *plan) clears(d *tableDef) bool {
	return p.emptied[d.ns] != "" || p.only != nil && !p.only[d]
}

// emptiedIDs answers the emptied groups, sorted.
func (p *plan) emptiedIDs() []string {
	out := make([]string, 0, len(p.emptied))
	for ns := range p.emptied {
		out = append(out, ns.id)
	}
	slices.Sort(out)
	return out
}

// rows copies d's rows to path and collects their entries and weights. A
// damaged row, and a whole one this build cannot read, refuse the update,
// with how many there are; with drop set a damaged one is kept aside.
func (s *secondFile) rows(d *tableDef, rows *bbolt.Bucket, path [][]byte, lists []*sorter, sums []wide) error { //nolint:gocognit // one pass whose steps stand in the order they happen
	unread := 0
	first := s.lastNumber(d, rows)
	seq := first
	each := func(k, v []byte) error {
		key := bytes.Clone(k)
		seq = d.highestKey(seq, key)
		fp := func() string { return s.fp.of(key) }
		b, err := d.unseal(key, v)
		if err != nil {
			return err // source hands on whole rows alone
		}
		ck, err := d.parse(bytes.Clone(key))
		var cv any
		if err == nil {
			cv, err = d.decode(bytes.Clone(b))
		}
		if err != nil {
			unread++
			return nil
		}
		for i, ix := range d.indexes {
			entries, err := ix.entriesOf(ck, cv, key, fp)
			if err != nil {
				return err
			}
			for _, e := range entries {
				if err := lists[i].add(ix.storedKey(e.Key, key), ix.storedValue(e.Value, key)); err != nil {
					return err
				}
			}
		}
		for i, ct := range d.counters {
			n, err := ct.weightOf(ck, cv, fp)
			if err != nil {
				return err
			}
			sums[i].add(n)
		}
		return s.w.put(path, key, v)
	}
	err := s.source(d, rows, each)
	if err == nil && seq > first {
		err = s.w.sequence(path, seq)
	}
	if err != nil {
		return err
	}
	if unread > 0 {
		return fmt.Errorf("%w: table %s: this build cannot read %s; raise the table's Form and declare the step", ErrUpgradeBlocked, d.qualified(), plural(unread, "whole record"))
	}
	return nil
}

// source hands each of d's undamaged rows to each, in key order and in d's
// form.
func (s *secondFile) source(d *tableDef, rows *bbolt.Bucket, each func(key, value []byte) error) error {
	if steps := s.p.converts[d]; len(steps) > 0 {
		return s.convertedRows(d, steps, rows, each)
	}
	return s.whole(d, rows, each)
}

// whole hands each of d's undamaged rows to each as stored. Damaged ones
// refuse the update with their number, or are kept aside.
func (s *secondFile) whole(d *tableDef, rows *bbolt.Bucket, each func(key, value []byte) error) error {
	damaged := 0
	var prev []byte
	c := rows.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		_, err := d.unseal(k, v)
		switch {
		case err == nil: // a damaged key may stand anywhere, a whole one not
			if err = keyAbove(prev, k); err == nil {
				prev, err = k, each(k, v)
			}
		case s.drop != nil && !s.p.refetch[d.ns]: // else the group is emptied
			err = s.drop(d.id, k, v)
		default:
			damaged++
			err = nil
		}
		if err != nil {
			return err
		}
	}
	if damaged > 0 && s.bare {
		return fmt.Errorf("%w: table %s holds %s, so no copy is made; the guide on damage says what to do", ErrCorrupt, d.qualified(), plural(damaged, "damaged record"))
	}
	if damaged > 0 {
		return fmt.Errorf("%w: table %s holds %s; restore a copy, or open once with Options.DropDamaged to go on without", ErrUpgradeBlocked, d.qualified(), plural(damaged, "damaged record"))
	}
	return nil
}

// index writes ix's sorted entries to path. Two rows on one key of a unique
// index refuse the update, with how many there are.
func (s *secondFile) index(ix *indexDef, list *sorter, path [][]byte) error {
	var prev []byte
	repeated := 0
	err := list.merge(func(key, value []byte) error {
		if prev != nil && bytes.Equal(prev, key) {
			repeated++
			return nil
		}
		prev = key
		return s.w.put(path, key, value)
	})
	if err == nil && repeated > 0 {
		err = fmt.Errorf("%w: %d records repeat a key of unique index %s", ErrUpgradeBlocked, repeated, ix.qualified())
	}
	return err
}

// convertedRows answers d's stored rows, run through steps, in the order of
// their new keys, those on one key merged.
func (s *secondFile) convertedRows(d *tableDef, steps []*formStep, rows *bbolt.Bucket, emit func(key, value []byte) error) error {
	list := &sorter{create: s.sortFile}
	defer list.close()
	unfit := 0
	err := s.whole(d, rows, func(k, v []byte) error {
		nk, nv, ok, err := d.converted(steps, k, v)
		switch {
		case errors.Is(err, errUnfit):
			unfit++
			return nil
		case err != nil:
			return fmt.Errorf("%w: table %s, key %s: %w", ErrUpgradeBlocked, d.qualified(), s.fp.of(k), err)
		case ok:
			return list.add(nk, nv)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if unfit > 0 {
		return fmt.Errorf("%w: table %s: the step from form %d cannot read %s%s", ErrUpgradeBlocked, d.qualified(), steps[0].from, plural(unfit, "whole record"), s.misfit(d, steps[0]))
	}
	return merged(d, list, emit)
}

// misfit says which field the type a step reads lacks, told from the file's
// description of the table: a record's own text may be a stored value.
func (s *secondFile) misfit(d *tableDef, from *formStep) string {
	forms, _, err := storedForms(s.read, s.schema)
	if err != nil || forms[d.id] == nil || from.fields == nil {
		return ""
	}
	then := *forms[d.id]
	then.Fields = from.fields
	if why := forms[d.id].unlike(&then); why != "" {
		return ": " + strings.ReplaceAll(why, "this build has", "its type has")
	}
	return ""
}

func merged(d *tableDef, list *sorter, emit func(key, value []byte) error) error {
	var key, value []byte
	repeated := 0
	err := list.merge(func(k, v []byte) error {
		if key != nil && bytes.Equal(k, key) {
			if d.merge == nil {
				repeated++
				return nil
			}
			m, err := d.mergeValues(key, value, v)
			value = m
			return err
		}
		if key != nil && repeated == 0 {
			if err := emit(key, value); err != nil {
				return err
			}
		}
		key, value = k, v
		return nil
	})
	switch {
	case err != nil:
		return err
	case repeated > 0:
		return fmt.Errorf("%w: table %s: %d records come to a key another one has; DefineMerge says how they become one", ErrUpgradeBlocked, d.qualified(), repeated)
	case key != nil:
		return emit(key, value)
	}
	return nil
}
