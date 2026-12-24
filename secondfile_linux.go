package bolttable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"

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
	name := freshWorkName("next")
	f, err := op.priv.work.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fileError(FilePrivateDir, op.priv.work.path(name), err)
	}
	if _, err = ownerOnly(op.logger, f, "data"); err == nil {
		err = lockData(f, op.priv.work.path(name), true)
	}
	if err != nil {
		closeDescriptor(f)
		_ = op.priv.work.Remove(name)
		return err
	}
	e, err := startEngine(f, false, op.logger)
	if err != nil {
		_ = op.priv.work.Remove(name)
		return err
	}
	swapped := false
	defer func() {
		if !swapped {
			_ = engineClose(e.Close)
			_ = op.priv.work.Remove(name)
		}
	}()
	if err := op.fillSecond(p, e); err != nil {
		return err
	}
	if op.copy, err = op.swapIn(name); err != nil {
		return err
	}
	swapped = true
	old := op.engine
	op.engine, op.ef, op.pgSize = e, f, newPageSize
	if err := engineCause(engineClose(old.Close)); err != nil {
		return fmt.Errorf("%w: %w", ErrCloseFailed, err)
	}
	return prune(op.priv.copies, op.opts.Reset.keep())
}

// fillSecond writes the whole store into e, in the form p plans.
func (op *opening) fillSecond(p *plan, e *bbolt.DB) error {
	read, err := beginEngine(op.engine, false)
	if err != nil {
		return engineFault("begin the update's read", err)
	}
	defer func() { _ = read.Rollback() }()
	need, err := guardRead(func() (int64, error) { return copyEstimate(op.engine, read), nil })
	if err != nil {
		return err
	}
	avail, err := freeSpace(op.priv.work.Name())
	if err != nil {
		return err
	}
	if avail < need {
		return &SpaceError{Op: "upgrade", Need: need, Free: avail}
	}
	s := &secondFile{
		p: p, schema: op.schema, read: read, work: op.priv.work, fp: op.fp,
		w: &copyWriter{done: op.ctx.Done(), dst: e},
	}
	_, err = guardRead(func() (struct{}, error) { return struct{}{}, s.write() })
	if err == nil {
		err = s.w.commit()
	}
	if err != nil {
		if pe := s.w.rollback(); pe != nil {
			err = errors.Join(err, pe)
		}
		if errors.Is(err, errCopyEnded) {
			return op.ctx.Err()
		}
		return spaceError(err)
	}
	return nil
}

// swapIn puts the finished work/ file name in the live file's place and
// answers where the old one stays. Both names are durable in turn, so at
// every moment the data path names a whole file, the old or the new.
func (op *opening) swapIn(name string) (string, error) {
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
	old := fmt.Sprintf("old-%d", n)
	if err := at("link"); err != nil {
		return "", err
	}
	if err := linkNew(anchor, op.base, filepath.Join(private, copiesDir, old), op.priv.copies, op.logger); err != nil {
		return "", err
	}
	if err := at("rename"); err != nil {
		return "", err
	}
	if err := publishReplace(anchor, filepath.Join(private, workDir, name), op.base, op.priv.work, op.logger); err != nil {
		if fe, ok := errors.AsType[*FileError](err); ok && fe.Check == FileReplace {
			_ = op.priv.copies.Remove(old)
		}
		return "", err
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
		return fileError(FileData, "", err)
	}
	for _, c := range names {
		fi, err := op.priv.copies.Lstat(c.name)
		if err != nil {
			return fileError(FilePrivateDir, op.priv.copies.path(c.name), err)
		}
		if !os.SameFile(fi, live) {
			continue
		}
		if err := op.priv.copies.Remove(c.name); err != nil {
			return fileError(FileCleanup, op.priv.copies.path(c.name), err)
		}
		if err := syncDir(op.priv.copies, op.logger); err != nil {
			return err
		}
	}
	return nil
}

// secondFile writes one read of a store into another file in the form a plan
// gives it: rows as stored, every index and counter built from the rows.
type secondFile struct {
	p      *plan
	schema *Schema
	read   *bbolt.Tx
	w      *copyWriter
	work   dirRoot
	fp     fingerprintKey
}

func (s *secondFile) write() error {
	if err := s.library(); err != nil {
		return err
	}
	c := s.read.Cursor()
	for ns, _ := c.First(); ns != nil; ns, _ = c.Next() {
		if bytes.Equal(ns, libraryBucket) || s.schema.declares(string(ns)) {
			continue
		}
		if err := s.w.bucket(nil, bytes.Clone(ns), s.read.Bucket(ns), false); err != nil {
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
func (s *secondFile) library() error {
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
		case isLeftOut(k):
		case bytes.Equal(k, tablesBucket):
		case bytes.Equal(k, toFillBucket):
			err = src.Bucket(k).ForEach(func(ns, why []byte) error { fill[string(ns)] = string(why); return nil })
		case v == nil:
			err = s.w.bucket(path, bytes.Clone(k), src.Bucket(k), false)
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
	if err := s.w.create(path, tablesBucket, 0); err != nil {
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(s.p.forms)) {
		if err := s.w.put([][]byte{libraryBucket, tablesBucket}, []byte(id), s.p.forms[id]); err != nil {
			return err
		}
	}
	if err := s.w.create(path, toFillBucket, 0); err != nil {
		return err
	}
	for _, ns := range slices.Sorted(maps.Keys(fill)) {
		if err := s.w.put([][]byte{libraryBucket, toFillBucket}, []byte(ns), []byte(fill[ns])); err != nil {
			return err
		}
	}
	return nil
}

// namespace writes ns: the tables this build declares, and as stored those
// it does not know.
func (s *secondFile) namespace(ns *Namespace) error {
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
			return err
		}
	}
	src := s.read.Bucket([]byte(ns.id))
	if src == nil {
		return nil
	}
	c := src.Cursor()
	for id, _ := c.First(); id != nil; id, _ = c.Next() {
		if declared[string(id)] {
			continue
		}
		if err := s.w.bucket(path, bytes.Clone(id), src.Bucket(id), false); err != nil {
			return err
		}
	}
	return nil
}

// table writes d's rows and builds everything derived from them. The rows
// bucket keeps its sequence, so no number is given out twice, a cleared
// table's included.
func (s *secondFile) table(d *tableDef) error {
	path := [][]byte{[]byte(d.ns.id), []byte(d.id)}
	if err := s.w.create(path[:1], path[1], 0); err != nil {
		return err
	}
	var rows *bbolt.Bucket
	if tb := tableBucket(s.read, d); tb != nil {
		if rows = tb.Bucket(rowsBucket); rows == nil {
			return &CorruptError{Namespace: d.ns.name, Table: d.name, What: CorruptMissing}
		}
	}
	for _, name := range d.bucketNames() {
		var seq uint64
		if rows != nil && bytes.Equal(name, rowsBucket) {
			seq = rows.Sequence()
		}
		if err := s.w.create(path, name, seq); err != nil {
			return err
		}
	}
	lists := make([]*sorter, len(d.indexes))
	for i := range lists {
		lists[i] = &sorter{create: s.sortFile}
		defer lists[i].close()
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
			return fmt.Errorf("%w: counter %s", ErrCounterRange, c.qualified())
		}
		if err := s.w.put(append(path, countersBucket), []byte(c.name), binary.BigEndian.AppendUint64(nil, uint64(total))); err != nil { //nolint:gosec // G115: a total is stored as an int64's two's complement bits
			return err
		}
	}
	return nil
}

// clears reports whether the plan empties d.
func (p *plan) clears(d *tableDef) bool { return p.emptied[d.ns] != "" }

// emptiedIDs answers the emptied groups, sorted.
func (p *plan) emptiedIDs() []string {
	var out []string
	for ns := range p.emptied {
		out = append(out, ns.id)
	}
	slices.Sort(out)
	return out
}

// rows copies d's rows to path and collects their entries and weights. A row
// that does not decode refuses the update, with how many there are.
func (s *secondFile) rows(d *tableDef, rows *bbolt.Bucket, path [][]byte, lists []*sorter, sums []wide) error {
	var damaged int
	var first error
	seq := rows.Sequence()
	each := func(k, v []byte) error {
		key := bytes.Clone(k)
		seq = d.highestKey(seq, key)
		fp := func() string { return s.fp.of(key) }
		ck, kerr := d.parse(bytes.Clone(key))
		var cv any
		verr := kerr
		if v != nil && kerr == nil {
			cv, verr = d.readDerived(v, false)
		}
		if v == nil || verr != nil {
			if damaged++; first == nil {
				first = d.undecodable(key, fp())
			}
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
	if err == nil && seq > rows.Sequence() {
		err = s.w.sequence(path, seq)
	}
	if err != nil {
		return err
	}
	if damaged > 0 {
		return fmt.Errorf("%w: table %s holds %d damaged records: %w", ErrUpgradeBlocked, d.qualified(), damaged, first)
	}
	return nil
}

// source hands each of d's rows to each, in key order and in d's form.
func (s *secondFile) source(d *tableDef, rows *bbolt.Bucket, each func(key, value []byte) error) error {
	if steps := s.p.converts[d]; len(steps) > 0 {
		return s.convertedRows(d, steps, rows, each)
	}
	var prev []byte
	c := rows.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if err := keyAbove(prev, k); err != nil {
			return err
		}
		prev = k
		if err := each(k, v); err != nil {
			return err
		}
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
	var damaged, unfit int
	var prev []byte
	c := rows.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if err := keyAbove(prev, k); err != nil {
			return err
		}
		prev = bytes.Clone(k)
		if v == nil {
			damaged++
			continue
		}
		nk, nv, ok, err := d.converted(steps, k, v)
		switch {
		case errors.Is(err, errDamaged):
			damaged++
			continue
		case errors.Is(err, errUnfit):
			unfit++
			continue
		case err != nil:
			return fmt.Errorf("%w: table %s, key %s: %w", ErrUpgradeBlocked, d.qualified(), s.fp.of(k), err)
		case ok:
			if err := list.add(nk, nv); err != nil {
				return err
			}
		}
	}
	if damaged > 0 || unfit > 0 {
		return fmt.Errorf("%w: table %s: %d damaged records, %d with a member that has no place in the value type of form %d",
			ErrUpgradeBlocked, d.qualified(), damaged, unfit, steps[0].from)
	}
	return s.merged(d, list, emit)
}

func (s *secondFile) merged(d *tableDef, list *sorter, emit func(key, value []byte) error) error {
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
