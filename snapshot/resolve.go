package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"path/filepath"
	"slices"
	"time"

	"github.com/cplieger/bolttable"
)

// resolve is the snapshot.resolve row's call: Files.Resolve through this
// Snapshot. A state still blocked answers snapshot_unfinished when an
// operation of this process left it, else snapshot_blocked.
func (s *Snapshot) resolve(ctx context.Context) (Outcome, error) {
	if !s.op.TryLock() {
		return s.c.files.Outcome(), &refusal{Code: codeBusy, Retry: busyRetry}
	}
	defer s.op.Unlock()
	o := s.c.files.Outcome()
	switch {
	case o.Blocked == nil:
		return o, nil
	case o.Blocked.Live && s.held != nil:
		return s.resolveLive(ctx)
	}
	o, err := s.c.files.resolveAt(s.c.fs, s.c.now, s.c.logger)
	if err != nil {
		return o, err
	}
	if b := o.Blocked; b != nil {
		s.refuseHandles(b)
		return o, s.blockedRefusal(b)
	}
	s.openHandles()
	return o, nil
}

// resolveLive finishes what the operation a live finish_failed left
// committed, through the handles and under the maintenance it holds, then
// ends that maintenance; a failure again keeps it held.
func (s *Snapshot) resolveLive(ctx context.Context) (Outcome, error) {
	op := s.held
	ctx = context.WithoutCancel(ctx)
	if op.marker.Op != opKeep {
		if err := op.quietAll(ctx); err != nil {
			return s.c.files.Outcome(), op.fail(stepQuiet, []string{s.c.paths.Marker}, err)
		}
	}
	r := repairState(s.c.fs, &s.c.paths, s.moveLive(ctx), s.c.now, s.c.logger)
	if b := r.outcome.Blocked; b != nil {
		s.c.files.apply(r)
		if b.State == stateFinishFailed {
			return s.c.files.Outcome(), op.fail(r.step, b.Paths, b.Err)
		}
		b.Live = true
		logBlocked(s.c.logger, b)
		return s.c.files.Outcome(), s.blockedRefusal(b)
	}
	s.c.files.apply(r)
	op.m.leave(quietAll)
	if op.resumeExports != nil {
		op.resumeExports()
	}
	if pushes(&r.outcome) && s.c.afterImport != nil {
		s.c.afterImport(ctx, r.outcome.clone())
	}
	op.m.leave(quietWrites)
	s.held = nil
	s.c.logger.Warn("snapshot: resolved an unfinished operation in place", "op", op.marker.Op, "id", op.marker.ID)
	return s.c.files.Outcome(), nil
}

// moveLive is a running process's mover: each rename runs inside its
// part's handle's Swap, and a closed handle with none left is reopened.
func (s *Snapshot) moveLive(ctx context.Context) mover {
	return func(part string, rename func() error) error {
		if rename == nil {
			l := s.c.part(part).live
			if l == nil || l.Err() == nil {
				return nil
			}
			rename = func() error { return nil }
		}
		return s.swapPart(ctx, part, rename)
	}
}

// refuseHandles has each closed handle answer b until it opens.
func (s *Snapshot) refuseHandles(b *Blocked) {
	for _, part := range partOrder {
		if l := s.c.part(part).live; l != nil {
			l.Refuse(b)
		}
	}
}

// openHandles opens each handle a blocked start kept closed. One that does
// not open reports its own outage through its Err.
func (s *Snapshot) openHandles() {
	for _, part := range partOrder {
		l := s.c.part(part).live
		if l == nil || l.Err() == nil {
			continue
		}
		if err := l.Open(); err != nil {
			s.c.logger.Warn("snapshot: a file does not open after resolve", "part", part, "err", err)
		}
	}
}

// resolveAt repairs f's blocked state through fsy, no handle open.
func (f *Files) resolveAt(fsy fsys, now func() time.Time, log *slog.Logger) (Outcome, error) {
	f.resolving.Lock()
	defer f.resolving.Unlock()
	if f.Outcome().Blocked == nil {
		return f.Outcome(), nil
	}
	r, err := f.retake(fsy)
	if err != nil {
		return f.Outcome(), err
	}
	if r == nil {
		r = repairState(fsy, &f.paths, moveDirect, now, log)
	}
	f.apply(r)
	if b := r.outcome.Blocked; b != nil {
		logBlocked(log, b)
	}
	return f.Outcome(), nil
}

// retake takes each live path's lock Recover could not, making its
// missing parent directory first. Another holder is the error, with the
// state unchanged; any other failure is the finish_failed result.
func (f *Files) retake(fsy fsys) (*result, error) {
	var failed lockFailures
	for _, part := range partOrder {
		if f.Lock(part) != nil {
			continue
		}
		live := f.paths.live(part)
		dir := filepath.Dir(live)
		if _, err := fsy.lstat(dir); errors.Is(err, fs.ErrNotExist) {
			if err := fsy.mkdirPrivate(dir); err != nil {
				failed.add(dir, fmt.Errorf("snapshot: make the directory %s: %w", dir, err))
				continue
			}
		}
		l, err := bolttable.LockPath(live, 0)
		switch {
		case errors.Is(err, bolttable.ErrLocked):
			return nil, lockedError(live, err)
		case err != nil:
			failed.add(live, err)
		default:
			f.mu.Lock()
			if f.locks == nil {
				f.locks = map[string]*bolttable.Lock{}
			}
			f.locks[part] = l
			f.mu.Unlock()
		}
	}
	return failed.result(), nil
}

// repairState finishes a finish_failed state from the files' states, and
// resolves a state Recover does not act on.
func repairState(fsy fsys, p *Paths, move mover, now func() time.Time, log *slog.Logger) *result {
	r := recoverState(fsy, p, move, log)
	if b := r.outcome.Blocked; b != nil && b.State != stateFinishFailed {
		return resolveUntrusted(fsy, p, b.State, move, now, log)
	}
	return r
}

// resolveUntrusted resolves state, one whose marker or kept record cannot
// be trusted: it finishes each file a commit could have staged, unless a
// finish would rename over an existing file, which keeps state naming it;
// then S3, one kept record naming every .pre-import present (S4), and the
// orphan locks and the marker removed (S5).
func resolveUntrusted(fsy fsys, p *Paths, state string, move mover, now func() time.Time, log *slog.Logger) *result {
	files, b := scan(fsy, p)
	if b != nil {
		return blockedAt(stepRead, b)
	}
	if b = removeTemps(fsy, p); b != nil {
		return blockedAt(stepRemove, b)
	}
	finished, conflicts, failed := finishResolvable(fsy, p, files, move)
	if failed != nil {
		return failed
	}
	if dir, err := syncDirs(fsy, []string{p.Accounts, p.Settings, p.Data}); err != nil {
		return blockedAt(stepSync, failedAt(dir, err))
	}
	if len(conflicts) > 0 {
		return blockedAt("", &Blocked{State: state, Paths: conflicts})
	}
	rec, b := resolveRecord(fsy, p)
	if b != nil {
		return blockedAt(stepRead, b)
	}
	if err := writeResolveKept(fsy, p, rec); err != nil {
		return blockedAt(stepKeep, failedAt(p.Kept, err))
	}
	if path, err := removeResolved(fsy, p); err != nil {
		return blockedAt(stepFinish, failedAt(path, err))
	}
	r := &result{outcome: Outcome{Op: opResolve, Committed: true, Started: now().UTC(), Parts: finished}}
	var kept []string
	if rec != nil {
		r.kept, r.keptBy, kept = rec.kept(), rec, rec.Parts
	}
	log.Warn("snapshot: resolved a blocked state", "state", state, "finished", finished, "kept", kept)
	for _, part := range partOrder {
		if files[part].staged && !slices.Contains(finished, part) {
			log.Warn("snapshot: a staged file no commit names is left for the next start to delete", "path", stagedName(p.live(part)))
		}
	}
	return r
}

// finishResolvable finishes each file resolve can, answering the parts it
// finished and each path a finish would rename over, or a failure.
func finishResolvable(fsy fsys, p *Paths, files map[string]onDisk, move mover) (finished, conflicts []string, failed *result) {
	rm, b := resolvableMarker(fsy, p)
	if b != nil {
		return nil, nil, blockedAt(stepRead, b)
	}
	finished = []string{}
	for _, part := range partOrder {
		mf, n, conflict := resolveFile(p, part, files[part], &rm)
		if conflict != "" {
			conflicts = append(conflicts, conflict)
			continue
		}
		var rename func() error
		if mf != nil && n != needNone {
			rename = func() error { return renameIn(fsy, mf, n == needBoth) }
			finished = append(finished, part)
		}
		if err := move(part, rename); err != nil {
			return nil, nil, blockedAt(stepSwap, failedAt(p.live(part), fmt.Errorf("snapshot: rename the %s file: %w", part, err)))
		}
	}
	return finished, conflicts, nil
}

// resolveMarker is the marker as resolve reads it.
type resolveMarker struct {
	// m is an import's naming p's files, whose files in a state of the
	// table resolve finishes.
	m *marker
	// unread is a marker that does not parse, whose every staged file
	// resolve finishes.
	unread bool
	// foreign is an import's naming other paths, which may have committed
	// a staged file under another spelling of these paths.
	foreign bool
}

// resolvableMarker reads the marker for resolve. No marker, and a revert's
// or a keep's, whose finish would overwrite or delete a file, is the zero
// resolveMarker.
func resolvableMarker(fsy fsys, p *Paths) (resolveMarker, *Blocked) {
	raw, unreadable, b := readRecordBytes(fsy, p.Marker)
	switch {
	case b != nil, unreadable:
		return resolveMarker{unread: unreadable}, b
	case raw == nil:
		return resolveMarker{}, nil
	}
	m, err := parseMarker(raw)
	switch {
	case err != nil:
		return resolveMarker{unread: true}, nil
	case m.Op != opImport:
		return resolveMarker{}, nil
	case !p.names(m):
		return resolveMarker{foreign: true}, nil
	}
	return resolveMarker{m: m}, nil
}

// resolveFile is part's file resolve finishes and the renames it needs, or
// the path that keeps the state blocked: one a finish would rename over,
// or a staged file a commit may name that resolve cannot finish, which the
// next start would delete once the marker is gone. With rm.m it is a file
// of the marker's in a state of the table; with rm.unread any staged file,
// a present live file set aside and an absent one taken as absent at
// staging.
func resolveFile(p *Paths, part string, d onDisk, rm *resolveMarker) (mf *markerFile, n need, conflict string) {
	live := p.live(part)
	switch {
	case rm.m != nil:
		i := slices.IndexFunc(rm.m.Files, func(f markerFile) bool { return f.Part == part })
		if i < 0 {
			return nil, needNone, ""
		}
		mf = &rm.m.Files[i]
		n, unmatched := fileNeed(mf, d)
		switch {
		case unmatched == "":
			return mf, n, ""
		case d.staged && unmatched == mf.Live && !d.live:
			return nil, needNone, mf.Staged
		case d.staged:
			return nil, needNone, unmatched
		}
	case rm.foreign && d.staged:
		return nil, needNone, stagedName(live)
	case rm.unread && d.staged:
		mf = &markerFile{Part: part, Live: live, Staged: stagedName(live), PreImport: preImportName(live), LiveAbsent: !d.live}
		switch {
		case d.live && d.pre:
			return nil, needNone, mf.PreImport
		case d.live:
			return mf, needBoth, ""
		}
		return mf, needSecond, ""
	}
	return nil, needNone, ""
}

// resolveRecord is the kept record naming every .pre-import present, its
// start the newest one's modification time; nil when none is present.
func resolveRecord(fsy fsys, p *Paths) (*marker, *Blocked) {
	rec := &marker{Format: markerFormat, Op: opImport, Kind: kindResolve, ID: newOpID()}
	for _, part := range partOrder {
		live := p.live(part)
		pre := preImportName(live)
		info, err := fsy.lstat(pre)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			continue
		case err != nil:
			return nil, failedAt(pre, fmt.Errorf("snapshot: read %s: %w", pre, err))
		}
		if info.ModTime().After(rec.Started) {
			rec.Started = info.ModTime()
		}
		rec.Parts = append(rec.Parts, part)
		rec.Files = append(rec.Files, markerFile{Part: part, Live: live, Staged: stagedName(live), PreImport: pre})
	}
	if len(rec.Parts) == 0 {
		return nil, nil
	}
	rec.Started = rec.Started.UTC()
	return rec, nil
}

// writeResolveKept writes rec as the kept record, or removes the kept
// record for nil, and makes it durable (S4).
func writeResolveKept(fsy fsys, p *Paths, rec *marker) error {
	if rec == nil {
		return removeKept(fsy, p.Kept)
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("snapshot: encode the kept record: %w", err)
	}
	return writeKept(context.Background(), fsy, p.Kept, raw)
}

// removeResolved removes each staged and kept file's lock whose file is
// gone, then the marker, each removal made durable (S5), answering the
// path a failure names.
func removeResolved(fsy fsys, p *Paths) (string, error) {
	var locks []string
	for _, part := range partOrder {
		live := p.live(part)
		for _, file := range []string{stagedName(live), preImportName(live)} {
			removed, err := removeOrphanLock(fsy, file)
			if err != nil {
				return lockName(file), err
			}
			if removed {
				locks = append(locks, lockName(file))
			}
		}
	}
	if dir, err := syncDirs(fsy, locks); err != nil {
		return dir, err
	}
	if err := removeIfPresent(fsy, p.Marker); err != nil {
		return p.Marker, fmt.Errorf("snapshot: remove the marker: %w", err)
	}
	if err := fsy.syncDir(filepath.Dir(p.Marker)); err != nil {
		return p.Marker, fmt.Errorf("snapshot: sync %s: %w", filepath.Dir(p.Marker), err)
	}
	return "", nil
}

// removeOrphanLock removes file's lock when file is gone, reporting
// whether it removed one.
func removeOrphanLock(fsy fsys, file string) (bool, error) {
	lock := lockName(file)
	present, err := exists(fsy, file)
	if err == nil && !present {
		present, err = exists(fsy, lock)
		if err == nil && present {
			err = fsy.remove(lock)
			return err == nil, wrapRemove(lock, err)
		}
	}
	return false, wrapRemove(lock, err)
}

// wrapRemove names lock in err, nil for nil.
func wrapRemove(lock string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("snapshot: remove %s: %w", lock, err)
}

// exists reports whether path is present.
func exists(fsy fsys, path string) (bool, error) {
	_, err := fsy.lstat(path)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	}
	return false, fmt.Errorf("snapshot: read %s: %w", path, err)
}
