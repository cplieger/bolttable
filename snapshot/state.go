package snapshot

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"path/filepath"
	"slices"

	"github.com/cplieger/go/filesafe"
)

// The blocked states.
const (
	stateStrayPreImport   = "stray_pre_import"
	stateMarkerUnreadable = "marker_unreadable"
	stateMarkerMismatch   = "marker_mismatch"
	stateFinishFailed     = "finish_failed"
)

// maxRecord bounds the marker and the kept record.
const maxRecord = 64 << 10

// record is the marker or the kept record as Recover read it.
type record struct {
	m   *marker
	raw []byte
}

// onDisk is which of a part's files Recover found.
type onDisk struct {
	live, staged, stagedLock, pre bool
}

// found is what Recover reads before it acts.
type found struct {
	marker, kept *record
	files        map[string]onDisk
}

// The renames a committed file still needs.
type need int

const (
	needNone need = iota
	needSecond
	needBoth
	// needDecision is a revert's rename or a keep's deletion of the file's
	// .pre-import.
	needDecision
)

// The ways Recover acts on what it found.
type planKind int

const (
	planNone planKind = iota
	// planDiscard deletes staging no marker names.
	planDiscard
	// planFinish rolls the marker's operation forward from its files.
	planFinish
	// planRemoveMarker finishes an operation whose kept record is written.
	planRemoveMarker
	// planDecide rolls a revert's or a keep's marker forward.
	planDecide
)

// plan is what Recover does with what it found.
type plan struct {
	needs map[string]need
	kind  planKind
}

// result is what reading a start's state and acting on it left: the
// outcome, the kept generation, and the step a finish_failed stopped at.
type result struct {
	kept    *Kept
	keptBy  *marker
	step    string
	outcome Outcome
}

// blockedAt is a result holding b, stopped at step.
func blockedAt(step string, b *Blocked) *result {
	return &result{outcome: Outcome{Blocked: b}, step: step}
}

// mover runs a part's renames. At a start it calls them; in a running
// process the part's handle runs them inside its Swap. A nil rename has a
// running process's handle opened when it is closed.
type mover func(part string, rename func() error) error

// moveDirect is a start's mover: no handle is open.
func moveDirect(_ string, rename func() error) error {
	if rename == nil {
		return nil
	}
	return rename()
}

// recoverState reads the marker, the kept record and each part's files,
// then finishes or discards by the README's "What a crash leaves" table,
// or answers the blocked state touching nothing.
func recoverState(fsy fsys, p *Paths, move mover, log *slog.Logger) *result {
	fd, b := read(fsy, p, log)
	var pl *plan
	if b == nil {
		pl, b = assess(fd, p)
	}
	if b != nil {
		return blockedAt(stepRead, b)
	}
	if b := removeTemps(fsy, p); b != nil {
		return blockedAt(stepRemove, b)
	}
	switch pl.kind {
	case planDiscard:
		return discard(fsy, p, fd, log)
	case planFinish, planRemoveMarker:
		return finish(fsy, p, fd, pl, move, log)
	case planDecide:
		return finishDecision(fsy, p, fd, pl, move, log)
	}
	r := &result{}
	if fd.kept != nil {
		r.kept, r.keptBy = keptOf(fd.kept.m, fd), fd.kept.m
	}
	return r
}

// apply records r as what Files found and did.
func (f *Files) apply(r *result) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.outcome, f.kept, f.keptBy = r.outcome, r.kept, r.keptBy
}

// logBlocked logs b, which only resolve repairs.
func logBlocked(log *slog.Logger, b *Blocked) {
	log.Error("snapshot: blocked, run import resolve", "state", b.State, "paths", b.Paths, "err", b.Err, "live", b.Live)
}

// failedAt is a finish_failed state at path.
func failedAt(path string, err error) *Blocked {
	return &Blocked{State: stateFinishFailed, Paths: []string{path}, Err: err}
}

// read is the marker, the kept record and each part's files. A record that
// does not parse, or names other paths than p, is its blocked state.
func read(fsy fsys, p *Paths, log *slog.Logger) (*found, *Blocked) {
	fd := &found{}
	var b *Blocked
	if fd.marker, b = readRecord(fsy, p.Marker, p, log); b != nil {
		return nil, b
	}
	if fd.kept, b = readRecord(fsy, p.Kept, p, log); b != nil {
		return nil, b
	}
	if fd.kept != nil && fd.kept.m.Op != opImport {
		log.Error("snapshot: the kept record is not an import's", "path", p.Kept, "op", fd.kept.m.Op)
		return nil, &Blocked{State: stateMarkerUnreadable, Paths: []string{p.Kept}}
	}
	files, b := scan(fsy, p)
	if b != nil {
		return nil, b
	}
	fd.files = files
	return fd, nil
}

// scan is which of each part's files are present.
func scan(fsy fsys, p *Paths) (map[string]onDisk, *Blocked) {
	files := map[string]onDisk{}
	for _, part := range partOrder {
		live := p.live(part)
		var d onDisk
		for _, at := range []struct {
			found *bool
			path  string
		}{
			{&d.live, live}, {&d.staged, stagedName(live)}, {&d.stagedLock, lockName(stagedName(live))}, {&d.pre, preImportName(live)},
		} {
			switch _, err := fsy.lstat(at.path); {
			case err == nil:
				*at.found = true
			case !errors.Is(err, fs.ErrNotExist):
				return nil, failedAt(at.path, fmt.Errorf("snapshot: read %s: %w", at.path, err))
			}
		}
		files[part] = d
	}
	return files, nil
}

// readRecordBytes reads the record at path: nil when absent, unreadable
// when it is no regular file within maxRecord, or the read's failure.
func readRecordBytes(fsy fsys, path string) (raw []byte, unreadable bool, b *Blocked) {
	raw, err := fsy.readBounded(context.Background(), path, maxRecord)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, false, nil
	case errors.Is(err, filesafe.ErrFileTooLarge), errors.Is(err, filesafe.ErrNotRegular), errors.Is(err, filesafe.ErrSymlinkTarget):
		return nil, true, nil
	case err != nil:
		return nil, false, failedAt(path, fmt.Errorf("snapshot: read %s: %w", path, err))
	}
	return raw, false, nil
}

// readRecord reads and parses the record at path; nil when absent.
func readRecord(fsy fsys, path string, p *Paths, log *slog.Logger) (*record, *Blocked) {
	raw, unreadable, b := readRecordBytes(fsy, path)
	switch {
	case b != nil:
		return nil, b
	case unreadable:
		return nil, &Blocked{State: stateMarkerUnreadable, Paths: []string{path}}
	case raw == nil:
		return nil, nil
	}
	m, err := parseMarker(raw)
	if err != nil {
		log.Error("snapshot: a record does not parse", "path", path, "err", err)
		return nil, &Blocked{State: stateMarkerUnreadable, Paths: []string{path}}
	}
	if !p.names(m) {
		return nil, &Blocked{State: stateMarkerMismatch, Paths: []string{path}}
	}
	return &record{m: m, raw: raw}, nil
}

// The operations and kinds a marker this build writes names.
var (
	markerOps   = []string{opImport, opRevert, opKeep}
	markerKinds = []string{kindImport, kindRestore, kindReset, kindResolve}
)

// parseMarker decodes a marker or kept record strictly: every member this
// build writes and no other, each file one of its parts in order.
func parseMarker(raw []byte) (*marker, error) {
	var m marker
	if err := jsonv2.Unmarshal(raw, &m, strict); err != nil {
		return nil, err
	}
	switch {
	case m.Format != markerFormat:
		return nil, fmt.Errorf("format %d", m.Format)
	case !slices.Contains(markerOps, m.Op):
		return nil, fmt.Errorf("operation %q", m.Op)
	case !slices.Contains(markerKinds, m.Kind):
		return nil, fmt.Errorf("kind %q", m.Kind)
	case len(m.ID) != 32 || !isLowerHex(m.ID):
		return nil, fmt.Errorf("id %q", m.ID)
	case m.Started.IsZero():
		return nil, errors.New("no start time")
	case len(m.Files) != len(m.Parts):
		return nil, fmt.Errorf("%d files for %d parts", len(m.Files), len(m.Parts))
	}
	if _, err := swapOrder(m.Parts); err != nil {
		return nil, err
	}
	for i, f := range m.Files {
		if f.Part != m.Parts[i] {
			return nil, fmt.Errorf("file %d is the %s part, its part is %s", i, f.Part, m.Parts[i])
		}
	}
	if err := checkDecision(&m); err != nil {
		return nil, err
	}
	return &m, nil
}

// checkDecision refuses an import's marker naming a kept generation, and a
// revert's or a keep's naming none, or a file its import set nothing aside
// for.
func checkDecision(m *marker) error {
	if m.Op == opImport {
		if m.Kept != "" {
			return errors.New("an import names a kept generation")
		}
		return nil
	}
	if len(m.Kept) != 32 || !isLowerHex(m.Kept) {
		return fmt.Errorf("kept generation %q", m.Kept)
	}
	for _, f := range m.Files {
		if f.LiveAbsent {
			return fmt.Errorf("a %s of the %s part, which set nothing aside", m.Op, f.Part)
		}
	}
	return nil
}

// names reports whether every file m names is its part's under p.
func (p *Paths) names(m *marker) bool {
	for _, f := range m.Files {
		live := p.live(f.Part)
		if f.Live != live || f.Staged != stagedName(live) || f.PreImport != preImportName(live) {
			return false
		}
	}
	return true
}

// assess answers what Recover does with fd, or the blocked state.
func assess(fd *found, p *Paths) (*plan, *Blocked) {
	switch {
	case fd.marker != nil && fd.marker.m.Op != opImport:
		return assessDecision(fd, p)
	case fd.marker != nil && fd.kept != nil:
		if fd.kept.m.ID != fd.marker.m.ID {
			return nil, &Blocked{State: stateMarkerMismatch, Paths: []string{p.Marker, p.Kept}}
		}
		return &plan{kind: planRemoveMarker}, nil
	case fd.marker != nil:
		return assessFinish(fd, p)
	}
	return assessUnmarked(fd, p)
}

// assessUnmarked answers what Recover does with no marker: a .pre-import
// the kept record does not name is stray, and staging is discarded.
func assessUnmarked(fd *found, p *Paths) (*plan, *Blocked) {
	var named []string
	if fd.kept != nil {
		for _, f := range fd.kept.m.Files {
			if !f.LiveAbsent {
				named = append(named, f.PreImport)
			}
		}
	}
	var strays []string
	staging := false
	for _, part := range partOrder {
		d, pre := fd.files[part], preImportName(p.live(part))
		if d.pre && !slices.Contains(named, pre) {
			strays = append(strays, pre)
		}
		staging = staging || d.staged || d.stagedLock
	}
	switch {
	case len(strays) > 0:
		return nil, &Blocked{State: stateStrayPreImport, Paths: strays}
	case staging:
		return &plan{kind: planDiscard}, nil
	}
	return &plan{kind: planNone}, nil
}

// assessFinish answers the renames each of the marker's files still needs,
// or marker_mismatch naming every file whose state is no row of the table:
// a live file with neither a staged nor a kept file beside it, a finish
// that would rename over an existing file, and an unchosen part's staged
// or kept file.
func assessFinish(fd *found, p *Paths) (*plan, *Blocked) {
	pl := &plan{kind: planFinish, needs: map[string]need{}}
	bad := []string{p.Marker}
	for _, part := range partOrder {
		d, live := fd.files[part], p.live(part)
		i := slices.IndexFunc(fd.marker.m.Files, func(f markerFile) bool { return f.Part == part })
		if i < 0 {
			if d.staged {
				bad = append(bad, stagedName(live))
			}
			if d.pre {
				bad = append(bad, preImportName(live))
			}
			continue
		}
		n, at := fileNeed(&fd.marker.m.Files[i], d)
		if at != "" {
			bad = append(bad, at)
			continue
		}
		pl.needs[part] = n
	}
	if len(bad) > 1 {
		return nil, &Blocked{State: stateMarkerMismatch, Paths: bad}
	}
	return pl, nil
}

// assessDecision answers which kept files a revert's or a keep's marker
// still needs it for, or marker_mismatch naming the marker and each path
// no row of the table holds: a kept record of another generation or other
// files, a staged file, a .pre-import the marker does not name, and a file
// to put back with neither its .pre-import nor a live file.
func assessDecision(fd *found, p *Paths) (*plan, *Blocked) {
	m := fd.marker.m
	if fd.kept != nil && (fd.kept.m.ID != m.Kept || !slices.EqualFunc(setAside(fd.kept.m), m.Files, func(f, g markerFile) bool { return sameMarkerFile(&f, &g) })) {
		return nil, &Blocked{State: stateMarkerMismatch, Paths: []string{p.Marker, p.Kept}}
	}
	pl := &plan{kind: planDecide, needs: map[string]need{}}
	bad := []string{p.Marker}
	for _, part := range partOrder {
		d, live := fd.files[part], p.live(part)
		named := slices.ContainsFunc(m.Files, func(f markerFile) bool { return f.Part == part })
		switch {
		case d.staged:
			bad = append(bad, stagedName(live))
		case !named && d.pre:
			bad = append(bad, preImportName(live))
		case named && d.pre:
			pl.needs[part] = needDecision
		case named && m.Op == opRevert && !d.live:
			bad = append(bad, live)
		}
	}
	if len(bad) > 1 {
		return nil, &Blocked{State: stateMarkerMismatch, Paths: bad}
	}
	return pl, nil
}

// fileNeed is the renames f still needs given what is on disk, or the path
// whose state is no row of the table.
func fileNeed(f *markerFile, d onDisk) (n need, unmatched string) {
	if f.LiveAbsent {
		return absentNeed(f, d)
	}
	switch {
	case d.live && d.staged && d.pre:
		return needNone, f.PreImport
	case d.live && d.staged:
		return needBoth, ""
	case d.staged && d.pre:
		return needSecond, ""
	case d.live && d.pre:
		return needNone, ""
	}
	return needNone, f.Live
}

// absentNeed is fileNeed of a file with no live file at staging, which
// sets nothing aside.
func absentNeed(f *markerFile, d onDisk) (n need, unmatched string) {
	switch {
	case d.pre:
		return needNone, f.PreImport
	case d.live && d.staged:
		return needNone, f.Live
	case d.staged:
		return needSecond, ""
	case d.live:
		return needNone, ""
	}
	return needNone, f.Live
}

// removeTemps deletes the filesafe temporaries a crash of a record's write
// strands beside the marker and the kept record.
func removeTemps(fsy fsys, p *Paths) *Blocked {
	for _, dir := range uniqueDirs(p.Marker, p.Kept) {
		if b := removeTempsIn(fsy, dir); b != nil {
			return b
		}
	}
	return nil
}

// removeTempsIn deletes the filesafe temporaries in dir and makes the
// deletions durable.
func removeTempsIn(fsy fsys, dir string) *Blocked {
	entries, err := fsy.readDir(dir)
	if err != nil {
		return failedAt(dir, fmt.Errorf("snapshot: read %s: %w", dir, err))
	}
	removed := false
	for _, e := range entries {
		if !e.Type().IsRegular() || !filesafe.IsPackageTemp(e.Name()) {
			continue
		}
		path := filepath.Join(dir, e.Name())
		if err := removeIfPresent(fsy, path); err != nil {
			return failedAt(path, fmt.Errorf("snapshot: remove %s: %w", path, err))
		}
		removed = true
	}
	if !removed {
		return nil
	}
	if err := fsy.syncDir(dir); err != nil {
		return failedAt(dir, fmt.Errorf("snapshot: sync %s: %w", dir, err))
	}
	return nil
}

// uniqueDirs are the directories of paths, each once, in order.
func uniqueDirs(paths ...string) []string {
	var dirs []string
	for _, p := range paths {
		if d := filepath.Dir(p); !slices.Contains(dirs, d) {
			dirs = append(dirs, d)
		}
	}
	return dirs
}

// discard deletes every staged file and staged lock no marker names and
// makes the deletions durable: the import never committed.
func discard(fsy fsys, p *Paths, fd *found, log *slog.Logger) *result {
	r := &result{outcome: Outcome{Op: opImport, Parts: []string{}}}
	var removed []string
	for _, part := range partOrder {
		d, staged := fd.files[part], stagedName(p.live(part))
		if !d.staged && !d.stagedLock {
			continue
		}
		r.outcome.Parts = append(r.outcome.Parts, part)
		for _, path := range []string{staged, lockName(staged)} {
			if err := removeIfPresent(fsy, path); err != nil {
				r.outcome.Blocked, r.step = failedAt(path, fmt.Errorf("snapshot: remove %s: %w", path, err)), stepRemove
				return r
			}
			removed = append(removed, path)
		}
	}
	if dir, err := syncDirs(fsy, removed); err != nil {
		r.outcome.Blocked, r.step = failedAt(dir, err), stepSync
		return r
	}
	log.Error("snapshot: an import stopped before its commit point and was discarded", "parts", r.outcome.Parts)
	if fd.kept != nil {
		r.kept, r.keptBy = keptOf(fd.kept.m, fd), fd.kept.m
	}
	return r
}

// finish rolls the marker's operation forward from its files' states:
// each file's remaining renames, the renamed entries' directories (S3),
// the kept record (S4), then the staged locks and the marker (S5). A
// failure stops at its step, a finish_failed naming the step's path.
func finish(fsy fsys, p *Paths, fd *found, pl *plan, move mover, log *slog.Logger) *result {
	m := fd.marker.m
	r := &result{outcome: m.outcome()}
	step, path, err := rollForward(fsy, p, fd, pl, move)
	if err == nil {
		step, path, err = stepFinish, p.Marker, removeMarker(fsy, p.Marker, stagedLocks(p))
	}
	if err == nil || step == stepFinish || pl.kind == planRemoveMarker {
		// The kept record is written: the generation stands whatever
		// follows.
		k := keptOf(m, fd)
		if pl.kind == planFinish {
			// The renames just set every file aside that fd found unrenamed.
			k.Missing = nil
		}
		r.kept, r.keptBy = k, m
	}
	if err != nil {
		r.outcome.Blocked, r.step = failedAt(path, err), step
		return r
	}
	log.Warn("snapshot: finished a committed operation", "op", m.Op, "id", m.ID, "parts", m.Parts)
	return r
}

// finishDecision rolls a revert's or a keep's marker forward from its
// files' states: each kept file it still needs put back or deleted, then
// S3 and S4 (settleDecision), then the staged locks and the marker (S5).
// A failure stops at its step, a finish_failed naming the step's path.
func finishDecision(fsy fsys, p *Paths, fd *found, pl *plan, move mover, log *slog.Logger) *result {
	m := fd.marker.m
	r := &result{outcome: m.outcome()}
	step, path, err := decideRemaining(fsy, p, m, pl, move)
	if err == nil {
		step, path, err = stepFinish, p.Marker, removeMarker(fsy, p.Marker, stagedLocks(p))
	}
	if err != nil {
		if step != stepFinish && fd.kept != nil {
			// The kept record stands until S4 removes it.
			r.kept, r.keptBy = keptOf(fd.kept.m, fd), fd.kept.m
		}
		r.outcome.Blocked, r.step = failedAt(path, err), step
		return r
	}
	log.Warn("snapshot: finished a committed operation", "op", m.Op, "id", m.ID, "parts", m.Parts)
	return r
}

// decideRemaining makes each kept file's revert or keep that pl needs,
// then S3 and S4, answering the step and the path a failure names. A
// reverted file's handle is opened when it is closed.
func decideRemaining(fsy fsys, p *Paths, m *marker, pl *plan, move mover) (step, path string, err error) {
	for i := range m.Files {
		mf := &m.Files[i]
		switch {
		case m.Op == opKeep && pl.needs[mf.Part] == needDecision:
			if err := decideFile(fsy, opKeep, mf); err != nil {
				return stepRemove, mf.PreImport, err
			}
		case m.Op == opRevert:
			var rename func() error
			if pl.needs[mf.Part] == needDecision {
				rename = func() error { return decideFile(fsy, opRevert, mf) }
			}
			if err := move(mf.Part, rename); err != nil {
				return stepSwap, mf.Live, err
			}
		}
	}
	return settleDecision(fsy, p, m.Files)
}

// stagedLocks are every part's staged lock.
func stagedLocks(p *Paths) []string {
	locks := make([]string, 0, len(partOrder))
	for _, part := range partOrder {
		locks = append(locks, lockName(stagedName(p.live(part))))
	}
	return locks
}

// rollForward makes each file's remaining renames, opening a file's
// closed handle when it has none left, then S3 and S4, unless the kept
// record is written; it answers the step and the path a failure names.
func rollForward(fsy fsys, p *Paths, fd *found, pl *plan, move mover) (step, path string, err error) {
	if pl.kind != planFinish {
		return "", "", nil
	}
	m := fd.marker.m
	lives := make([]string, 0, len(m.Files))
	for i := range m.Files {
		mf := &m.Files[i]
		lives = append(lives, mf.Live)
		var rename func() error
		if n := pl.needs[mf.Part]; n != needNone {
			rename = func() error { return renameIn(fsy, mf, n == needBoth) }
		}
		if err := move(mf.Part, rename); err != nil {
			return stepSwap, mf.Live, fmt.Errorf("snapshot: rename the %s file: %w", mf.Part, err)
		}
	}
	if dir, err := syncDirs(fsy, lives); err != nil {
		return stepSync, dir, err
	}
	if err := writeKept(context.Background(), fsy, p.Kept, fd.marker.raw); err != nil {
		return stepKeep, p.Kept, err
	}
	return "", "", nil
}

// keptOf is the kept generation m's record names, Missing each part whose
// .pre-import fd did not find.
func keptOf(m *marker, fd *found) *Kept {
	k := m.kept()
	for _, mf := range m.Files {
		if !mf.LiveAbsent && !fd.files[mf.Part].pre {
			k.Missing = append(k.Missing, mf.Part)
		}
	}
	return k
}
