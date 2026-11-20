package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"slices"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/internal/wirestand"
)

// The steps a committed operation can fail at, which snapshot_unfinished
// names.
const (
	stepCommit = "commit"
	stepQuiet  = "quiet"
	stepSwap   = "swap"
	stepSync   = "sync"
	stepKeep   = "keep"
	stepFinish = "finish"
	// stepRemove deletes a kept file, a kept file's lock, a staged file or a
	// stranded temporary.
	stepRemove = "remove"
	// stepRead reads the records and the files a finish starts from.
	stepRead = "read"
)

// importRequest is an import of a spooled archive's parts.
type importRequest struct {
	archive io.ReadSeeker
	parts   []string
	size    int64
	// dryRun stages and checks the parts and answers, changing nothing.
	dryRun bool
	// confirm runs an import whose checks answered warnings.
	confirm bool
}

// importAnswer is what an import replaced, or a dry run would.
type importAnswer struct {
	// reset is Outcome.Reset: the namespaces each staged file's open reset.
	reset    map[string][]string
	parts    []string
	warnings []fieldError
}

// operation is one replace in flight: what it quieted and what it
// committed.
type operation struct {
	s *Snapshot
	// resumeExports ends the hold on exports the swap took.
	resumeExports func()
	m             maintenance
	record        []byte
	marker        marker
	// held is true once the operation committed and could not finish, so
	// its maintenance stays held for resolve.
	held bool
}

// replacement is how one replace stages and checks its chosen parts.
type replacement struct {
	// write writes part's staged bytes to w, which stage syncs and closes.
	write func(ctx context.Context, w io.Writer, part string) error
	// done releases what preparing the replacement took; nil for nothing.
	done func()
	// parts are the chosen parts in swap order.
	parts []string
	// reset checks each staged file by its part's reset in place of its
	// validate.
	reset bool
}

// importArchive is the live import, the README's steps of "Replacing a
// file". A refusal
// before the commit point is a *refusal and changes no live file; a
// failure after it is snapshot_unfinished, leaving a live finish_failed
// with maintenance held. Past the commit point the request's cancellation
// is ignored.
func (s *Snapshot) importArchive(ctx context.Context, req *importRequest) (*importAnswer, error) {
	return s.replace(ctx, kindImport, req.dryRun, req.confirm, func(ctx context.Context) (*replacement, error) {
		return s.archiveReplacement(ctx, req.archive, req.size, req.parts)
	})
}

// archiveReplacement verifies the archive (step 2) and stages each chosen
// part from its entry.
func (s *Snapshot) archiveReplacement(ctx context.Context, archive io.ReadSeeker, size int64, parts []string) (*replacement, error) {
	v, err := s.readArchive(ctx, archive, size, parts)
	if err != nil {
		return nil, err
	}
	return &replacement{parts: v.parts, write: func(ctx context.Context, w io.Writer, part string) error {
		return copyStaged(ctx, w, archive, part, v)
	}}, nil
}

// replace runs one replace of kind, the import's steps for every source:
// admit, prepare (an archive's verify), QuietWrites unless dryRun, stage
// and check, then the commit point and the swaps.
func (s *Snapshot) replace(ctx context.Context, kind string, dryRun, confirm bool, prepare func(context.Context) (*replacement, error)) (*importAnswer, error) {
	if !s.op.TryLock() {
		return nil, &refusal{Code: codeBusy, Retry: busyRetry}
	}
	defer s.op.Unlock()
	if err := s.admit(); err != nil {
		return nil, err
	}
	rep, err := prepare(ctx)
	if err != nil {
		return nil, err
	}
	if rep.done != nil {
		defer rep.done()
	}
	op := &operation{s: s}
	defer func() {
		if !op.held {
			op.m.leave(quietWrites)
		}
	}()
	if !dryRun {
		if qerr := op.m.enter(ctx, s.c.quiet, quietWrites); qerr != nil {
			return nil, qerr
		}
	}
	files, warnings, err := op.stage(ctx, rep)
	if err != nil {
		return nil, err
	}
	ans := &importAnswer{parts: rep.parts, warnings: warnings, reset: resetsOf(files)}
	switch {
	case dryRun:
		op.discard(files)
		return ans, nil
	case len(warnings) > 0 && !confirm:
		op.discard(files)
		return nil, &refusal{Code: codeConfirmRequired, Fields: warnings}
	}
	op.marker = marker{
		Format: markerFormat, Op: opImport, Kind: kind, ID: newOpID(),
		Started: s.c.now().UTC(), Parts: rep.parts, Files: files,
	}
	if err := op.commit(ctx, func() { op.discard(files) }); err != nil {
		return nil, err
	}
	if err := op.finish(context.WithoutCancel(ctx)); err != nil {
		return nil, err
	}
	return ans, nil
}

// admit refuses an operation while a blocked state or a kept generation
// stands.
func (s *Snapshot) admit() error {
	if b := s.c.files.Outcome().Blocked; b != nil {
		return s.blockedRefusal(b)
	}
	if k, ok := s.c.files.Kept(); ok {
		return &refusal{Code: codeKept, Detail: map[string]any{"started": k.Started, "parts": k.Parts}}
	}
	return nil
}

// stage writes each chosen part's staged file, makes the staged entries
// durable (S1), then checks each staged file. A failure deletes what it
// staged.
func (op *operation) stage(ctx context.Context, rep *replacement) ([]markerFile, []fieldError, error) {
	files := make([]markerFile, 0, len(rep.parts))
	err := func() error {
		for _, part := range rep.parts {
			if err := op.stagePart(ctx, rep, part, &files); err != nil {
				return err
			}
		}
		_, err := syncDirs(op.s.c.fs, stagedPaths(files))
		return err
	}()
	var warnings []fieldError
	if err == nil {
		warnings, err = op.validate(ctx, files, rep.reset)
	}
	if err != nil {
		op.discard(files)
		return nil, nil, err
	}
	return files, warnings, nil
}

// stagePart writes part's staged file, appending it to files once it is
// created, so a failure's discard deletes it.
func (op *operation) stagePart(ctx context.Context, rep *replacement, part string, files *[]markerFile) error {
	live := op.s.c.paths.live(part)
	f := markerFile{Part: part, Live: live, Staged: stagedName(live), PreImport: preImportName(live)}
	switch _, err := op.s.c.fs.lstat(live); {
	case errors.Is(err, fs.ErrNotExist):
		f.LiveAbsent = true
	case err != nil:
		return fmt.Errorf("snapshot: stage the %s file: %w", part, err)
	}
	if err := op.removeStale(f.Staged); err != nil {
		return fmt.Errorf("snapshot: stage the %s file: %w", part, err)
	}
	w, err := op.s.c.fs.create(f.Staged)
	if err != nil {
		return fmt.Errorf("snapshot: stage the %s file: %w", part, err)
	}
	*files = append(*files, f)
	return writeStaged(ctx, w, part, rep.write)
}

// removeStale deletes a staged file and its lock that no marker names,
// which a discard that failed or a resolve left, making the deletion
// durable: the admitted operation holds the operation lock with no marker
// and no blocked state, so nothing committed names them.
func (op *operation) removeStale(staged string) error {
	fsy := op.s.c.fs
	var removed bool
	for _, path := range []string{staged, lockName(staged)} {
		present, err := exists(fsy, path)
		if err != nil {
			return err
		}
		if !present {
			continue
		}
		if err := fsy.remove(path); err != nil {
			return err
		}
		removed = true
	}
	if !removed {
		return nil
	}
	op.s.c.logger.Warn("snapshot: deleted a staged file no commit names", "path", staged)
	return fsy.syncDir(filepath.Dir(staged))
}

// writeStaged writes part's staged bytes to w through write, syncs w and
// closes it.
func writeStaged(ctx context.Context, w syncWriter, part string, write func(context.Context, io.Writer, string) error) error {
	err := write(ctx, w, part)
	if err == nil {
		err = w.Sync()
	}
	if cerr := w.Close(); err == nil && cerr != nil {
		err = fmt.Errorf("snapshot: stage the %s file: %w", part, cerr)
	}
	return err
}

// copyStaged writes part's span of archive to w, refusing bytes whose
// SHA-256 is not the manifest's, which writeStaged checks before it syncs
// w.
func copyStaged(ctx context.Context, w io.Writer, archive io.ReadSeeker, part string, v *verified) error {
	sp := v.spans[part]
	if _, err := archive.Seek(sp.offset, io.SeekStart); err != nil {
		return fmt.Errorf("snapshot: read the archive: %w", err)
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(w, h), io.LimitReader(ctxReader{ctx: ctx, r: archive}, sp.size))
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case err != nil:
		return fmt.Errorf("snapshot: stage the %s file: %w", part, err)
	case n != sp.size:
		return invalidRefusal(part, fmt.Sprintf("%s ends after %d of its %d bytes", entryName(part), n, sp.size))
	case hex.EncodeToString(h.Sum(nil)) != v.manifest.Parts[part].SHA256:
		return invalidRefusal(part, "its staged bytes do not match the manifest's sha256")
	}
	return nil
}

// validate opens each staged file under its own lock, recording in its
// marker file the namespaces the open reset, and runs its part's check,
// answering every part's warnings; with reset it runs the part's
// reset instead, a nil one leaving the file as Open made it. bbolt syncs
// what a check commits.
func (op *operation) validate(ctx context.Context, files []markerFile, reset bool) ([]fieldError, error) {
	var warnings []fieldError
	for i := range files {
		f := &files[i]
		pf := op.s.c.part(f.Part)
		db, err := bolttable.Open(f.Staged, pf.schema, pf.stagedOptions())
		if err != nil {
			return nil, openRefusal(f.Part, err)
		}
		for _, n := range db.OpenReport().Reset {
			f.Reset = append(f.Reset, n.Name)
		}
		var w []fieldError
		switch {
		case reset && pf.reset != nil:
			err = pf.reset(ctx, db)
		case !reset && pf.validate != nil:
			w, err = pf.validate(ctx, db)
		}
		if cerr := db.Close(); err == nil && cerr != nil {
			err = cerr
		}
		if err != nil {
			return nil, checkRefusal(f.Part, err)
		}
		warnings = append(warnings, w...)
	}
	return warnings, nil
}

// stagedOptions opens a staged file as the part's live file would open: its
// Inspect refuses what the swapped handle would refuse, and a format change
// the part's reset policy allows is reset inside the staged file, before
// the commit point, with no copy kept and nothing forced.
func (pf *file) stagedOptions() bolttable.Options {
	checks := pf.openChecks()
	return bolttable.Options{Inspect: checks.Inspect, Reset: bolttable.ResetPolicy{Allow: checks.Reset.Allow}}
}

// openChecks are the part's open checks: its handle's, else its own.
func (pf *file) openChecks() bolttable.Options {
	if pf.live != nil {
		return pf.live.OpenChecks()
	}
	return bolttable.Options{Reset: pf.resetPolicy, Inspect: pf.inspect}
}

// openRefusal is a staged file that does not open: snapshot_invalid when
// its bytes are not a file this build opens, else the error itself.
func openRefusal(part string, err error) error {
	if class, ok := unopenable(err); ok {
		return invalidRefusal(part, fmt.Sprintf("%s does not open: %s", entryName(part), class))
	}
	return fmt.Errorf("snapshot: open the staged %s file: %w", part, err)
}

// unopenable answers an open's class when it says the bytes are not a
// file this build opens: damaged, format or newer.
func unopenable(err error) (string, bool) {
	switch class, _ := bolttable.OpenFailure(err); class {
	case "damaged", "format", "newer":
		return class, true
	}
	return "", false
}

// checkRefusal is a part check's error as the import's answer: one
// wrapping ErrKeyMismatch is snapshot_key_mismatch at the part, a check's
// refusal keeps its code and fields, a part-level one (snapshot_invalid,
// snapshot_schema_mismatch) naming the part, since a store names its own
// path there; any other error is the check's failure.
func checkRefusal(part string, err error) error {
	if errors.Is(err, ErrKeyMismatch) {
		return &refusal{Code: codeKeyMismatch, Fields: []fieldError{{Path: part, Code: "mismatch", Message: entryName(part) + " was made under another key file"}}}
	}
	e, ok := errors.AsType[*wirestand.Error](err)
	if !ok {
		return fmt.Errorf("snapshot: check the staged %s file: %w", part, err)
	}
	fields := slices.Clone(e.Fields)
	if e.Code == codeInvalid || e.Code == codeSchemaMismatch {
		for i := range fields {
			fields[i].Path = part
		}
	}
	return &refusal{Code: e.Code, Fields: fields}
}

// discard deletes every staged file and its lock and makes the deletions
// durable. A failure is logged: the next start deletes staging no marker
// names.
func (op *operation) discard(files []markerFile) {
	errs := make([]error, 0, 2*len(files)+1)
	for _, f := range files {
		errs = append(errs, removeIfPresent(op.s.c.fs, f.Staged), removeIfPresent(op.s.c.fs, lockName(f.Staged)))
	}
	_, err := syncDirs(op.s.c.fs, stagedPaths(files))
	errs = append(errs, err)
	if err := errors.Join(errs...); err != nil {
		op.s.c.logger.Warn("snapshot: delete the staged files", "err", err)
	}
}

// removeIfPresent removes path, answering nil when it is gone already.
func removeIfPresent(fsy fsys, path string) error {
	if err := fsy.remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// stagedPaths are files' staged paths.
func stagedPaths(files []markerFile) []string {
	paths := make([]string, 0, len(files))
	for _, f := range files {
		paths = append(paths, f.Staged)
	}
	return paths
}

// syncDirs syncs the directory of each of paths once, in order,
// answering the directory that failed.
func syncDirs(fsy fsys, paths []string) (string, error) {
	var done []string
	for _, p := range paths {
		dir := filepath.Dir(p)
		if slices.Contains(done, dir) {
			continue
		}
		done = append(done, dir)
		if err := fsy.syncDir(dir); err != nil {
			return dir, fmt.Errorf("snapshot: sync %s: %w", dir, err)
		}
	}
	return "", nil
}

// commit writes the marker and makes it durable (S2). When either fails
// the marker is removed and made durably absent and backout runs, so
// nothing committed; when that fails too the commit is in doubt and the
// operation is unfinished.
func (op *operation) commit(ctx context.Context, backout func()) error {
	path := op.s.c.paths.Marker
	record, err := json.Marshal(&op.marker)
	if err != nil {
		backout()
		return fmt.Errorf("snapshot: encode the marker: %w", err)
	}
	op.record = record
	err = op.s.c.fs.writeAtomic(ctx, path, record)
	if err == nil {
		err = op.s.c.fs.syncDir(filepath.Dir(path))
	}
	if err == nil {
		return nil
	}
	err = fmt.Errorf("snapshot: write the marker: %w", err)
	if berr := errors.Join(removeIfPresent(op.s.c.fs, path), op.s.c.fs.syncDir(filepath.Dir(path))); berr != nil {
		return op.fail(stepCommit, []string{path}, errors.Join(err, berr))
	}
	backout()
	return err
}

// finish rolls the committed operation forward: QuietAll and the exports'
// hold (bounded by quietAllWait), each file's swap, the renamed entries'
// directories (S3), the kept record (S4), the marker and staged locks
// removed (S5), then resume.
func (op *operation) finish(ctx context.Context) error {
	s := op.s
	if err := op.quietAll(ctx); err != nil {
		return op.fail(stepQuiet, []string{s.c.paths.Marker}, err)
	}
	for i := range op.marker.Files {
		f := &op.marker.Files[i]
		if err := s.swapFile(ctx, f); err != nil {
			return op.fail(stepSwap, []string{f.Live}, err)
		}
	}
	if step, path, err := op.settle(ctx); err != nil {
		return op.fail(step, []string{path}, err)
	}
	op.resume(ctx)
	return nil
}

// quietAll holds every request and every export for the swap, the two
// waits bounded together by quietAllWait. Run again after a failure, as
// resolve does, it enters only the quiescers not yet entered.
func (op *operation) quietAll(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, quietAllWait)
	defer cancel()
	if err := op.m.enter(ctx, op.s.c.quiet, quietAll); err != nil {
		return err
	}
	if op.resumeExports != nil {
		op.resumeExports()
	}
	var err error
	op.resumeExports, err = op.s.exports.hold(ctx)
	return err
}

// resume ends quietAll and the exports' hold, then runs afterImport
// before the deferred end of quietWrites admits a write.
func (op *operation) resume(ctx context.Context) {
	op.m.leave(quietAll)
	op.resumeExports()
	if op.s.c.afterImport != nil {
		op.s.c.afterImport(ctx, op.marker.outcome())
	}
}

// settle makes the renames durable (S3), writes the kept record (S4) and
// removes the staged locks and the marker (S5), answering the failed
// step and the path it names.
func (op *operation) settle(ctx context.Context) (step, path string, err error) {
	s := op.s
	lives := make([]string, 0, len(op.marker.Files))
	for _, f := range op.marker.Files {
		lives = append(lives, f.Live)
	}
	if dir, err := syncDirs(op.s.c.fs, lives); err != nil {
		return stepSync, dir, err
	}
	if err := writeKept(ctx, s.c.fs, s.c.paths.Kept, op.record); err != nil {
		return stepKeep, s.c.paths.Kept, err
	}
	s.c.files.setKept(&op.marker, op.marker.kept())
	locks := make([]string, 0, len(op.marker.Files))
	for _, f := range op.marker.Files {
		locks = append(locks, lockName(f.Staged))
	}
	if err := removeMarker(s.c.fs, s.c.paths.Marker, locks); err != nil {
		return stepFinish, s.c.paths.Marker, err
	}
	return "", "", nil
}

// writeKept writes the kept record and makes it durable (S4).
func writeKept(ctx context.Context, fsy fsys, path string, record []byte) error {
	if err := fsy.writeAtomic(ctx, path, record); err != nil {
		return fmt.Errorf("snapshot: write the kept record: %w", err)
	}
	if err := fsy.syncDir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("snapshot: sync %s: %w", filepath.Dir(path), err)
	}
	return nil
}

// removeMarker removes the staged locks, then the marker, each removal
// made durable (S5).
func removeMarker(fsy fsys, marker string, locks []string) error {
	for _, lock := range locks {
		if err := removeIfPresent(fsy, lock); err != nil {
			return fmt.Errorf("snapshot: remove a staged lock: %w", err)
		}
	}
	// The locks' removals are durable before the marker's, or a start after
	// a power loss could find a staged lock with no marker and report a
	// finished import as discarded.
	if _, err := syncDirs(fsy, locks); err != nil {
		return err
	}
	if err := fsy.remove(marker); err != nil {
		return fmt.Errorf("snapshot: remove the marker: %w", err)
	}
	if err := fsy.syncDir(filepath.Dir(marker)); err != nil {
		return fmt.Errorf("snapshot: sync %s: %w", filepath.Dir(marker), err)
	}
	return nil
}

// fail leaves the committed operation unfinished at step: a live
// finish_failed naming paths, maintenance held for resolve, and
// snapshot_unfinished as the answer.
func (op *operation) fail(step string, paths []string, err error) error {
	op.held = true
	op.s.held = op
	b := &Blocked{State: stateFinishFailed, Paths: paths, Err: fmt.Errorf("snapshot: %s step: %w", step, err), Live: true}
	op.s.c.files.setOutcome(&Outcome{
		Op: op.marker.Op, Committed: true, Started: op.marker.Started, Parts: slices.Clone(op.marker.Parts), Blocked: b,
	})
	op.s.c.logger.Error("snapshot: an operation committed and did not finish", "op", op.marker.Op, "id", op.marker.ID, "step", step, "paths", paths, "err", err)
	return &refusal{Code: codeUnfinished, Detail: map[string]any{"step": step}}
}
