package snapshot

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
)

// stepRemove is the step a keep deletes a kept file or a kept file's lock
// at, which snapshot_unfinished names.
const stepRemove = "remove"

// revert puts the kept generation's files back over the live ones and
// answers the parts it put back: maintenance, its own marker (S2), then on
// a detached context under the import's bounds each kept file's swap
// renaming its .pre-import over the live path, their directories (S3),
// the kept record removed (S4), the marker removed (S5), and resume with
// afterImport. A file the import found absent stays as imported.
func (s *Snapshot) revert(ctx context.Context) ([]string, error) {
	return s.decide(ctx, opRevert)
}

// keep deletes the kept generation's files and answers the parts whose
// files it deleted: its own marker (S2), then on a detached context each
// .pre-import and its lock deleted, their directories (S3), the kept
// record removed (S4) and the marker removed (S5). It touches no live
// file, so it takes no maintenance.
func (s *Snapshot) keep(ctx context.Context) ([]string, error) {
	return s.decide(ctx, opKeep)
}

// keptNeedsPerson reports whether the kept generation holds the accounts
// file, whose keep or revert only a person confirms.
func (s *Snapshot) keptNeedsPerson() bool {
	k, ok := s.c.files.Kept()
	return ok && slices.Contains(k.Parts, partAccounts)
}

// decide is a revert or a keep, op, of the kept generation. A refusal or a
// failure before its marker is durable changes nothing; a failure after it
// is snapshot_unfinished, leaving a live finish_failed.
func (s *Snapshot) decide(ctx context.Context, op string) ([]string, error) {
	if !s.op.TryLock() {
		return nil, &refusal{Code: codeBusy, Retry: busyRetry}
	}
	defer s.op.Unlock()
	kept, err := s.admitDecision(op)
	if err != nil {
		return nil, err
	}
	files := setAside(kept)
	parts := make([]string, 0, len(files))
	for _, f := range files {
		parts = append(parts, f.Part)
	}
	if len(files) == 0 {
		// With nothing set aside the record is the whole generation, and its
		// removal is one durable step.
		if err := removeKept(s.c.fs, s.c.paths.Kept); err != nil {
			return nil, err
		}
		s.c.files.setKept(nil, nil)
		return parts, nil
	}
	o := &operation{s: s}
	defer func() {
		if !o.held {
			o.m.leave(quietWrites)
		}
	}()
	if op == opRevert {
		if err := o.m.enter(ctx, s.c.quiet, quietWrites); err != nil {
			return nil, err
		}
	}
	o.marker = marker{
		Format: markerFormat, Op: op, Kind: kept.Kind, ID: newOpID(), Kept: kept.ID,
		Started: s.c.now().UTC(), Parts: parts, Files: files,
	}
	if err := o.commit(ctx, func() {}); err != nil {
		return nil, err
	}
	if err := o.decideFiles(context.WithoutCancel(ctx)); err != nil {
		return nil, err
	}
	return parts, nil
}

// admitDecision answers the record of the kept generation op decides,
// refusing while a blocked state stands, with nothing kept, and a revert
// while a kept file it would put back is gone.
func (s *Snapshot) admitDecision(op string) (*marker, error) {
	if b := s.c.files.Outcome().Blocked; b != nil {
		return nil, s.blockedRefusal(b)
	}
	kept, ok := s.c.files.keptRecord()
	if !ok {
		return nil, &refusal{Code: codeNotKept}
	}
	if op != opRevert {
		return kept, nil
	}
	var fields []fieldError
	var missing []string
	for _, f := range setAside(kept) {
		switch _, err := s.c.fs.lstat(f.PreImport); {
		case errors.Is(err, fs.ErrNotExist):
			fields = append(fields, fieldError{Path: f.Part, Code: fieldMissing, Message: f.PreImport + " is gone"})
			missing = append(missing, f.PreImport)
		case err != nil:
			return nil, fmt.Errorf("snapshot: read %s: %w", f.PreImport, err)
		}
	}
	if len(missing) > 0 {
		return nil, &refusal{Code: codeKeptMissing, Fields: fields, Detail: map[string]any{"missing": missing}}
	}
	return kept, nil
}

// setAside is each file m set aside as its .pre-import, in m's order.
func setAside(m *marker) []markerFile {
	files := []markerFile{}
	for _, f := range m.Files {
		if !f.LiveAbsent {
			files = append(files, f)
		}
	}
	return files
}

// decideFiles rolls the committed decision forward: a revert's swaps under
// quietAll, a keep's deletions, then S3 and S4 (settleDecision), the
// marker removed (S5), and a revert's resume.
func (o *operation) decideFiles(ctx context.Context) error {
	s, m := o.s, &o.marker
	revert := m.Op == opRevert
	if revert {
		if err := o.quietAll(ctx); err != nil {
			return o.fail(stepQuiet, []string{s.c.paths.Marker}, err)
		}
	}
	for i := range m.Files {
		f := &m.Files[i]
		if !revert {
			if err := decideFile(s.c.fs, opKeep, f); err != nil {
				return o.fail(stepRemove, []string{f.PreImport}, err)
			}
			continue
		}
		if err := s.swapPart(ctx, f.Part, func() error { return decideFile(s.c.fs, opRevert, f) }); err != nil {
			return o.fail(stepSwap, []string{f.Live}, err)
		}
	}
	if step, path, err := settleDecision(s.c.fs, &s.c.paths, m.Files); err != nil {
		return o.fail(step, []string{path}, err)
	}
	s.c.files.setKept(nil, nil)
	if err := removeMarker(s.c.fs, s.c.paths.Marker, nil); err != nil {
		return o.fail(stepFinish, []string{s.c.paths.Marker}, err)
	}
	if revert {
		o.resume(ctx)
	}
	return nil
}

// decideFile puts f's kept file back over its live file for a revert, or
// deletes it for a keep.
func decideFile(fsy fsys, op string, f *markerFile) error {
	if op == opRevert {
		if err := fsy.rename(f.PreImport, f.Live); err != nil {
			return fmt.Errorf("snapshot: put back the %s file: %w", f.Part, err)
		}
		return nil
	}
	if err := removeIfPresent(fsy, f.PreImport); err != nil {
		return fmt.Errorf("snapshot: delete the kept %s file: %w", f.Part, err)
	}
	return nil
}

// settleDecision removes each decided file's kept lock and makes the
// decision durable in every directory it touched (S3), then removes the
// kept record (S4), answering the failed step and the path it names.
func settleDecision(fsy fsys, p *Paths, files []markerFile) (step, path string, err error) {
	lives := make([]string, 0, len(files))
	for _, f := range files {
		if err := removeIfPresent(fsy, lockName(f.PreImport)); err != nil {
			return stepRemove, lockName(f.PreImport), fmt.Errorf("snapshot: remove a kept file's lock: %w", err)
		}
		lives = append(lives, f.Live)
	}
	if dir, err := syncDirs(fsy, lives); err != nil {
		return stepSync, dir, err
	}
	if err := removeKept(fsy, p.Kept); err != nil {
		return stepKeep, p.Kept, err
	}
	return "", "", nil
}

// removeKept removes the kept record and makes its removal durable (S4).
func removeKept(fsy fsys, path string) error {
	if err := removeIfPresent(fsy, path); err != nil {
		return fmt.Errorf("snapshot: remove the kept record: %w", err)
	}
	if err := fsy.syncDir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("snapshot: sync %s: %w", filepath.Dir(path), err)
	}
	return nil
}
