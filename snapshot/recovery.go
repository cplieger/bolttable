package snapshot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/cplieger/bolttable"
)

// codeNotFound answers a restore from an upgrade copy that is not there.
const codeNotFound = "not_found"

// copyDirPrefix names a restore's private directory in the spool
// directory, holding its copy of an upgrade copy, which newSnapshot removes
// when a crash left one.
const copyDirPrefix = "snapshot-copy-"

// restoreRequest is a restore of one part: the part of a spooled archive,
// or with fromCopy the part's upgrade copy.
type restoreRequest struct {
	archive io.ReadSeeker
	part    string
	size    int64
	// fromCopy stages the part's upgrade copy, <live>.v<version>, in place
	// of an archive's entry.
	fromCopy bool
	dryRun   bool
	confirm  bool
}

// restore replaces one part's file by its part of an archive or by its
// upgrade copy, through the import's steps; the replaced file, often one
// that could not open, becomes the kept generation. A part with no
// upgrade copy, the data part's case, answers not_found.
func (s *Snapshot) restore(ctx context.Context, req *restoreRequest) (*importAnswer, error) {
	if _, err := swapOrder([]string{req.part}); err != nil {
		return nil, err
	}
	return s.replace(ctx, kindRestore, req.dryRun, req.confirm, func(ctx context.Context) (*replacement, error) {
		if req.fromCopy {
			return s.copyReplacement(ctx, req.part)
		}
		return s.archiveReplacement(ctx, req.archive, req.size, []string{req.part})
	})
}

// reset replaces part's file by a new one: the empty file bolttable.Open
// makes, written by the part's reset (the settings store's defaults) where
// it has one, then the import's steps from the commit point.
func (s *Snapshot) reset(ctx context.Context, part string) (*importAnswer, error) {
	if _, err := swapOrder([]string{part}); err != nil {
		return nil, err
	}
	return s.replace(ctx, kindReset, false, false, func(context.Context) (*replacement, error) {
		return &replacement{parts: []string{part}, reset: true, write: func(context.Context, io.Writer, string) error { return nil }}, nil
	})
}

// upgradeCopyPath is where part's upgrade copy for this build's version
// is, "" for the data part, which has none.
func (s *Snapshot) upgradeCopyPath(part string) string {
	if part == partData {
		return ""
	}
	return s.c.paths.live(part) + ".v" + strconv.Itoa(s.c.part(part).version)
}

// copyReplacement stages part from its upgrade copy: a Backup of the copy
// opened read-only into a private directory of the spool, copied to the
// staged file. An absent copy answers not_found.
func (s *Snapshot) copyReplacement(ctx context.Context, part string) (*replacement, error) {
	path := s.upgradeCopyPath(part)
	if path == "" {
		return nil, notFound(part, "the "+part+" file has no upgrade copy")
	}
	switch _, err := s.c.fs.lstat(path); {
	case errors.Is(err, fs.ErrNotExist):
		return nil, notFound(part, filepath.Base(path)+" is not there")
	case err != nil:
		return nil, fmt.Errorf("snapshot: read the upgrade copy: %w", err)
	}
	dir, err := os.MkdirTemp(s.c.spoolDir, copyDirPrefix+"*")
	if err != nil {
		return nil, fmt.Errorf("snapshot: restore from the upgrade copy: %w", err)
	}
	done := func() { s.removeSpoolDir(dir) }
	spooled := filepath.Join(dir, entryName(part))
	if err := backupCopy(ctx, part, path, s.c.part(part).schema, spooled); err != nil {
		done()
		return nil, err
	}
	return &replacement{parts: []string{part}, done: done, write: func(ctx context.Context, w io.Writer, _ string) error {
		return copyFile(ctx, w, spooled)
	}}, nil
}

// backupCopy writes a consistent copy of part's upgrade copy at path to
// dst. A copy whose bytes are not a file this build opens is
// snapshot_invalid.
func backupCopy(ctx context.Context, part, path string, schema *bolttable.Schema, dst string) error {
	db, err := bolttable.OpenReadOnly(path, schema, bolttable.ReadOptions{})
	if err != nil {
		if class, ok := unopenable(err); ok {
			return invalidRefusal(part, filepath.Base(path)+" does not open: "+class)
		}
		return fmt.Errorf("snapshot: open the upgrade copy: %w", err)
	}
	err = db.Backup(ctx, dst)
	if cerr := db.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("snapshot: copy the upgrade copy: %w", err)
	}
	return nil
}

// copyFile writes the file at path to w.
func copyFile(ctx context.Context, w io.Writer, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("snapshot: read the upgrade copy: %w", err)
	}
	defer func() { _ = f.Close() }()
	if _, err := io.Copy(w, ctxReader{ctx: ctx, r: f}); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("snapshot: stage the upgrade copy: %w", err)
	}
	return nil
}

// notFound is not_found for part.
func notFound(part, why string) *refusal {
	return &refusal{Code: codeNotFound, Fields: []fieldError{{Path: part, Code: fieldMissing, Message: why}}}
}

// Backup is a backup the app keeps, as recovery.status names the newest.
type Backup struct {
	// At is when the backup was made.
	At time.Time
	// Name is the backup's name as the app lists it; recovery.status answers
	// its base name, never a path.
	Name string
}

// recoveryStatus is what recovery.status answers.
type recoveryStatus struct {
	// backup is the newest backup the app keeps, nil for none.
	backup *Backup
	// kept is the kept generation, nil for none.
	kept    *Kept
	parts   []partStatus
	outcome Outcome
}

// partStatus is one part's file as recovery.status names it.
type partStatus struct {
	// size is the file's size and free the free bytes of its directory,
	// each nil when not read: only a file that cannot open has them.
	size *int64
	free *uint64
	// upgradeCopy is the part's upgrade copy for this build, nil for none.
	upgradeCopy *upgradeCopy
	part        string
	// class is why the file cannot open, bolttable.OpenFailure's class; ""
	// while it opens.
	class string
}

// upgradeCopy is an upgrade copy present beside its live file.
type upgradeCopy struct {
	at   time.Time
	name string
}

// status answers each part's file by its outage class, never its error,
// the newest backup, this start's Outcome and the kept generation. A
// failing newestBackup is logged and reads as none.
func (s *Snapshot) status(ctx context.Context) *recoveryStatus {
	st := &recoveryStatus{outcome: s.c.files.Outcome()}
	if k, ok := s.c.files.Kept(); ok {
		st.kept = &k
	}
	if s.c.newestBackup != nil {
		switch b, ok, err := s.c.newestBackup(ctx); {
		case err != nil:
			s.c.logger.Warn("snapshot: read the newest backup", "err", err)
		case ok:
			b.Name = filepath.Base(b.Name)
			st.backup = &b
		}
	}
	for _, part := range partOrder {
		st.parts = append(st.parts, s.partStatus(part))
	}
	return st
}

// partStatus is part's file as recovery.status names it.
func (s *Snapshot) partStatus(part string) partStatus {
	ps := partStatus{part: part}
	live := s.c.paths.live(part)
	if l := s.c.part(part).live; l != nil {
		ps.class, _ = bolttable.OpenFailure(l.Err())
	}
	if ps.class != "" {
		if fi, err := s.c.fs.lstat(live); err == nil {
			size := fi.Size()
			ps.size = &size
		}
		if free, err := diskFree(filepath.Dir(live)); err == nil {
			ps.free = &free
		}
	}
	if path := s.upgradeCopyPath(part); path != "" {
		if fi, err := s.c.fs.lstat(path); err == nil && fi.Mode().IsRegular() {
			ps.upgradeCopy = &upgradeCopy{name: filepath.Base(path), at: fi.ModTime().UTC()}
		}
	}
	return ps
}

// diskFree answers the bytes free to an unprivileged writer in dir's file
// system.
var diskFree = statfsFree
