package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/cplieger/bolttable"
)

// exportDirPrefix names an export's private directory in the spool
// directory, which newSnapshot removes when a crash left one.
const exportDirPrefix = "snapshot-export-"

// ustarMaxSize is the largest entry a USTAR header's eleven octal size
// digits hold; a larger part takes a PAX size record.
const ustarMaxSize = 1<<33 - 1

// backupLive copies a part's open file to path.
var backupLive = (*bolttable.Live).Backup

// Export writes an archive of parts ("data", "accounts" or "settings",
// each once) to w: manifest.json, MACed under the app's key, then each
// part's file as one consistent copy. Every part is copied and hashed and
// the manifest MACed before w gets its first byte, so a failure there
// writes nothing; an import's swap cancelling the export, or a failing w,
// after it leaves a truncated archive on w and answers the error. A part
// with no Live is opened under Files.Lock, copied and closed; its absent
// file wraps fs.ErrNotExist. A blocked start answers
// snapshot_blocked. An import's swap cancels a running export and refuses
// a new one as snapshot_busy until it ends.
func (s *Snapshot) Export(ctx context.Context, parts []string, w io.Writer) error {
	chosen, err := swapOrder(parts)
	if err != nil {
		return err
	}
	if b := s.c.files.Outcome().Blocked; b != nil {
		return s.blockedRefusal(b)
	}
	ctx, run, err := s.exports.start(ctx)
	if err != nil {
		return err
	}
	defer s.exports.end(run)
	dir, err := os.MkdirTemp(s.c.spoolDir, exportDirPrefix+"*")
	if err != nil {
		run.doneReading()
		return fmt.Errorf("snapshot: export: %w", err)
	}
	defer s.removeSpoolDir(dir)
	copies, entries, err := s.copyParts(ctx, chosen, dir)
	run.doneReading()
	if err != nil {
		return err
	}
	return s.writeExport(ctx, w, copies, entries)
}

// writeExport seals the manifest of entries and writes it and the copies
// to w.
func (s *Snapshot) writeExport(ctx context.Context, w io.Writer, copies []partCopy, entries map[string]partEntry) error {
	created := s.c.now().UTC().Truncate(time.Second)
	m := &manifest{
		Format: manifestFormat, App: s.c.app, AppVersion: s.c.appVersion, Created: created, Parts: entries,
	}
	if err := m.seal(s.c.keys); err != nil {
		return err
	}
	raw, err := m.marshal()
	if err != nil {
		return fmt.Errorf("snapshot: encode the manifest: %w", err)
	}
	return writeArchive(ctx, w, raw, created, copies)
}

// partCopy is one part's copy in an export's directory.
type partCopy struct {
	part, path string
	size       int64
}

// copyParts copies each chosen part into dir and hashes the copy,
// answering the copies in archive order and each part's manifest line.
func (s *Snapshot) copyParts(ctx context.Context, chosen []string, dir string) ([]partCopy, map[string]partEntry, error) {
	copies := make([]partCopy, 0, len(chosen))
	entries := make(map[string]partEntry, len(chosen))
	for _, part := range chosen {
		path := filepath.Join(dir, entryName(part))
		if err := s.copyPart(ctx, part, path); err != nil {
			return nil, nil, fmt.Errorf("snapshot: export the %s file: %w", part, err)
		}
		sum, size, err := hashFile(ctx, path)
		if err != nil {
			return nil, nil, fmt.Errorf("snapshot: export the %s file: %w", part, err)
		}
		copies = append(copies, partCopy{part: part, path: path, size: size})
		entries[part] = newPartEntry(part, s.c.part(part).version, s.c.accountsSchema, sum)
	}
	return copies, entries, nil
}

// copyPart backs part's file up to path through its Live, or, in a process
// that opens no handle, through one opened under the part's lock for the
// copy alone. An absent file is not opened, since the open would make it.
func (s *Snapshot) copyPart(ctx context.Context, part, path string) error {
	f := s.c.part(part)
	if f.live != nil {
		return backupLive(f.live, ctx, path)
	}
	livePath := s.c.paths.live(part)
	if _, err := os.Lstat(livePath); err != nil {
		return err
	}
	l, err := bolttable.NewLive(livePath, f.schema, bolttable.Options{Lock: s.c.files.Lock(part), Reset: f.resetPolicy, Inspect: f.inspect})
	if err != nil {
		return err
	}
	if err = l.Open(); err != nil {
		_ = l.Close()
		return err
	}
	err = backupLive(l, ctx, path)
	if cerr := l.Close(); err == nil {
		err = cerr
	}
	return err
}

// hashFile is the SHA-256 and size of the file at path.
func hashFile(ctx context.Context, path string) (sum []byte, size int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	n, err := io.Copy(h, ctxReader{ctx: ctx, r: f})
	if err != nil {
		return nil, 0, err
	}
	return h.Sum(nil), n, nil
}

// writeArchive writes manifest.json's raw bytes, then each copy, as one tar
// archive whose entries all carry mod.
func writeArchive(ctx context.Context, w io.Writer, raw []byte, mod time.Time, copies []partCopy) error {
	tw := tar.NewWriter(w)
	if err := writeEntry(tw, entryHeader(entryManifest, int64(len(raw)), mod), bytes.NewReader(raw)); err != nil {
		return err
	}
	for _, c := range copies {
		if err := writeCopy(ctx, tw, &c, mod); err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return fmt.Errorf("snapshot: write the archive: %w", err)
	}
	return nil
}

// writeCopy writes c's file as its part's entry.
func writeCopy(ctx context.Context, tw *tar.Writer, c *partCopy, mod time.Time) error {
	f, err := os.Open(c.path)
	if err != nil {
		return fmt.Errorf("snapshot: write the archive: %w", err)
	}
	defer func() { _ = f.Close() }()
	return writeEntry(tw, entryHeader(entryName(c.part), c.size, mod), ctxReader{ctx: ctx, r: f})
}

// writeEntry writes hdr and hdr.Size bytes of r.
func writeEntry(tw *tar.Writer, hdr *tar.Header, r io.Reader) error {
	if err := tw.WriteHeader(hdr); err != nil {
		return fmt.Errorf("snapshot: write the archive: %w", err)
	}
	if _, err := io.Copy(tw, r); err != nil {
		return fmt.Errorf("snapshot: write the archive: %w", err)
	}
	return nil
}

// entryHeader is the header of a regular entry the reader admits: USTAR,
// or PAX with a size record for a part USTAR cannot size.
func entryHeader(name string, size int64, mod time.Time) *tar.Header {
	format := tar.FormatUSTAR
	if size > ustarMaxSize {
		format = tar.FormatPAX
	}
	return &tar.Header{Typeflag: tar.TypeReg, Name: name, Size: size, Mode: 0o600, ModTime: mod, Format: format}
}

// removeSpoolDir removes an export's or a restore's directory, logging a
// failure, which the next start's sweep repeats.
func (s *Snapshot) removeSpoolDir(dir string) {
	if err := os.RemoveAll(dir); err != nil {
		s.c.logger.Warn("snapshot: remove a spool directory", "dir", dir, "err", err)
	}
}

// sweepSpool removes every export's and restore's directory a crash left
// in the spool directory, and nothing else there.
func (s *Snapshot) sweepSpool() {
	entries, err := os.ReadDir(s.c.spoolDir)
	if err != nil {
		s.c.logger.Warn("snapshot: read the spool directory", "dir", s.c.spoolDir, "err", err)
		return
	}
	for _, e := range entries {
		if e.IsDir() && (strings.HasPrefix(e.Name(), exportDirPrefix) || strings.HasPrefix(e.Name(), copyDirPrefix)) {
			s.removeSpoolDir(filepath.Join(s.c.spoolDir, e.Name()))
		}
	}
}

// exportRuns are the exports running, which an import's swap cancels.
type exportRuns struct {
	runs map[*exportRun]struct{}
	mu   sync.Mutex
	held bool
}

// exportRun is one running export.
type exportRun struct {
	cancel context.CancelFunc
	// reading is closed once the export reads no part's file.
	reading chan struct{}
	once    sync.Once
}

func (r *exportRun) doneReading() { r.once.Do(func() { close(r.reading) }) }

// start registers an export, answering its context, which hold cancels;
// while held it answers snapshot_busy.
func (e *exportRuns) start(ctx context.Context) (context.Context, *exportRun, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.held {
		return nil, nil, &refusal{Code: codeBusy, Retry: busyRetry}
	}
	ctx, cancel := context.WithCancel(ctx)
	r := &exportRun{cancel: cancel, reading: make(chan struct{})}
	if e.runs == nil {
		e.runs = map[*exportRun]struct{}{}
	}
	e.runs[r] = struct{}{}
	return ctx, r, nil
}

// end unregisters r.
func (e *exportRuns) end(r *exportRun) {
	r.doneReading()
	r.cancel()
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.runs, r)
}

// hold cancels every running export and refuses new ones until resume. It
// returns once each export reads no part's file, so a swap that follows
// never waits on a copy's read transaction, or with ctx's error when ctx
// ends first; resume is answered either way. An export already copied is
// cut short at its next write and answers its context's error.
func (e *exportRuns) hold(ctx context.Context) (resume func(), err error) {
	e.mu.Lock()
	e.held = true
	runs := make([]*exportRun, 0, len(e.runs))
	for r := range e.runs {
		runs = append(runs, r)
	}
	e.mu.Unlock()
	resume = func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.held = false
	}
	for _, r := range runs {
		r.cancel()
	}
	for _, r := range runs {
		select {
		case <-r.reading:
		case <-ctx.Done():
			return resume, fmt.Errorf("snapshot: wait for an export's copy: %w", ctx.Err())
		}
	}
	return resume, nil
}
