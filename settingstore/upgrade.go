package settingstore

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/cplieger/bolttable"
)

// backupFile writes the upgrade copy; a test seam.
var backupFile = backupDB

func backupDB(ctx context.Context, db *bolttable.DB, path string) error { return db.Backup(ctx, path) }

// upgradeRow runs the upgrade steps from r's schema to the build's over r's
// document and gives r this build's schema and sections, in memory. A
// missing step or a step's error wraps ErrFormat.
func (s *Store[D]) upgradeRow(r *row) error {
	doc := r.Document
	for v := *r.Schema; v < s.c.version; v++ {
		step := s.c.upgrades[v]
		if step == nil {
			return formatError("no upgrade from schema %d to %d", v, v+1)
		}
		next, err := step(doc)
		if err != nil {
			return fmt.Errorf("%w: upgrade from schema %d to %d: %w", bolttable.ErrFormat, v, v+1, err)
		}
		doc = next
	}
	version := s.c.version
	r.Schema, r.Document = &version, doc
	// A section's revision and changed time are kept; a section this schema
	// adds starts at 1, changed now.
	sections := make(map[string]uint64, len(s.c.sections))
	changed := make(map[string]time.Time, len(s.c.sections))
	now := time.Now().UTC()
	for _, name := range s.sectionNames() {
		sections[name] = max(r.Sections[name], 1)
		if at, ok := r.Changed[name]; ok {
			changed[name] = at
		} else {
			changed[name] = now
		}
	}
	r.Sections, r.Changed = sections, changed
	maps.DeleteFunc(r.Marks, func(path, _ string) bool { return !hasMember(s.shape, path) })
	return nil
}

// upgrade checks doc, upgraded from schema from, and writes the upgrade copy
// of the file as it stands. It answers the upgrade's audit entry and the
// copy's path; on an error nothing is written but a failed copy's leftover.
func (s *Store[D]) upgrade(ctx context.Context, db *bolttable.DB, r *row, doc *D, from int) (*Entry, string, error) {
	defaults := s.c.defaults()
	fes, err := s.validateIn(ctx, db, doc, &defaults)
	if err != nil {
		return nil, "", err
	}
	if len(fes) > 0 {
		return nil, "", formatError("the document upgraded from schema %d is refused: %s", from, describe(fes))
	}
	enc, err := json.Marshal(doc, storedJSON)
	if err != nil {
		return nil, "", fmt.Errorf("encode the upgraded document: %w", err)
	}
	if len(enc) > maxDocument {
		return nil, "", formatError("the document upgraded from schema %d is over 1 MiB encoded", from)
	}
	r.Document = enc
	copyPath, err := keepCopy(ctx, db, from)
	if err != nil {
		return nil, "", fmt.Errorf("the upgrade copy: %w", err)
	}
	return &Entry{At: time.Now().UTC(), Op: "upgrade", Revision: r.Revision, From: from, To: s.c.version}, copyPath, nil
}

// keepCopy writes the copy of db's file at schema from as <file>.v<from>,
// replacing an earlier one only once the new one is complete, and removes
// every copy at another schema.
func keepCopy(ctx context.Context, db *bolttable.DB, from int) (string, error) {
	path := db.Path()
	copyPath := path + ".v" + strconv.Itoa(from)
	next := copyPath + ".next"
	if err := os.Remove(next); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	if err := backupFile(ctx, db, next); err != nil {
		return "", err
	}
	if err := os.Rename(next, copyPath); err != nil {
		return "", err
	}
	if err := removeOtherCopies(path, from); err != nil {
		return "", err
	}
	// The rename and the removals are durable before the upgrade commits.
	if err := syncDir(filepath.Dir(path)); err != nil {
		return "", err
	}
	return copyPath, nil
}

// removeOtherCopies removes every <path>.v<n> and its .next leftover for n
// other than keep, so a build rolled back finds only the newest copy.
func removeOtherCopies(path string, keep int) error {
	dir, base := filepath.Split(path)
	entries, err := os.ReadDir(filepath.Clean(dir))
	if err != nil {
		return err
	}
	for _, e := range entries {
		suffix, ok := strings.CutPrefix(e.Name(), base)
		if !ok {
			continue
		}
		if n, ok := copyVersion(suffix); !ok || n == keep {
			continue
		}
		if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

// copyVersion reads suffix as ".v<n>" or ".v<n>.next", n in canonical
// decimal.
func copyVersion(suffix string) (int, bool) {
	digits, ok := strings.CutPrefix(suffix, ".v")
	if !ok {
		return 0, false
	}
	digits = strings.TrimSuffix(digits, ".next")
	n, err := strconv.Atoi(digits)
	if err != nil || n < 1 || strconv.Itoa(n) != digits {
		return 0, false
	}
	return n, true
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return err
	}
	return d.Close()
}
