// Package copies keeps dated copies of an app's store files, and of files the
// app adds, in one folder.
//
// Each copy is a folder named by its time in UTC, such as 20261224T163000Z. It
// holds a bolttable copy of every store and copy.json, which is written last:
// a folder without it is not a copy. The files are not encrypted; the folder
// and what is in it are for their owner alone where the disk knows owners.
package copies

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cplieger/bolttable/v2"
)

const (
	layout  = "20060102T150405Z"
	unready = ".part"
	note    = "copy.json"
)

// Store is one store file of the app.
type Store struct {
	DB   *bolttable.DB
	Name string // the file's name in a copy, such as "app.db"
	// ByCommand keeps Place from restoring it: it comes back only by a command
	// on the server (bolttable.Restore), as accounts do.
	ByCommand bool
}

// Set is the copies of one app. Its methods are safe for concurrent use.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type Set struct {
	App     string // the app's name; copies of another app in the same folder are left alone
	Version string // the app's version, for the list
	Folder  string // made when it is missing
	Stores  []Store
	// Files adds files of the app to a copy before it counts as complete; it
	// writes them into dir, which holds nothing else yet. May be nil.
	Files func(ctx context.Context, dir string) error
	// Days is how many days with a copy are kept, the newest copy of each and
	// every one of the last 24 hours; 7 when 0.
	Days int

	mu      sync.Mutex // one Make at a time
	placing sync.Mutex // one Place or TakeBack at a time, so stores never come from two copies
	stateMu sync.Mutex
	failed  *Failure
}

// Copy is one complete copy of the app's data.
type Copy struct {
	Name    string     `json:"name"` // the time it was made, and its folder's name
	App     string     `json:"app"`
	Version string     `json:"version"` // of the app that made it
	Made    time.Time  `json:"made"`
	Files   []CopyFile `json:"files"`
}

// CopyFile is one file of a copy.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type CopyFile struct {
	Name   string                   `json:"name"`
	Size   int64                    `json:"size"`
	SHA256 string                   `json:"sha256"`
	Store  *bolttable.StoreContents `json:"store,omitempty"` // what is in it, for a store of records
}

// Failure is a Make that failed.
type Failure struct {
	At  time.Time
	Err error
}

// Failed answers the last Make when it failed, nil when it did not or none
// has run in this process.
func (s *Set) Failed() *Failure {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.failed
}

// Make makes a copy and then removes those past Days. A copy that failed
// leaves nothing and removes nothing.
func (s *Set) Make(ctx context.Context) (Copy, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, err := s.write(ctx)
	if err == nil {
		err = s.tidy(c.Made)
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	s.failed = nil
	if err != nil {
		s.failed = &Failure{At: time.Now(), Err: err}
	}
	return c, err
}

func (s *Set) write(ctx context.Context) (c Copy, err error) { //nolint:gocognit // one pass whose steps stand in the order they happen
	if fail := os.MkdirAll(s.Folder, 0o700); fail != nil {
		return c, fail
	}
	made := time.Now().UTC().Truncate(time.Second)
	for range 3 { // one name a second: a copy right after another one waits for the next
		if _, err = os.Lstat(filepath.Join(s.Folder, made.Format(layout))); err != nil {
			break
		}
		time.Sleep(time.Until(made.Add(time.Second)))
		made = time.Now().UTC().Truncate(time.Second)
	}
	c = Copy{Name: made.Format(layout), App: s.App, Version: s.Version, Made: made}
	final := filepath.Join(s.Folder, c.Name)
	if _, err = os.Lstat(final); err == nil {
		return c, &fs.PathError{Op: "copy", Path: final, Err: fs.ErrExist}
	}
	dir := final + unready
	if fail := os.Mkdir(dir, 0o700); fail != nil {
		return c, fail
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.RemoveAll(dir))
		}
	}()
	if s.Files != nil {
		if err := s.Files(ctx, dir); err != nil {
			return c, fmt.Errorf("the app's own files: %w", err)
		}
	}
	if err := s.own(dir, &c); err != nil {
		return c, err
	}
	for _, st := range s.Stores {
		in, err := st.DB.CopyTo(ctx, filepath.Join(dir, st.Name))
		if err != nil {
			return c, err
		}
		f, err := fileOf(dir, st.Name)
		if err != nil {
			return c, err
		}
		f.Store = &in
		c.Files = append(c.Files, f)
	}
	if err := writeNote(dir, &c); err != nil {
		return c, err
	}
	if err := os.Rename(dir, final); err != nil {
		return c, err
	}
	return c, syncDir(s.Folder)
}

// own lists and syncs the files the app wrote into dir.
func (s *Set) own(dir string, c *Copy) error {
	return filepath.WalkDir(dir, func(path string, e fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if e.IsDir() {
			return syncDir(path)
		}
		name, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		if !e.Type().IsRegular() || name == note || slices.ContainsFunc(s.Stores, func(st Store) bool { return st.Name == name }) {
			return fmt.Errorf("the app's own files: %s cannot be in a copy", name)
		}
		f, err := fileOf(dir, name)
		c.Files = append(c.Files, f)
		return err
	})
}

// fileOf reads and syncs the file name of dir.
func fileOf(dir, name string) (CopyFile, error) {
	f, err := os.Open(filepath.Join(dir, name))
	if err != nil {
		return CopyFile{}, err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err == nil {
		err = f.Sync()
	}
	return CopyFile{Name: name, Size: n, SHA256: hex.EncodeToString(h.Sum(nil))}, err
}

func writeNote(dir string, c *Copy) error {
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, note), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(append(b, '\n')); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}

// List answers the app's complete copies, the newest first. A folder that is
// no copy of this app is passed over; a missing Folder holds none.
func (s *Set) List() ([]Copy, error) {
	entries, err := os.ReadDir(s.Folder)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []Copy
	for _, e := range entries {
		if c, ok := s.read(e.Name()); ok {
			out = append(out, c)
		}
	}
	slices.SortFunc(out, func(a, b Copy) int { return cmp.Compare(b.Name, a.Name) })
	return out, nil
}

// read answers the copy name when it is a complete one of this app.
func (s *Set) read(name string) (Copy, bool) {
	at, err := time.Parse(layout, name)
	if err != nil {
		return Copy{}, false
	}
	b, err := os.ReadFile(filepath.Join(s.Folder, name, note))
	var c Copy
	if err != nil || json.Unmarshal(b, &c) != nil || c.App != s.App || c.Name != name || !c.Made.Equal(at) {
		return Copy{}, false
	}
	for _, f := range c.Files {
		if !filepath.IsLocal(f.Name) {
			return Copy{}, false
		}
	}
	return c, true
}

// Path answers the folder of the copy name, which List names.
func (s *Set) Path(name string) string { return filepath.Join(s.Folder, name) }

// Check reads the copy name whole and compares it with what it was when it
// was made: every file's checksum, and every page and record of the stores.
// With files it reads those alone, named as in Copy.Files: for whoever takes
// one store out of a copy, to whom damage in another one does not matter.
func (s *Set) Check(ctx context.Context, name string, files ...string) (Copy, error) {
	c, ok := s.read(name)
	if !ok {
		return Copy{}, &fs.PathError{Op: "check", Path: s.Path(name), Err: errors.New("no complete copy of " + s.App)} //nolint:goconst // a word of the output
	}
	for _, one := range files {
		if !slices.ContainsFunc(c.Files, func(f CopyFile) bool { return f.Name == one }) {
			return c, &fs.PathError{Op: "check", Path: filepath.Join(s.Path(name), one), Err: errors.New("is no file of this copy")}
		}
	}
	for _, f := range c.Files {
		if len(files) > 0 && !slices.Contains(files, f.Name) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return c, err
		}
		if err := s.checkFile(ctx, name, f); err != nil {
			return c, err
		}
	}
	return c, nil
}

// checkFile reads the file f of the copy name whole.
func (s *Set) checkFile(ctx context.Context, name string, f CopyFile) error {
	path := filepath.Join(s.Path(name), f.Name)
	got, err := fileOf(s.Path(name), f.Name)
	if err != nil {
		return err
	}
	if got.SHA256 != f.SHA256 {
		return &fs.PathError{Op: "check", Path: path, Err: errors.New("is not what it was when the copy was made")}
	}
	if f.Store == nil {
		return nil
	}
	in, err := bolttable.Look(ctx, path)
	if err != nil {
		return err
	}
	if n := in.Damaged(); n > 0 {
		return &fs.PathError{Op: "check", Path: path, Err: fmt.Errorf("%d damaged records", n)}
	}
	return nil
}

// Place checks the copy name and lays its stores ready, those marked
// ByCommand left out, in the check too. The app then ends and starts again,
// which applies them (bolttable.DB.PlaceRestore), and finds the copy's folder
// for its own files beside Report.Restore.From. When it fails, a copy that an
// earlier Place laid ready still waits, unless one of its stores had been
// replaced by then: then nothing waits any more.
func (s *Set) Place(ctx context.Context, name string) (Copy, error) {
	c, err := s.checkTaken(ctx, name)
	if err != nil {
		return c, err
	}
	s.placing.Lock()
	defer s.placing.Unlock()
	placed := false
	for i := range s.Stores {
		st := &s.Stores[i]
		if st.ByCommand {
			continue
		}
		if untouched, err := st.lay(ctx, s.Path(name)); err != nil {
			if placed || !untouched {
				_, cerr := s.takeBack()
				err = errors.Join(err, cerr)
			}
			return c, err
		}
		placed = true
	}
	if !placed {
		return c, errors.New("copies: no store of this app is restored while it runs")
	}
	return c, nil
}

// checkTaken checks what Place takes of the copy name.
func (s *Set) checkTaken(ctx context.Context, name string) (Copy, error) {
	c, ok := s.read(name)
	taken := []string{}
	for _, f := range c.Files {
		if !slices.ContainsFunc(s.Stores, func(st Store) bool { return st.ByCommand && st.Name == f.Name }) {
			taken = append(taken, f.Name)
		}
	}
	if ok && len(taken) == 0 {
		return c, nil
	}
	return s.Check(ctx, name, taken...)
}

// lay lays the store's file in the copy at dir ready. untouched reports for a
// failure that what waited before still waits.
func (st *Store) lay(ctx context.Context, dir string) (untouched bool, err error) {
	was, err := st.DB.LastRestore()
	if err != nil {
		return true, err
	}
	if _, err = st.DB.PlaceRestore(ctx, filepath.Join(dir, st.Name)); err == nil {
		return false, nil
	}
	now, lerr := st.DB.LastRestore()
	return lerr == nil && sameRestore(was, now), err
}

func sameRestore(a, b *bolttable.RestoreInfo) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.State == b.State && a.From == b.From && a.Placed.Equal(b.Placed)
}

// TakeBack takes back what Place laid ready, and answers whether anything was.
func (s *Set) TakeBack() (bool, error) {
	s.placing.Lock()
	defer s.placing.Unlock()
	return s.takeBack()
}

func (s *Set) takeBack() (bool, error) {
	errs := make([]error, 0, len(s.Stores))
	was := false
	for _, st := range s.Stores {
		one, err := st.DB.CancelRestore()
		was, errs = was || one, append(errs, err)
	}
	return was, errors.Join(errs...)
}

// tidy removes the copies past Days and what a killed Make left.
func (s *Set) tidy(now time.Time) error { //nolint:gocognit // one pass whose steps stand in the order they happen
	all, err := s.List()
	if err != nil {
		return err
	}
	days := map[string]bool{}
	for _, c := range all {
		day := c.Made.Local().Format(time.DateOnly)
		if now.Sub(c.Made) < 24*time.Hour || !days[day] && len(days) < cmp.Or(s.Days, 7) {
			days[day] = true
			continue
		}
		if fail := s.remove(c); fail != nil {
			return fail
		}
	}
	entries, err := os.ReadDir(s.Folder)
	if err != nil {
		return err
	}
	for _, e := range entries {
		stamp, ok := strings.CutSuffix(e.Name(), unready)
		if at, perr := time.Parse(layout, stamp); ok && perr == nil && e.IsDir() && now.Sub(at) > 24*time.Hour {
			if err := os.RemoveAll(s.Path(e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

// remove removes the files c lists and its folders. A file somebody else put
// there stays, and its folder with it.
func (s *Set) remove(c Copy) error { //nolint:gocritic // hugeParam: a copy a call is cheap beside the reading
	dir := s.Path(c.Name)
	folders := map[string]bool{}
	for _, f := range c.Files {
		if err := os.Remove(filepath.Join(dir, f.Name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		for d := filepath.Dir(f.Name); d != "."; d = filepath.Dir(d) {
			folders[d] = true
		}
	}
	if err := os.Remove(filepath.Join(dir, note)); err != nil {
		return err
	}
	inner := make([]string, 0, len(folders))
	for d := range folders {
		inner = append(inner, d)
	}
	slices.SortFunc(inner, func(a, b string) int { return len(b) - len(a) })
	for _, d := range append(inner, ".") {
		_ = os.Remove(filepath.Join(dir, d)) // one that still holds something stays
	}
	return nil
}
