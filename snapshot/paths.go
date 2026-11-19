package snapshot

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// The parts, each one live file.
const (
	partData     = "data"
	partAccounts = "accounts"
	partSettings = "settings"
)

// partOrder is the order parts are swapped and archived in.
var partOrder = [...]string{partAccounts, partSettings, partData}

// Paths names the live files and the replace mechanism's two records.
// Every path snapshot writes is built from it, and each live path keeps
// its lock, <path>.lock, for the process's life.
type Paths struct {
	// Data, Accounts and Settings are the live files: the product file,
	// the accounts file and the settings file.
	Data, Accounts, Settings string
	// Marker is the commit point's record; empty is "import.marker" beside
	// Accounts.
	Marker string
	// Kept is the kept generation's record; empty is "import.kept" beside
	// Accounts.
	Kept string
}

// live is part's live path.
func (p *Paths) live(part string) string {
	switch part {
	case partData:
		return p.Data
	case partAccounts:
		return p.Accounts
	case partSettings:
		return p.Settings
	}
	return ""
}

// stagedName is where an import stages the file it renames over live.
func stagedName(live string) string { return live + ".import" }

// preImportName is where an import sets live aside as the kept generation.
func preImportName(live string) string { return live + ".pre-import" }

// lockName is the lock file bolttable takes for path.
func lockName(path string) string { return path + ".lock" }

// resolve answers the paths given with the defaults filled and every path absolute,
// refusing paths that name no file and two names, live or derived, on one
// file, since a rename to one would replace the other.
func (p *Paths) resolve() (Paths, error) {
	r := *p
	if faults := r.absolute(); len(faults) > 0 {
		return Paths{}, errors.New("snapshot: paths refused: " + strings.Join(faults, "; "))
	}
	if r.Marker == "" {
		r.Marker = filepath.Join(filepath.Dir(r.Accounts), "import.marker")
	}
	if r.Kept == "" {
		r.Kept = filepath.Join(filepath.Dir(r.Accounts), "import.kept")
	}
	if faults := r.distinct(); len(faults) > 0 {
		return Paths{}, errors.New("snapshot: paths refused: " + strings.Join(faults, "; "))
	}
	return r, nil
}

// absolute makes each path given absolute, answering one fault per path
// that names no file; an empty Marker or Kept is left for its default.
func (p *Paths) absolute() []string {
	var faults []string
	for _, n := range []struct {
		at       *string
		name     string
		optional bool
	}{
		{&p.Data, "data", false},
		{&p.Accounts, "accounts", false},
		{&p.Settings, "settings", false},
		{&p.Marker, "marker", true},
		{&p.Kept, "kept", true},
	} {
		switch abs, err := filepath.Abs(*n.at); {
		case n.optional && *n.at == "":
		case !namesFile(*n.at):
			faults = append(faults, fmt.Sprintf("%s path %q names no file", n.name, *n.at))
		case err != nil:
			faults = append(faults, fmt.Sprintf("%s path %q: %v", n.name, *n.at, err))
		default:
			*n.at = abs
		}
	}
	return faults
}

// distinct answers one fault per pair of names, the live files, their
// staged and kept names, their locks and the two records, on one file.
func (p *Paths) distinct() []string {
	var faults []string
	owners := map[string]string{}
	claim := func(path, owner string) {
		if prev, ok := owners[path]; ok {
			faults = append(faults, fmt.Sprintf("%s and %s name one file %q", prev, owner, path))
			return
		}
		owners[path] = owner
	}
	for _, part := range partOrder {
		live := p.live(part)
		for _, name := range [...]struct{ path, what string }{
			{live, "the " + part + " file"},
			{stagedName(live), "the staged " + part + " file"},
			{preImportName(live), "the kept " + part + " file"},
		} {
			claim(name.path, name.what)
			claim(lockName(name.path), name.what+"'s lock")
		}
	}
	claim(p.Marker, "the marker")
	claim(p.Kept, "the kept record")
	return faults
}

// namesFile reports whether path names a file, bolttable's rule: not
// empty, not ending in a separator, ".", or "..".
func namesFile(path string) bool {
	base := filepath.Base(path)
	return path != "" && !os.IsPathSeparator(path[len(path)-1]) && base != "." && base != ".."
}
