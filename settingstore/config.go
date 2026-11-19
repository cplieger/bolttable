package settingstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/go/masked"
	"github.com/cplieger/go/sse/v2/feedwire"
)

// The document's bounds.
const (
	maxSections = 64
	maxFields   = 1024
)

// Migration reads a previous major's files once, at the first open of an
// empty store; its document is written through every section's validator
// and never read again.
type Migration[D any] struct {
	// Read answers the document, or found false when there is nothing to
	// migrate.
	Read func() (doc D, found bool, err error)
	// From names the release whose files Read takes.
	From string
	// RemoveIn names the release that drops this migration; it is required.
	RemoveIn string
}

// sectionSpec is one top-level member of the document, saved alone.
type sectionSpec[D any] struct {
	// validate answers the field errors of next, the document a write
	// would commit, against prev, the one it replaces.
	validate func(ctx context.Context, tx *bolttable.ReadTx, next, prev *D) []fieldError
	// warn answers what the person confirms before an import commits
	// next; it never runs on a save.
	warn func(ctx context.Context, tx *bolttable.ReadTx, next, prev *D) []fieldError
	// pending maps a changed path to the component that takes it; a
	// boot-only path is never asked.
	pending  func(path string) (Component, bool)
	name     string
	bootOnly []string
}

// engineConfig is what a store runs on.
type engineConfig[D any] struct {
	defaults func() D
	migrate  *Migration[D]
	upgrades map[int]func(json.RawMessage) (json.RawMessage, error)
	env      map[string]string
	live     *bolttable.Live
	table    *bolttable.Table[string, []byte]
	seal     atRest
	audit    func(context.Context, *bolttable.Tx, Entry) error
	derive   *deriveSpec[D]
	// lookup reads the environment; nil is os.LookupEnv.
	lookup func(string) (string, bool)
	logger *slog.Logger
	// app names the process a boot-only change waits to restart.
	app      string
	name     string
	kind     string
	source   string
	sections []sectionSpec[D]
	version  int
}

// check refuses a config the store cannot run, naming every fault at once,
// and answers the document type's shape.
func (c *engineConfig[D]) check() (*shape, error) {
	sh := walkType(reflect.TypeFor[D]())
	faults := c.checkFields(sh)
	faults = append(faults, c.checkSections(sh)...)
	faults = append(faults, c.checkEnv(sh)...)
	if sh.fields > maxFields {
		faults = append(faults, fmt.Sprintf("%d fields, over %d", sh.fields, maxFields))
	}
	faults = append(faults, sh.refusals...)
	if len(faults) > 0 {
		return nil, errors.New("settingstore: config refused: " + strings.Join(faults, "; "))
	}
	return sh, nil
}

// checkFields refuses a config field the store cannot run on.
func (c *engineConfig[D]) checkFields(sh *shape) []string {
	var faults []string
	add := func(format string, a ...any) { faults = append(faults, fmt.Sprintf(format, a...)) }
	if !isCode(c.name) {
		add("name %q is not in the code grammar", c.name)
	}
	if !feedwire.ValidKind(c.kind) {
		add("kind %q is not a feed kind name", c.kind)
	}
	if !feedwire.ValidSource(c.source) {
		add("source %q is not a feed source name", c.source)
	}
	if c.version < 1 {
		add("version %d is below 1", c.version)
	}
	faults = append(faults, c.checkUpgrades()...)
	if c.defaults == nil {
		add("no defaults")
	}
	if strings.TrimSpace(c.app) == "" {
		add("no app name, which labels the restart a boot-only change waits for")
	}
	if c.live == nil {
		add("no handle")
	}
	faults = append(faults, c.checkMigration()...)
	if c.seal == nil && sh.hasSecret {
		add("the document holds a secret and the store has no sealer")
	}
	if c.audit == nil && c.table != nil && c.table != documentTable {
		add("the table is not the settings file's and the store has no audit function")
	}
	return append(faults, c.checkDerive()...)
}

// checkMigration refuses a migration with no RemoveIn release or no Read.
func (c *engineConfig[D]) checkMigration() []string {
	m := c.migrate
	if m == nil {
		return nil
	}
	var faults []string
	if m.RemoveIn == "" {
		faults = append(faults, fmt.Sprintf("migration from %s has no RemoveIn release", m.From))
	}
	if m.Read == nil {
		faults = append(faults, "migration has no Read")
	}
	return faults
}

// checkDerive refuses derived state the runner cannot make.
func (c *engineConfig[D]) checkDerive() []string {
	d := c.derive
	if d == nil {
		return nil
	}
	var faults []string
	switch d.live {
	case nil:
		faults = append(faults, "derive has no handle")
	case c.live:
		faults = append(faults, "derive's handle is the settings handle, and a run never writes the settings file")
	}
	if d.run == nil {
		faults = append(faults, "derive has no run")
	}
	return faults
}

// checkUpgrades refuses an upgrade step outside 1 to version-1, or nil.
func (c *engineConfig[D]) checkUpgrades() []string {
	var faults []string
	for _, v := range slices.Sorted(maps.Keys(c.upgrades)) {
		switch {
		case v < 1:
			faults = append(faults, fmt.Sprintf("upgrade from version %d is below 1", v))
		case v >= c.version:
			faults = append(faults, fmt.Sprintf("upgrade from version %d is at or above version %d", v, c.version))
		case c.upgrades[v] == nil:
			faults = append(faults, fmt.Sprintf("upgrade from version %d is nil", v))
		}
	}
	return faults
}

// checkEnv refuses an environment path naming no member or no variable.
func (c *engineConfig[D]) checkEnv(sh *shape) []string {
	var faults []string
	paths := slices.Sorted(maps.Keys(c.env))
	for _, path := range paths {
		switch name := c.env[path]; {
		case name == "" || strings.ContainsAny(name, "=\x00"):
			faults = append(faults, fmt.Sprintf("environment path %q names no variable", path))
		case !hasMember(sh, path):
			faults = append(faults, fmt.Sprintf("environment path %q names no member", path))
		}
		// Two values for one member would leave which one a read shows to
		// the order they are applied in.
		for _, outer := range paths {
			if strings.HasPrefix(path, outer+".") {
				faults = append(faults, fmt.Sprintf("environment path %q is inside %q", path, outer))
			}
		}
	}
	return faults
}

// checkSections refuses sections that do not split the document's
// top-level members one each.
func (c *engineConfig[D]) checkSections(sh *shape) []string {
	var faults []string
	add := func(format string, a ...any) { faults = append(faults, fmt.Sprintf(format, a...)) }
	switch n := len(c.sections); {
	case n == 0:
		add("no section")
	case n > maxSections:
		add("%d sections, over %d", n, maxSections)
	}
	named := map[string]bool{}
	for _, sec := range c.sections {
		switch {
		case !isCode(sec.name):
			add("section %q is not in the code grammar", sec.name)
		case named[sec.name]:
			add("section %q is named twice", sec.name)
		case !slices.Contains(sh.top, sec.name):
			add("section %q names no top-level member of the document", sec.name)
		}
		named[sec.name] = true
		for _, p := range sec.bootOnly {
			switch {
			case p != sec.name && !strings.HasPrefix(p, sec.name+"."):
				add("boot-only path %q is outside section %q", p, sec.name)
			case !hasMember(sh, p):
				add("boot-only path %q names no member", p)
			}
		}
	}
	for _, m := range sh.top {
		if !named[m] {
			add("member %q is in no section", m)
		}
	}
	return faults
}

func hasMember(sh *shape, path string) bool {
	_, ok := sh.members[path]
	return ok
}

// isCode reports whether s is in the code grammar: one or more lowercase
// ASCII letters, digits and underscores.
func isCode(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		switch b := s[i]; {
		case b >= 'a' && b <= 'z', b >= '0' && b <= '9', b == '_':
		default:
			return false
		}
	}
	return true
}

// purpose is what every secret of the store seals under, so a sealed value
// is bound to its store, not to its field.
func (c *engineConfig[D]) purpose() string { return "bolttable/settingstore/" + c.name }

// sealSecrets seals each secret of doc a write entered, and seals again
// each one whose open answered current false, answering the paths whose
// seal failed. Its error names those paths, never a value.
func (c *engineConfig[D]) sealSecrets(doc *D) (failed []string, err error) {
	var errs []error
	eachSecret(reflect.ValueOf(doc).Elem(), "", func(path string, s *Secret) {
		if s.state != secretEntered && (s.state != secretSet || !s.stale || s.sealed == "") {
			return
		}
		sealed, err := c.seal.SealAtRest(c.purpose(), []byte(s.plain.Reveal()))
		if err != nil {
			failed = append(failed, path)
			errs = append(errs, fmt.Errorf("settingstore: seal the secret at %s: %w", path, err))
			return
		}
		s.sealed, s.state, s.stale = sealed, secretSet, false
	})
	return failed, errors.Join(errs...)
}

// openSealed opens each stored secret of doc, answering the paths that did
// not open, which read unreadable.
func (c *engineConfig[D]) openSealed(doc *D) []string {
	var bad []string
	eachSecret(reflect.ValueOf(doc).Elem(), "", func(path string, s *Secret) {
		if s.state != secretSealed {
			return
		}
		payload, current, err := c.seal.OpenAtRest(c.purpose(), s.sealed)
		if err != nil {
			s.plain, s.state = masked.Secret{}, secretUnreadable
			bad = append(bad, path)
			return
		}
		s.plain, s.state, s.stale = masked.NewSecret(string(payload)), secretSet, !current
	})
	return bad
}
