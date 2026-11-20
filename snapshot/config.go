package snapshot

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/internal/wirestand"
	"github.com/cplieger/go/filesafe"
)

// The archive's size bounds.
const (
	defaultMaxArchive = 1 << 30
	ceilingMaxArchive = 1 << 40
)

// AccountsSchema is the accounts part's schema: Store is the account
// store's contract number and Codec the encoding version of the account
// store the app links. An import compares both exactly.
type AccountsSchema struct {
	Store, Codec int
}

// engineConfig is what a Snapshot runs on.
type engineConfig struct {
	keys   keys
	fs     fsys
	files  *Files
	logger *slog.Logger
	now    func() time.Time
	// afterImport pushes an operation's parts to whatever takes them, best
	// effort, before writes resume.
	afterImport func(ctx context.Context, o Outcome)
	// newestBackup answers the newest backup the app keeps; nil keeps
	// none.
	newestBackup func(ctx context.Context) (Backup, bool, error)
	paths        Paths
	app          string
	appVersion   string
	spoolDir     string
	// quiet is entered in order and resumed in reverse, the settings store
	// first.
	quiet          []wirestand.Quiescer
	data           file
	accounts       file
	settings       file
	accountsSchema AccountsSchema
	maxArchive     int64
}

// Snapshot exports and imports an app's parts and repairs its files.
type Snapshot struct {
	// held is the operation a live finish_failed left, its maintenance
	// held until resolve.
	held    *operation
	exports exportRuns
	c       engineConfig
	// op runs one replace at a time.
	op sync.Mutex
}

// newSnapshot checks c, refusing in one error every field it cannot run on,
// fills its defaults and takes c's Files, which serve one Snapshot. The
// handles of a blocked start answer the blocked state until Resolve. An
// operation Recover finished at this start is handed to afterImport, so the
// handles open first.
func newSnapshot(c *engineConfig) (*Snapshot, error) {
	paths, err := c.paths.resolve()
	var faults []string
	if err != nil {
		faults = append(faults, err.Error())
	}
	faults = append(faults, c.checkFields()...)
	faults = append(faults, c.checkFiles(&paths, err == nil)...)
	if len(faults) > 0 {
		return nil, errors.New("snapshot: config refused: " + strings.Join(faults, "; "))
	}
	s := &Snapshot{c: *c}
	s.c.paths = paths
	s.c.quiet = slices.Clone(c.quiet)
	if s.c.maxArchive == 0 {
		s.c.maxArchive = defaultMaxArchive
	}
	if s.c.logger == nil {
		s.c.logger = slog.Default()
	}
	if s.c.now == nil {
		s.c.now = time.Now
	}
	if s.c.fs == nil {
		s.c.fs = osFS{}
	}
	if err := s.c.files.bind(s); err != nil {
		return nil, fmt.Errorf("snapshot: config refused: %w", err)
	}
	start := s.c.files.Outcome()
	if b := start.Blocked; b != nil && !b.Live {
		s.refuseHandles(b)
	}
	s.sweepSpool()
	if pushes(&start) && s.c.afterImport != nil {
		// The operation Recover finished never reached its own push.
		s.c.afterImport(context.Background(), start)
	}
	return s, nil
}

// pushes reports whether o changed a live file whose parts afterImport
// pushes: a finished operation other than a keep.
func pushes(o *Outcome) bool {
	return o.Blocked == nil && o.Committed && o.Op != opKeep && len(o.Parts) > 0
}

// checkFields refuses a field other than the files the engine cannot run
// on.
func (c *engineConfig) checkFields() []string {
	var faults []string
	add := func(format string, a ...any) { faults = append(faults, fmt.Sprintf(format, a...)) }
	if !isCode(c.app) {
		add("app %q is not in the code grammar", c.app)
	}
	if c.appVersion == "" {
		add("no app version")
	}
	switch {
	case c.maxArchive < 0:
		add("max archive %d is below 0", c.maxArchive)
	case c.maxArchive > ceilingMaxArchive:
		add("max archive %d is above 1 TiB", c.maxArchive)
	}
	if c.spoolDir == "" {
		add("no spool directory")
	} else if err := filesafe.CheckPrivateDir(c.spoolDir); err != nil {
		add("spool directory %q: %v", c.spoolDir, err)
	}
	if isNil(c.keys) {
		add("no keys")
	}
	for i, q := range c.quiet {
		if isNil(q) {
			add("quiet entry %d is nil", i)
		}
	}
	return faults
}

// checkFiles refuses Files and part files that do not serve paths; with
// resolved false, paths was refused and only the schemas are checked.
func (c *engineConfig) checkFiles(paths *Paths, resolved bool) []string {
	var faults []string
	add := func(format string, a ...any) { faults = append(faults, fmt.Sprintf(format, a...)) }
	switch {
	case c.files == nil:
		add("no Files")
	case resolved && c.files.paths != *paths:
		add("Files holds the locks of other paths than these")
	}
	for _, part := range partOrder {
		faults = append(faults, c.part(part).check(part, paths, resolved)...)
	}
	return faults
}

// check refuses a part file that cannot serve part at paths; with resolved
// false only its schema and checks are.
func (f *file) check(part string, paths *Paths, resolved bool) []string {
	var faults []string
	add := func(format string, a ...any) { faults = append(faults, fmt.Sprintf(format, a...)) }
	if f.schema == nil {
		add("the %s file has no schema", part)
	}
	if f.live == nil {
		return faults
	}
	if !isZeroPolicy(f.resetPolicy) {
		add("the %s file sets a reset policy beside its handle, whose own it uses", part)
	}
	if f.inspect != nil {
		add("the %s file sets an inspect beside its handle, whose own it uses", part)
	}
	if !resolved {
		return faults
	}
	if served, err := filepath.Abs(f.live.Path()); err != nil || served != paths.live(part) {
		add("the %s file's handle serves %s, not %s", part, f.live.Path(), paths.live(part))
	}
	return faults
}

// isZeroPolicy reports whether p sets nothing.
func isZeroPolicy(p bolttable.ResetPolicy) bool {
	return p.Allow == nil && len(p.Force) == 0 && p.Keep == 0
}

// isNil reports whether v is nil or an interface holding a nil pointer,
// which a call would dereference.
func isNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return rv.IsNil()
	}
	return false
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

// part answers part's file.
func (c *engineConfig) part(part string) *file {
	switch part {
	case partData:
		return &c.data
	case partAccounts:
		return &c.accounts
	case partSettings:
		return &c.settings
	}
	return nil
}
