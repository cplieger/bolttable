package snapshot

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/pathfree"
	"github.com/cplieger/go/sealed/v2"
)

// OfflinePart is one part as storecmd opens it.
type OfflinePart struct {
	// Schema is the build's schema of the part: every staged open of a
	// restore, a reset or a trust reset opens with it, and the exact match
	// compares a copy's declarations with it. Required.
	Schema *bolttable.Schema
	// Restore is the part's restore hook. Required: settingstore's Stage,
	// then the app's own work, for the product part; access/store's for
	// the accounts part.
	Restore RestoreHook
	// TrustReset resets the trust this part holds, on its staged file,
	// whenever another part is installed with it. Required for the
	// accounts part; for the product part nil when the product file holds
	// no trust another part's install invalidates.
	TrustReset TrustResetHook
	// Verify is the part's own logical checks, report-only, which only
	// store check and Snapshot.Verify run, after the core's Verify. nil:
	// the part gets the core's Verify alone.
	Verify VerifyHook
	// HoldsUser answers whether the part's file holds a user, read in one
	// View of its live file opened read-only under the held lease.
	// Required for the accounts part, nil for the product part; its error
	// is an accounts file that cannot be read.
	HoldsUser func(ctx context.Context, tx *bolttable.ReadTx) (bool, error)
	// Reseal holds the part's re-seal hooks for sealed's rotate-key, one
	// per sealed table of Schema (TableInfo.Sealed), keyed by its
	// declaration ID (TableInfo.ID), each built over the part's DB opened
	// under the held lease. Its keys are exactly the part's sealed tables,
	// and no declaration ID is sealed in both parts. nil with none.
	Reseal map[string]func(db *bolttable.DB) sealed.ResealHook
	// Path is the part's live path. Required, absolute.
	Path string
	// Op is this part's Op source, the one its live write wrapper uses (the
	// product settingstore's Config.Op, or access/store's for accounts).
	// The engine calls it once in each write transaction it opens on this
	// part's files, a staged file's first among them, and binds the whole
	// Op first, before the record step and the part's hooks, which read
	// tx.Op() and bind none. Each part binds its own, since SetOp refuses
	// another schema's Keep keys. nil is Op{Now: time.Now()}.
	Op func() bolttable.Op
	// IncludeClearable names, by ID, the clearable namespaces of Schema
	// that every export carries; every other clearable namespace is left
	// out, and restores empty. A durable namespace is always carried and
	// may not be named.
	IncludeClearable []string
}

// OfflineConfig is what storecmd runs the engine on, and what the running
// app's Snapshot exports with.
type OfflineConfig struct {
	// Logger receives every command's events, snapshot's and the core's.
	// nil is slog.Default.
	Logger *slog.Logger
	// Record is the published-export record's tables, declared in
	// Accounts.Schema.
	Record Record
	// KeyFile is the app's key file, an absolute path. Required.
	KeyFile string
	// DefaultFolder is exports under the data directory, an absolute path:
	// the one export folder an export ever creates, and the one folder
	// first setup reads. Required.
	DefaultFolder string
	// App names the app in every manifest: 1 to 64 bytes of a-z, 0-9 and
	// '-'. A restore refuses an archive of another app. Required.
	App string
	// AppVersion is the build, written into every manifest as its
	// producing build. Required, 1 to 64 printable ASCII bytes.
	AppVersion string
	// Producer is this installation's identity, lifecycle's setup-mark ID,
	// 32 lowercase hex digits: written into every manifest as provenance.
	// Only an export needs it; a restore and a reset read none.
	Producer string
	// Protected names every other path rule 4.10 keeps the export folder
	// off (the admin socket's directory, the local root's key), each
	// absolute.
	Protected []string
	// ConfinedRoots names every directory a product feature serves files
	// from, browses or lets a job read or write, each absolute; no export
	// folder is, holds or lies inside one.
	ConfinedRoots []string
	// Product and Accounts are the two parts. Both required.
	Product, Accounts OfflinePart
	// LongestTTL is the key file's expiry bound, the longest lifetime any
	// issuer seals with the key file's own Sealer: OpenOffline opens
	// KeyFile with sealed.WithLongestTTL(LongestTTL), and the app's live
	// open passes the same field. Zero declares no expiring value. Not
	// negative.
	LongestTTL time.Duration
	// MaxArchive bounds an archive a restore or an archive check reads, in
	// bytes. Zero is 1 GiB; at most 1 TiB.
	MaxArchive int64
}

// keyFileWait bounds OpenOffline's wait for the key file's lease; tests
// set it.
var keyFileWait = 2 * time.Second

// closeKeyFile closes the key file Close holds; tests replace it.
var closeKeyFile = (*sealed.KeyFile).Close

// OpenOffline checks c as New checks Config.Offline, Producer apart,
// answering bolttable.ErrMisuse naming each refused field. It takes
// bolttable.TryLockPath on each part's live path in part order, making a
// missing parent at 0700, and opens the key file within keyFileWait; a
// held lease answers bolttable.ErrLocked naming its part or the key file.
// Then it finishes or abandons an interrupted install (Finished),
// answering ErrDamaged for a damaged marker (naming both copies) or a
// staged entry that is no regular file, and empties work/. An error frees
// all. No error it answers names a path.
//
//nolint:gocritic // hugeParam: the API takes the configuration by value, so the caller keeps its own
func OpenOffline(ctx context.Context, c OfflineConfig) (*Offline, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	o := &Offline{sealed: c.Accounts.sealed() || c.Product.sealed()}
	if err := o.hold(ctx, &c); err != nil {
		return nil, errors.Join(err, o.Close())
	}
	if err := o.recover(); err != nil {
		return nil, errors.Join(err, o.Close())
	}
	return o, nil
}

// Offline is one storecmd process's hold on the store: both parts' leases
// and the key file. Its methods are not for concurrent use.
type Offline struct {
	finished *Outcome
	keyFile  *sealed.KeyFile
	parts    []offlinePart // in part order
	sealed   bool
	closed   bool
}

// offlinePart is one part's live path and its held lease.
type offlinePart struct {
	lock *bolttable.Lock
	path string
	part Part
}

// Finished answers the Outcome of the interrupted install OpenOffline
// finished or abandoned (Outcome.Abandoned); ok is false when it found
// none.
func (o *Offline) Finished() (out Outcome, ok bool) {
	if o.finished == nil {
		return Outcome{}, false
	}
	out = *o.finished
	out.Parts = slices.Clone(out.Parts)
	return out, true
}

// KeyFile answers the key file OpenOffline opened, valid until Close,
// which storecmd hands to sealed.RunRotateKey; nil when no part declares a
// sealed table, though the Offline still holds the key file until Close.
func (o *Offline) KeyFile() *sealed.KeyFile {
	if !o.sealed {
		return nil
	}
	return o.keyFile
}

// Close closes the key file and releases both leases. A second Close
// returns nil. No error it answers names a path.
func (o *Offline) Close() error {
	if o.closed {
		return nil
	}
	o.closed = true
	var errs []error
	if o.keyFile != nil {
		if err := closeKeyFile(o.keyFile); err != nil {
			errs = append(errs, fmt.Errorf("snapshot: close the key file: %w", free(err)))
		}
	}
	for _, p := range o.parts {
		if err := p.lock.Release(); err != nil {
			errs = append(errs, fmt.Errorf("snapshot: release %s: %w", p.part, err))
		}
	}
	return errors.Join(errs...)
}

// free is err, an error of sealed, filesafe or the operating system,
// projected so that no path is left in it (internal/pathfree): it keeps
// the errnos, bolttable's errors and the sentinels of sealed, filesafe,
// the context and io/fs.
func free(err error) error { return pathfree.Free(err, sealedSentinels, nil) }

// sealedSentinels are sealed's sentinels.
var sealedSentinels = []error{
	sealed.ErrNoKey, sealed.ErrInvalid, sealed.ErrExpired, sealed.ErrTooLarge,
	sealed.ErrShortTTL, sealed.ErrLongTTL, sealed.ErrKeyExists, sealed.ErrKeyFileChanged,
	sealed.ErrNotDurable, sealed.ErrKeyFileInUse, sealed.ErrKeyFileFormat,
	sealed.ErrUnsafeKeyFile, sealed.ErrCopyMismatch, sealed.ErrMisuse, sealed.ErrUnopenable,
	sealed.ErrRotationUnknown, sealed.ErrRetireUnfinished, sealed.ErrResealIncomplete,
	sealed.ErrNoRotation, sealed.ErrRotationIncomplete, sealed.ErrRetireWait,
	sealed.ErrValuesPending,
}

// hold takes each part's lease in part order, then the key file's.
func (o *Offline) hold(ctx context.Context, c *OfflineConfig) error {
	for _, part := range Parts() {
		path := filepath.Clean(c.part(part).Path)
		if err := ops.makeParent(filepath.Dir(path)); err != nil {
			return fmt.Errorf("snapshot: lease %s: %w", part, free(err))
		}
		l, err := ops.tryLock(path)
		if err != nil {
			return fmt.Errorf("snapshot: lease %s: %w", part, err)
		}
		o.parts = append(o.parts, offlinePart{lock: l, path: path, part: part})
	}
	kctx, cancel := context.WithTimeout(ctx, keyFileWait)
	defer cancel()
	kf, err := sealed.OpenKeyFile(kctx, c.KeyFile, sealed.WithLongestTTL(c.LongestTTL))
	if errors.Is(err, sealed.ErrKeyFileInUse) {
		return fmt.Errorf("%w: %w", bolttable.ErrLocked, free(err))
	}
	if err != nil {
		return fmt.Errorf("snapshot: open the key file: %w", free(err))
	}
	o.keyFile = kf
	return nil
}

// part answers c's part p.
func (c *OfflineConfig) part(p Part) *OfflinePart {
	if p == PartAccounts {
		return &c.Accounts
	}
	return &c.Product
}

// sealed reports whether p's schema declares a sealed table.
func (p *OfflinePart) sealed() bool {
	return slices.ContainsFunc(p.Schema.Tables(), func(t bolttable.TableInfo) bool { return t.Sealed })
}

// check answers one error wrapping bolttable.ErrMisuse naming every field
// of c OpenOffline refuses, or nil.
func (c *OfflineConfig) check() error {
	var r []string
	refuse := func(field, rule string) { r = append(r, field+" "+rule) }
	for _, p := range Parts() {
		c.part(p).check(p, refuse)
	}
	c.checkBoth(refuse)
	absolute(refuse, "KeyFile", c.KeyFile)
	if c.LongestTTL < 0 {
		refuse("LongestTTL", "is negative")
	}
	absolute(refuse, "DefaultFolder", c.DefaultFolder)
	for _, p := range c.Protected {
		absolute(refuse, "Protected", p)
	}
	for _, p := range c.ConfinedRoots {
		absolute(refuse, "ConfinedRoots", p)
	}
	if !isApp(c.App) {
		refuse("App", "is not 1 to 64 bytes of a-z, 0-9 and '-'")
	}
	if !isVersion(c.AppVersion) {
		refuse("AppVersion", "is not 1 to 64 printable ASCII bytes")
	}
	if c.MaxArchive < 0 || c.MaxArchive > 1<<40 {
		refuse("MaxArchive", "is outside 0 to 1 TiB")
	}
	if len(r) > 0 {
		return fmt.Errorf("%w: snapshot: OfflineConfig: %s", bolttable.ErrMisuse, strings.Join(r, "; "))
	}
	return nil
}

// checkBoth refuses, through refuse, two parts at one path and a
// declaration ID both parts seal, whose re-seal hooks would collide.
func (c *OfflineConfig) checkBoth(refuse func(field, rule string)) {
	if a, p := c.Accounts.Path, c.Product.Path; a != "" && filepath.Clean(a) == filepath.Clean(p) {
		refuse("Product.Path", "is Accounts.Path")
	}
	if c.Accounts.Schema == nil || c.Product.Schema == nil {
		return
	}
	product := sealedIDs(c.Product.Schema)
	for id := range sealedIDs(c.Accounts.Schema) {
		if product[id] {
			refuse("Product.Schema", fmt.Sprintf("seals table %q, which Accounts.Schema seals too", id))
		}
	}
}

// check refuses p's fields, as part, through refuse.
func (p *OfflinePart) check(part Part, refuse func(field, rule string)) {
	name := strings.ToUpper(string(part[:1])) + string(part[1:]) + "."
	absolute(refuse, name+"Path", p.Path)
	if p.Restore == nil {
		refuse(name+"Restore", "is nil")
	}
	if part == PartAccounts && p.TrustReset == nil {
		refuse(name+"TrustReset", "is nil")
	}
	if part == PartAccounts && p.HoldsUser == nil {
		refuse(name+"HoldsUser", "is nil")
	}
	if p.Schema == nil {
		refuse(name+"Schema", "is nil")
		return
	}
	if err := p.Schema.Seal(); err != nil {
		refuse(name+"Schema", "does not seal: "+err.Error())
		return
	}
	p.checkReseal(name, refuse)
	p.checkInclude(name, refuse)
}

// checkReseal refuses a Reseal whose keys are not exactly p's sealed
// tables.
func (p *OfflinePart) checkReseal(name string, refuse func(field, rule string)) {
	ids := sealedIDs(p.Schema)
	for id := range ids {
		if p.Reseal[id] == nil {
			refuse(name+"Reseal", fmt.Sprintf("holds no hook for sealed table %q", id))
		}
	}
	for id := range p.Reseal {
		if !ids[id] {
			refuse(name+"Reseal", fmt.Sprintf("holds a hook for %q, no sealed table of the schema", id))
		}
	}
}

// checkInclude refuses an IncludeClearable entry that is unknown, durable
// or repeated.
func (p *OfflinePart) checkInclude(name string, refuse func(field, rule string)) {
	clearable := map[string]bool{}
	for _, t := range p.Schema.Tables() {
		clearable[t.Namespace] = t.Clearable
	}
	for i, ns := range p.IncludeClearable {
		isClearable, declared := clearable[ns]
		switch {
		case !declared:
			refuse(name+"IncludeClearable", fmt.Sprintf("names %q, no namespace of the schema", ns))
		case !isClearable:
			refuse(name+"IncludeClearable", fmt.Sprintf("names %q, a durable namespace", ns))
		case slices.Contains(p.IncludeClearable[:i], ns):
			refuse(name+"IncludeClearable", fmt.Sprintf("names %q twice", ns))
		}
	}
}

// sealedIDs answers the declaration IDs of s's sealed tables.
func sealedIDs(s *bolttable.Schema) map[string]bool {
	ids := map[string]bool{}
	for _, t := range s.Tables() {
		if t.Sealed {
			ids[t.ID] = true
		}
	}
	return ids
}

func absolute(refuse func(field, rule string), field, path string) {
	if !filepath.IsAbs(path) {
		refuse(field, "is not an absolute path")
	}
}

func isApp(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for _, c := range []byte(s) {
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}

func isVersion(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for _, c := range []byte(s) {
		if c < 0x20 || c > 0x7e {
			return false
		}
	}
	return true
}

// recover reads both parts' install marker copies: with product's
// standing the install had committed and is finished, with accounts'
// alone it is abandoned. Then it empties each part's work/.
func (o *Offline) recover() error {
	records, stands, err := o.readMarks()
	if err != nil {
		return err
	}
	if stands[0] || stands[1] {
		if err := o.resolve(records, stands); err != nil {
			return err
		}
	}
	for _, p := range o.parts {
		if err := ops.clearWork(p.lock); err != nil {
			err = fmt.Errorf("snapshot: clear the %s work directory: %w", p.part, err)
			if f := o.finished; f != nil {
				verb := "finished"
				if f.Abandoned {
					verb = "abandoned"
				}
				err = fmt.Errorf("snapshot: %s the interrupted %s %s, then: %w", verb, f.Op, f.ID, err)
			}
			return err
		}
	}
	return nil
}

// resolve finishes or abandons the install the standing marker copies
// record, and keeps its Outcome for Finished.
func (o *Offline) resolve(records [2][]byte, stands [2]bool) error {
	m, err := agreed(records, stands)
	if err != nil {
		return o.damagedMarker(err)
	}
	committed := stands[1]
	if committed {
		err = o.finish(&m)
	} else {
		err = o.abandon()
	}
	if err != nil {
		return err
	}
	o.finished = &Outcome{Op: m.Op, ID: m.ID, Started: m.Started, Abandoned: !committed}
	for _, p := range m.parts() {
		o.finished.Parts = append(o.finished.Parts, PartOutcome{Part: p})
	}
	return nil
}

// readMarks reads each part's marker copy, in part order. A copy
// InstallMark refuses with no system call error, over 4 KiB or failing
// the opened-handle check, is damaged; an I/O failure is not.
func (o *Offline) readMarks() (records [2][]byte, stands [2]bool, err error) {
	for i, p := range o.parts {
		records[i], stands[i], err = ops.installMark(p.lock)
		var fe *bolttable.FileError
		var errno syscall.Errno
		if errors.As(err, &fe) && fe.Check == bolttable.FileInstall && !errors.As(fe.Err, &errno) {
			return records, stands, o.damagedMarker(fmt.Errorf("%w: %w", ErrDamaged, err))
		}
		if err != nil {
			return records, stands, fmt.Errorf("snapshot: read the %s install marker: %w", p.part, err)
		}
	}
	return records, stands, nil
}

func (o *Offline) damagedMarker(err error) error {
	return fmt.Errorf("snapshot: the install markers of %s and %s: %w", o.parts[0].part, o.parts[1].part, err)
}

// agreed decodes the standing copies, which must hold the same bytes.
func agreed(records [2][]byte, stands [2]bool) (marker, error) {
	if stands[0] && stands[1] && !bytes.Equal(records[0], records[1]) {
		return marker{}, damaged("the two copies differ")
	}
	if stands[0] {
		return decodeMarker(records[0])
	}
	return decodeMarker(records[1])
}

// finish installs each staged file m names over its part's live path, in
// part order, removes each live file m's remove names, then clears the
// marker, accounts' copy first. Each step is idempotent, so a crash
// inside it is finished by the next command.
func (o *Offline) finish(m *marker) error {
	for _, p := range o.parts {
		if name, ok := m.Files[p.part]; ok {
			if err := installStaged(p, name); err != nil {
				return fmt.Errorf("snapshot: finish %s: %w", p.part, err)
			}
		}
	}
	for _, p := range o.parts {
		if slices.Contains(m.Remove, p.part) {
			if err := ops.removeLive(p.path); err != nil {
				return fmt.Errorf("snapshot: finish %s: remove: %w", p.part, free(err))
			}
		}
	}
	for _, p := range o.parts {
		if err := ops.clearInstall(p.lock); err != nil {
			return fmt.Errorf("snapshot: finish %s: clear the marker: %w", p.part, err)
		}
	}
	return nil
}

// installStaged installs p's staged file base over its live path through
// Install, which judges what work/ holds. A base work/ no longer holds
// was renamed before the crash. With no DB open and base of WorkFile's
// form, Install's ErrMisuse can only mean a work/ entry that is no
// regular file: damage, not a caller's misuse.
func installStaged(p offlinePart, base string) error {
	err := ops.install(p.lock, base)
	var fe *bolttable.FileError
	switch {
	case errors.As(err, &fe) && fe.Check == bolttable.FileReplace && errors.Is(err, fs.ErrNotExist):
		return nil
	case errors.Is(err, bolttable.ErrMisuse):
		return fmt.Errorf("%w: %s's staged file: %v", ErrDamaged, p.part, err)
	}
	return err
}

// abandon clears the marker of an install that had not committed,
// product's copy first, so accounts' stands until the last.
func (o *Offline) abandon() error {
	for _, p := range slices.Backward(o.parts) {
		if err := ops.clearInstall(p.lock); err != nil {
			return fmt.Errorf("snapshot: abandon %s: clear the marker: %w", p.part, err)
		}
	}
	return nil
}
