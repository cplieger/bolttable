package bolttable

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/cplieger/bolttable/v2/internal/ownedfile"
	"github.com/cplieger/bolttable/v2/internal/pathfree"
	"github.com/cplieger/go/filesafe"
	"github.com/cplieger/go/slogx"
	"go.etcd.io/bbolt"
)

// FileCheck names what a *FileError refused. Its only values are the File
// constants of this package.
type FileCheck string

// The checks a *FileError names.
const (
	FileLock       FileCheck = "lock file refused"            // <path>.lock: a symlink, not a regular file, not owned, or its directory missing
	FilePrivateDir FileCheck = "private directory refused"    // .<base>.bolttable, its work or its copies directory: not a directory, a symlink, not owned, or changed between its check and its open; or a copy that pruning could not remove
	FileData       FileCheck = "data path refused"            // the data path: a symlink, not a regular file or not owned; missing at Open or OpenReadOnly (fs.ErrNotExist) or present at Create (fs.ErrExist); or a name bolttable publishes that already exists; or its meta pages could not be made durable at a writable open
	FileSync       FileCheck = "directory sync failed"        // a new name, or the parent of a replaced one, could not be made durable
	FileCleanup    FileCheck = "disposable files not removed" // the work directory could not be read or emptied
	FileReplace    FileCheck = "data file not replaced"       // a compaction's or storecmd's rename over the data path failed, or Install's name is missing from work/
	FileInstall    FileCheck = "install unfinished"           // an install mark stands: a storecmd install was interrupted; the next store command finishes it, or abandons it when it had not committed
)

// FileError reports a file or directory beside a store that bolttable
// refused or could not make durable. It matches ErrFileRefused and unwraps
// to Err, the filesystem's or filesafe's error with the operating
// system's path errors reduced to their errno, so errors.Is still matches
// fs.ErrNotExist, the errno and filesafe's sentinels. Neither its text nor
// any error below it names a path; Path names a file bolttable derived.
type FileError struct {
	Err   error
	Check FileCheck
	path  string
	step  string // Use fixed text because Error renders this verbatim.
}

// Path answers the file the refusal names when bolttable derived it, as a
// path relative to the data file's directory, such as app.db.lock or
// .app.db.bolttable/work; it is empty for the data file and its directory,
// which the caller named.
func (e *FileError) Path() string { return e.path }

// Error names the check, the step that failed where one is named, and
// the cause's reason, never a path.
func (e *FileError) Error() string {
	msg := "bolttable: " + string(e.Check)
	if e.step != "" {
		msg += ": " + e.step
	}
	if r := reasonOf(e.Err); r != "" {
		msg += ": " + r
	}
	return msg
}

// Is reports whether target is ErrFileRefused.
func (*FileError) Is(target error) bool { return target == ErrFileRefused }

// Unwrap returns Err.
func (e *FileError) Unwrap() error { return e.Err }

// Path returns this argument verbatim. Pass a derived path relative to
// the data directory, or "" for that directory and the data file.
func fileError(check FileCheck, path string, err error) *FileError {
	return &FileError{Check: check, path: path, Err: free(err)}
}

// Pass no text exceptions to pathfree.Free because foreign errors can name paths.
func free(err error) error { return pathfree.Free(err, freeSentinels, nil) }

// Projection keeps these errors as themselves. A wrapped one left out
// projects to the sentinels it wraps and loses its own fixed text.
var freeSentinels = []error{
	ErrClosed, ErrTxDone, ErrReentrant, ErrCommit, ErrCommitUnknown, ErrWriteFenced,
	ErrFormat, ErrNewerBuild, ErrCorrupt, ErrCallback, ErrConflict, ErrExists, ErrNotFound,
	ErrEmptyKey, ErrTooLarge, ErrCounterRange, ErrMisuse, ErrCloseFailed, ErrInternal,
	ErrLocked, ErrInvalidFile, ErrReadFault, ErrFileRefused, ErrUpgrade, ErrUpgradeBlocked,
	ErrUpgradePending, ErrSequenceExhausted, ErrNoOp, ErrNoSpace, ErrClearUnacknowledged,
	errNotDurable, errMarkTooLarge, errAfterMetaFault, errAbandoned, errFileAskedAgain,
	ownedfile.ErrRefused,
}

// Give these reasons priority because an accompanying errno can obscure
// the actual refusal.
var reasons = []struct {
	err    error
	reason string
}{
	{errNotDurable, errNotDurable.Error()},
	{errMarkTooLarge, errMarkTooLarge.Error()},
	{filesafe.ErrSymlinkTarget, "a symlink"},
	{filesafe.ErrNotRegular, "not a regular file"},
	{filesafe.ErrNotDirectory, "not a directory"},
	{filesafe.ErrNotOwned, "not owned by the effective uid"},
	{filesafe.ErrModeNotStored, "the filesystem did not store the mode"},
	{filesafe.ErrLeaseHeld, "lease held by another holder"},
	{filesafe.ErrRaced, "changed between the check and the open"},
	{filesafe.ErrUnsafePath, "unsafe path"},
}

var ownedReasons = map[ownedfile.Check]string{
	ownedfile.CheckSymlink: "a symlink",
	ownedfile.CheckRegular: "not a regular file",
	ownedfile.CheckOwner:   "not owned by the effective uid",
}

// laterReasons are fixed phrases for the causes an errno names better.
var laterReasons = []struct {
	err    error
	reason string
}{
	{context.Canceled, "canceled"},
	{context.DeadlineExceeded, "context deadline exceeded"},
	{fs.ErrNotExist, "not found"},
	{fs.ErrPermission, "permission denied"},
	{fs.ErrExist, "already exists"},
	{fs.ErrClosed, "file already closed"},
}

// Use fixed phrases because cause text can contain a path.
// slogx.Reason owns errno rendering.
func reasonOf(err error) string {
	if err == nil {
		return ""
	}
	for _, r := range reasons {
		if errors.Is(err, r.err) {
			return r.reason
		}
	}
	if oe, ok := errors.AsType[*ownedfile.Error](err); ok && ownedReasons[oe.Check] != "" {
		return ownedReasons[oe.Check]
	}
	if r := slogx.Reason(err); r != "" {
		return r
	}
	for _, r := range laterReasons {
		if errors.Is(err, r.err) {
			return r.reason
		}
	}
	return ""
}

// Keep rel relative to the data directory, empty for that directory,
// so refusals can name derived files without exposing the anchor path.
type dirRoot struct {
	*os.Root
	rel string
}

func dataDir(anchor *os.Root) dirRoot { return dirRoot{Root: anchor} }

func (d dirRoot) path(name string) string {
	if name == "." {
		return d.rel
	}
	return filepath.Join(d.rel, name)
}

func (d dirRoot) openRoot(name string) (dirRoot, error) {
	r, err := d.OpenRoot(name)
	return dirRoot{Root: r, rel: d.path(name)}, err
}

// Lock is the exclusive lease on a store path, held on its lock file
// <path>.lock. A Lock that is no longer reachable releases its lease, so
// keep it while it must hold.
type Lock struct {
	anchor *os.Root
	lease  *filesafe.Lease
	logger *slog.Logger
	path   string // the absolute data path

	mu       sync.Mutex
	released bool
	adopted  bool // blocks Release during DB, Live, or layout rewrite use
}

// LockPath takes the exclusive lease on path, creating <path>.lock at 0600
// when absent and never removing it, and waits while another holder has it
// until ctx ends, answering ErrLocked joined with the context's error; a
// ctx of a transaction tries once. path follows Open's path rules. The
// lease excludes every other LockPath and every writable open of the path
// but one given the Lock as Options.Lock, in any process, on a local
// filesystem; a read-only open takes none. The Lock's calls write their
// events to logger, a nil one resolved to slog.Default when it is taken.
func LockPath(ctx context.Context, path string, logger *slog.Logger) (*Lock, error) {
	if !hostLittleEndian() {
		return nil, errBigEndian
	}
	l, err := lockPath(ctx, path, markerOf(ctx) == nil, logger)
	return l, leaseTriedOnce(ctx, err)
}

// TryLockPath is LockPath's single attempt, with its lease and logger:
// ErrLocked at once while another holder has the lease.
func TryLockPath(path string, logger *slog.Logger) (*Lock, error) {
	if !hostLittleEndian() {
		return nil, errBigEndian
	}
	return lockPath(context.Background(), path, false, logger)
}

// Release releases the lease. A second Release returns nil. While an open
// DB runs under the Lock or a Live holds it, Release answers ErrMisuse and
// the lease stays held. A Live holds an adopted Lock until its terminal
// Close (one answering nil or the engine close's error) and holds nothing
// after it, so Release then succeeds; a Close whose deadline passes in
// the drain (a *DrainError) keeps the handle serving and the Lock held.
func (l *Lock) Release() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	if l.adopted {
		return fmt.Errorf("%w: a DB runs under the Lock", ErrMisuse)
	}
	l.released = true
	err := l.lease.Close()
	if cerr := l.anchor.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fileError(FileLock, filepath.Base(l.path)+lockSuffix, err)
	}
	return nil
}

func (l *Lock) adopt(abs string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case l.released:
		return fmt.Errorf("%w: Options.Lock is released", ErrMisuse)
	case l.path != abs:
		return fmt.Errorf("%w: Options.Lock holds another path", ErrMisuse)
	case l.adopted:
		return fmt.Errorf("%w: another DB or Live runs under Options.Lock", ErrLocked)
	}
	l.adopted = true
	return nil
}

// With no supplied lock, try once from a transaction or callback to
// avoid waiting on the caller's own lease. owned marks a lease the
// caller must release.
func takeLease(ctx context.Context, abs string, o *Options, lg *slog.Logger) (l *Lock, owned bool, err error) {
	if o.Lock != nil {
		if aerr := o.Lock.adopt(abs); aerr != nil {
			return nil, false, aerr
		}
		return o.Lock, false, nil
	}
	wctx, wait := ctx, o.LockWait > 0 && markerOf(ctx) == nil
	if wait {
		var cancel context.CancelFunc
		wctx, cancel = context.WithTimeout(ctx, o.LockWait)
		defer cancel()
	}
	l, err = lockPath(wctx, abs, wait, lg)
	if err != nil {
		return nil, false, leaseTriedOnce(ctx, err)
	}
	if err := l.adopt(abs); err != nil {
		_ = l.Release()
		return nil, false, err
	}
	return l, true, nil
}

// unadopt ends the open's binding, so Release can release the lease.
func (l *Lock) unadopt() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.adopted = false
}

// See pagecheck.go for the bbolt v1.5.1 byte-order dependency.
var errBigEndian = fmt.Errorf("bolttable: big-endian host: %w", errors.ErrUnsupported)

// A variable so tests can exercise the byte-order refusal.
var hostLittleEndian = func() bool {
	var b [2]byte
	binary.NativeEndian.PutUint16(b[:], 1)
	return b[0] == 1
}

const (
	lockSuffix      = ".lock"
	privateDirTail  = ".bolttable"
	reservedMinimum = len(".x" + privateDirTail)
)

func storePath(path string, writable bool) (string, error) {
	if path == "" || os.IsPathSeparator(path[len(path)-1]) {
		return "", fmt.Errorf("%w: the store path names no file", ErrMisuse)
	}
	if base := filepath.Base(path); base == "." || base == ".." {
		return "", fmt.Errorf("%w: the store path names no file", ErrMisuse)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("%w: the store path cannot be made absolute: %w", ErrMisuse, free(err))
	}
	if hasFoldedSuffix(filepath.Base(abs), lockSuffix) {
		return "", fmt.Errorf("%w: the store path is a lock file's name", ErrMisuse)
	}
	if writable {
		for c := range strings.SplitSeq(abs, string(filepath.Separator)) {
			if isPrivateDirName(c) {
				return "", fmt.Errorf("%w: the store path is inside a private directory", ErrMisuse)
			}
		}
	}
	return abs, nil
}

func isPrivateDirName(name string) bool {
	return strings.HasPrefix(name, ".") && len([]rune(name)) >= reservedMinimum && hasFoldedSuffix(name, privateDirTail)
}

// hasFoldedSuffix compares name's last runes with the ASCII suffix under
// Unicode case folding, so U+212A matches k.
func hasFoldedSuffix(name, suffix string) bool {
	r := []rune(name)
	n := len(suffix)
	return len(r) >= n && strings.EqualFold(string(r[len(r)-n:]), suffix)
}

func joinRoot(root *os.Root, name string) string {
	return filepath.Join(root.Name(), name)
}

// The library bucket and the core's records in it.
var (
	libraryBucket = []byte(libraryName)
	fpKeyName     = []byte(LibraryFingerprintKey)
	layoutKeyName = []byte(LibraryLayout)
)

// Key the digest so a log line carries no plain hash of the row key.
type fingerprintKey [32]byte

func newFingerprintKey(tx *bbolt.Tx) (fingerprintKey, error) {
	var k fingerprintKey
	_, _ = rand.Read(k[:])
	lib, err := tx.CreateBucketIfNotExists(libraryBucket)
	if err != nil {
		return k, engineFault("create the library bucket", err)
	}
	if err := lib.Put(fpKeyName, k[:]); err != nil {
		return k, engineFault("write the fingerprint key", err)
	}
	return k, nil
}

func (k *fingerprintKey) of(key []byte) string {
	mac := hmac.New(sha256.New, k[:])
	mac.Write(key)
	return hex.EncodeToString(mac.Sum(nil)[:8])
}
