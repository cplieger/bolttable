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
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/cplieger/go/filesafe"
	"go.etcd.io/bbolt"
)

// FileCheck names what a *FileError refused. Its only values are the File
// constants of this package.
type FileCheck string

// The checks a *FileError names.
const (
	FileLock       FileCheck = "lock file refused"            // <path>.lock: a symlink, not a regular file, not owned, too open, or its directory missing
	FilePrivateDir FileCheck = "private directory refused"    // .<base>.bolttable, its work or its copies directory: not a directory, a symlink, not owned or too open
	FileData       FileCheck = "data path refused"            // the data path: a symlink, not a regular file, not owned or too open; missing at Open or OpenReadOnly (fs.ErrNotExist) or present at Create (fs.ErrExist); or a name bolttable publishes that already exists; or its meta pages could not be made durable at a writable open
	FileSync       FileCheck = "directory sync failed"        // a new name, or the parent of a replaced one, could not be made durable
	FileCleanup    FileCheck = "disposable files not removed" // the work directory could not be read or emptied
	FileReplace    FileCheck = "data file not replaced"       // a compaction's or storecmd's rename over the data path failed, or Install's name is missing from work/
	FileInstall    FileCheck = "install unfinished"           // an install mark stands: a storecmd install was interrupted; the next store command finishes it, or abandons it when it had not committed
)

// FileError reports a file or directory beside a store that bolttable
// refused or could not make durable. It matches ErrFileRefused and unwraps
// to Err, the filesystem's or filesafe's error. Path is the absolute path
// it names; it never holds stored bytes.
type FileError struct {
	Err   error
	Path  string
	Check FileCheck
}

// Error names the check, the path and the cause.
func (e *FileError) Error() string {
	msg := "bolttable: " + string(e.Check) + ": " + e.Path
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Is reports whether target is ErrFileRefused.
func (*FileError) Is(target error) bool { return target == ErrFileRefused }

// Unwrap returns Err.
func (e *FileError) Unwrap() error { return e.Err }

// Lock is the exclusive lease on a store path, held on its lock file
// <path>.lock. A Lock that is no longer reachable releases its lease, so
// keep it while it must hold.
type Lock struct {
	anchor *os.Root
	lease  *filesafe.Lease
	path   string // the absolute data path

	mu       sync.Mutex
	released bool
	adopted  bool // a DB runs under the lease
}

// LockPath takes the exclusive lease on path, creating <path>.lock at 0600
// when absent and never removing it, and waits while another holder has it
// until ctx ends, answering ErrLocked joined with the context's error. path
// follows Open's path rules. The lease excludes every Open, Create and
// LockPath of the same path, in this process and in others, on a local
// filesystem. A read-only open takes no lease, so it does not exclude a
// Lock. A ctx of a transaction tries the lease once, since waiting could
// wait for the caller's own open.
func LockPath(ctx context.Context, path string) (*Lock, error) {
	if !hostLittleEndian() {
		return nil, errBigEndian
	}
	l, err := lockPath(ctx, path, markerOf(ctx) == nil)
	return l, leaseTriedOnce(ctx, err)
}

// TryLockPath is LockPath's single attempt: ErrLocked at once while another
// holder has the lease.
func TryLockPath(path string) (*Lock, error) {
	if !hostLittleEndian() {
		return nil, errBigEndian
	}
	return lockPath(context.Background(), path, false)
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
		return &FileError{Path: l.path + lockSuffix, Check: FileLock, Err: err}
	}
	return nil
}

// adopt binds the Lock to one open of abs: a Lock of another path or a
// released one answers ErrMisuse, one another open runs under ErrLocked.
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

// takeLease takes abs's lease for an open under o: o.Lock adopted, else
// one taken, tried once when o.LockWait is zero or ctx carries a marker
// and else waiting up to o.LockWait bounded by ctx. owned reports a lease
// the caller took and must release.
func takeLease(ctx context.Context, abs string, o *Options) (l *Lock, owned bool, err error) {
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
	l, err = lockPath(wctx, abs, wait)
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

// errBigEndian answers every entry point on a host that is not
// little-endian, before any path is touched: bbolt writes its metadata in
// the host's order and the page checks decode little-endian.
var errBigEndian = fmt.Errorf("bolttable: big-endian host: %w", errors.ErrUnsupported)

// hostLittleEndian reports the host's byte order; tests replace it.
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

// storePath applies the path rules at the call: it makes path absolute and
// refuses with ErrMisuse a path that names no file or whose base name is a
// lock file's, and, for a writable open or a lease, one with a component
// of the form .<anything>.bolttable. Both reserved suffixes fold case.
func storePath(path string, writable bool) (string, error) {
	if path == "" || os.IsPathSeparator(path[len(path)-1]) {
		return "", fmt.Errorf("%w: the store path names no file", ErrMisuse)
	}
	if base := filepath.Base(path); base == "." || base == ".." {
		return "", fmt.Errorf("%w: the store path names no file", ErrMisuse)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("%w: the store path cannot be made absolute: %w", ErrMisuse, err)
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

// isPrivateDirName reports whether name has the form .<anything>.bolttable.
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

// joinRoot answers the path of name inside root.
func joinRoot(root *os.Root, name string) string {
	return filepath.Join(root.Name(), name)
}

// The library bucket and the core's records in it.
var (
	libraryBucket = []byte("bolttable")
	fpKeyName     = []byte("fpkey")
	layoutKeyName = []byte("layout")
)

// fingerprintKey keys a file's fingerprints: born with the file and kept
// in its library bucket, so a fingerprint is stable for one file and its
// copies and unguessable from a log line.
type fingerprintKey [32]byte

// newFingerprintKey draws a file's key and writes it in the birth
// transaction tx.
func newFingerprintKey(tx *bbolt.Tx) (fingerprintKey, error) {
	var k fingerprintKey
	_, _ = rand.Read(k[:])
	lib, err := tx.CreateBucketIfNotExists(libraryBucket)
	if err != nil {
		return k, fmt.Errorf("%w: create the library bucket: %v", ErrInternal, err)
	}
	if err := lib.Put(fpKeyName, k[:]); err != nil {
		return k, fmt.Errorf("%w: write the fingerprint key: %v", ErrInternal, err)
	}
	return k, nil
}

// of answers key's fingerprint: the first 8 bytes, in lowercase hex, of
// HMAC-SHA-256 over the encoded key.
func (k *fingerprintKey) of(key []byte) string {
	mac := hmac.New(sha256.New, k[:])
	mac.Write(key)
	return hex.EncodeToString(mac.Sum(nil)[:8])
}
