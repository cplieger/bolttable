package bolttable_test

import (
	"encoding/binary"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
	gofilesafe "github.com/cplieger/go/filesafe"
	"golang.org/x/sys/unix"
)

// The POSIX ACL extended attribute's layout:
// https://github.com/torvalds/linux/blob/master/include/uapi/linux/posix_acl_xattr.h
const (
	aclVersion  = 2
	aclUserObj  = 0x01
	aclUser     = 0x02
	aclGroupObj = 0x04
	aclGroup    = 0x08
	aclMask     = 0x10
	aclOther    = 0x20
	aclNoID     = 0xffffffff
)

type aclEntry struct {
	tag, perm uint16
	id        uint32
}

func encodeACL(entries ...aclEntry) []byte {
	b := binary.LittleEndian.AppendUint32(nil, aclVersion)
	for _, e := range entries {
		b = binary.LittleEndian.AppendUint16(b, e.tag)
		b = binary.LittleEndian.AppendUint16(b, e.perm)
		b = binary.LittleEndian.AppendUint32(b, e.id)
	}
	return b
}

func decodeACL(t *testing.T, what string, b []byte) []aclEntry {
	t.Helper()
	if len(b) < 4 || binary.LittleEndian.Uint32(b) != aclVersion || (len(b)-4)%8 != 0 {
		t.Fatalf("the access ACL of %s, %d bytes, does not decode", what, len(b))
	}
	var out []aclEntry
	for b = b[4:]; len(b) > 0; b = b[8:] {
		out = append(out, aclEntry{tag: binary.LittleEndian.Uint16(b), perm: binary.LittleEndian.Uint16(b[2:]), id: binary.LittleEndian.Uint32(b[4:])})
	}
	return out
}

// granted answers the rights entries give anyone but the owner: each
// named entry and the owning group limited by the mask, and other.
func granted(entries []aclEntry) uint16 {
	mask := uint16(7)
	if i := slices.IndexFunc(entries, func(e aclEntry) bool { return e.tag == aclMask }); i >= 0 {
		mask = entries[i].perm
	}
	var g uint16
	for _, e := range entries {
		switch e.tag {
		case aclUser, aclGroupObj, aclGroup:
			g |= e.perm & mask
		case aclOther:
			g |= e.perm
		}
	}
	return g
}

// accessACL answers path's access ACL, none when it holds only mode bits.
func accessACL(t *testing.T, path string) []aclEntry {
	t.Helper()
	b := make([]byte, 256)
	n, err := unix.Lgetxattr(path, "system.posix_acl_access", b)
	switch {
	case errors.Is(err, unix.ENODATA):
		return nil
	case err != nil:
		t.Fatalf("the access ACL of %s: %v", filepath.Base(path), err)
	}
	return decodeACL(t, filepath.Base(path), b[:n])
}

func setDefaultACL(t *testing.T, dir string, entries ...aclEntry) error {
	t.Helper()
	return unix.Setxattr(dir, "system.posix_acl_default", encodeACL(entries...), 0)
}

// grantAll gives dir a default ACL that grants another user, another
// group, the owning group and everyone everything, and proves that a file
// created there with a permissive mode inherits a grant.
func grantAll(t *testing.T, dir string) {
	t.Helper()
	if err := setDefaultACL(t, dir,
		aclEntry{aclUserObj, 7, aclNoID}, aclEntry{aclUser, 7, uint32(os.Getuid()) + 1}, aclEntry{aclGroupObj, 7, aclNoID},
		aclEntry{aclGroup, 7, uint32(os.Getgid()) + 1}, aclEntry{aclMask, 7, aclNoID}, aclEntry{aclOther, 7, aclNoID},
	); err != nil {
		t.Fatalf("the default ACL of %s: %v", filepath.Base(dir), err)
	}
	control := filepath.Join(dir, "control")
	f, err := os.OpenFile(control, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if granted(accessACL(t, control)) == 0 {
		t.Fatalf("a 0666 file in %s inherits no grant, so the default ACL is not in force there", filepath.Base(dir))
	}
	if err := os.Remove(control); err != nil {
		t.Fatal(err)
	}
}

func TestStoreFilesStayOwnerOnlyWithDefaultACL(t *testing.T) {
	dir := t.TempDir()
	probe := filepath.Join(dir, "probe")
	if err := os.Mkdir(probe, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := setDefaultACL(t, probe, aclEntry{aclUserObj, 7, aclNoID}, aclEntry{aclGroupObj, 0, aclNoID}, aclEntry{aclOther, 0, aclNoID}); errors.Is(err, unix.EOPNOTSUPP) {
		t.Skipf("the test folder's filesystem keeps no POSIX ACL (%v), so no default ACL can be inherited there", err)
	} else if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(probe); err != nil {
		t.Fatal(err)
	}
	grantAll(t, dir)
	t.Cleanup(bolttable.SetEnforceMode(func(f *os.File, mode os.FileMode) (os.FileMode, error) {
		info, err := f.Stat()
		if err != nil {
			t.Error(err)
		} else if info.Mode().Perm() != 0o600 {
			t.Errorf("%s was created with mode %v, want 0600 before its mode is enforced", info.Name(), info.Mode().Perm())
		}
		b := make([]byte, 256)
		if n, err := unix.Fgetxattr(int(f.Fd()), "system.posix_acl_access", b); err == nil {
			if g := granted(decodeACL(t, info.Name(), b[:n])); g != 0 {
				t.Errorf("%s was created granting %o through its ACL", info.Name(), g)
			}
		} else if !errors.Is(err, unix.ENODATA) {
			t.Error(err)
		}
		return gofilesafe.EnforceMode(f, mode)
	}))
	rec, logger := newRecorder()
	o := bolttable.Options{Name: "app", Logger: logger}
	cl := clearable()
	path := filepath.Join(dir, "x.db")
	db, err := bolttable.Create(t.Context(), path, cl.schema(t), o, nil)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	private := filepath.Join(dir, ".x.db.bolttable")
	grantAll(t, private)
	grantAll(t, filepath.Join(private, "work"))
	db, err = bolttable.Open(t.Context(), path, revised(cl, "app.t", "b").schema(t), o)
	if err != nil {
		t.Fatal(err)
	}
	upgradeCopy := db.UpgradeReport().Copy
	closeDB(t, db)
	l := holdLock(t, path, logger)
	taken := takeCopy(t, l, gen)
	if err := l.MarkInstall([]byte("mark")); err != nil {
		t.Fatal(err)
	}
	var names []string
	if err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == dir {
			return err
		}
		names = append(names, p)
		info, err := d.Info()
		if err != nil {
			return err
		}
		want := fs.FileMode(0o600)
		if d.IsDir() {
			want = 0o700
		}
		if info.Mode().Perm() != want {
			t.Errorf("%s has mode %v, want %v", filepath.Base(p), info.Mode().Perm(), want)
		}
		if g := granted(accessACL(t, p)); g != 0 {
			t.Errorf("%s grants %o through its ACL", filepath.Base(p), g)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		path, path + ".lock", private, filepath.Join(private, "work"), filepath.Join(private, "copies"),
		upgradeCopy, taken.Path, filepath.Join(private, "install.mark"),
	} {
		if want == "" || !slices.Contains(names, want) {
			t.Errorf("%q is not among the names the store made", filepath.Base(want))
		}
	}
	for _, r := range rec.all() {
		if r.Message == "bolttable.file.reachable" {
			t.Errorf("a reach warning: %v", attrs(r))
		}
	}
}
