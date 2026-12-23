package bolttable_test

import (
	"encoding/binary"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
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

func effective(entries []aclEntry, tag uint16, id uint32) uint16 {
	mask := uint16(7)
	if i := slices.IndexFunc(entries, func(e aclEntry) bool { return e.tag == aclMask }); i >= 0 {
		mask = entries[i].perm
	}
	i := slices.IndexFunc(entries, func(e aclEntry) bool { return e.tag == tag && (id == aclNoID || e.id == id) })
	if i < 0 {
		return 0
	}
	if tag == aclOther {
		return entries[i].perm
	}
	return entries[i].perm & mask
}

// granted answers the rights entries give anyone but the owner.
func granted(entries []aclEntry) uint16 {
	var g uint16
	for _, e := range entries {
		if e.tag != aclUserObj && e.tag != aclMask {
			g |= effective(entries, e.tag, e.id)
		}
	}
	return g
}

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

// aclFixture is the other user and group a test's default ACLs grant.
type aclFixture struct{ user, group uint32 }

// grantAll gives dir a default ACL granting everything to the fixture's
// user and group, the owning group and everyone, then creates a file and
// a folder there to prove the grants are inherited: a filesystem can keep
// the attribute without applying it.
func (a aclFixture) grantAll(t *testing.T, dir string) {
	t.Helper()
	acl := encodeACL(
		aclEntry{aclUserObj, 7, aclNoID}, aclEntry{aclUser, 7, a.user}, aclEntry{aclGroupObj, 7, aclNoID},
		aclEntry{aclGroup, 7, a.group}, aclEntry{aclMask, 7, aclNoID}, aclEntry{aclOther, 7, aclNoID},
	)
	if err := unix.Setxattr(dir, "system.posix_acl_default", acl, 0); err != nil {
		t.Fatalf("the default ACL of %s: %v", filepath.Base(dir), err)
	}
	for _, c := range []struct {
		create func(path string) error
		want   uint16
	}{
		{func(p string) error { return os.WriteFile(p, nil, 0o666) }, 6},
		{func(p string) error { return os.Mkdir(p, 0o777) }, 7},
	} {
		control := filepath.Join(dir, "control")
		if err := c.create(control); err != nil {
			t.Fatal(err)
		}
		entries := accessACL(t, control)
		for _, who := range []struct {
			tag uint16
			id  uint32
		}{{aclUser, a.user}, {aclGroup, a.group}, {aclGroupObj, aclNoID}, {aclOther, aclNoID}} {
			if got := effective(entries, who.tag, who.id); got != c.want {
				t.Fatalf("a control in %s gives ACL entry %#x the rights %o, want %o: the default ACL is not in force", filepath.Base(dir), who.tag, got, c.want)
			}
		}
		if err := os.Remove(control); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStoreFilesStayOwnerOnlyWithDefaultACL(t *testing.T) {
	for _, c := range []struct {
		before func(t *testing.T, a aclFixture, dir, private string)
		name   string
	}{
		{name: "on the store's folder", before: func(t *testing.T, a aclFixture, dir, _ string) { a.grantAll(t, dir) }},
		{name: "on an existing private directory", before: func(t *testing.T, a aclFixture, _, private string) {
			mkdirOwnerOnly(t, private)
			a.grantAll(t, private)
		}},
		{name: "on an existing work folder", before: func(t *testing.T, a aclFixture, _, private string) {
			mkdirOwnerOnly(t, private)
			mkdirOwnerOnly(t, filepath.Join(private, "work"))
			a.grantAll(t, filepath.Join(private, "work"))
		}},
	} {
		t.Run(c.name, func(t *testing.T) { storeUnderDefaultACL(t, c.before) })
	}
}

func mkdirOwnerOnly(t *testing.T, dir string) {
	t.Helper()
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
}

func storeUnderDefaultACL(t *testing.T, before func(t *testing.T, a aclFixture, dir, private string)) {
	dir, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	probe := []byte("\x02\x00\x00\x00\x01\x00\x07\x00\xff\xff\xff\xff\x04\x00\x00\x00\xff\xff\xff\xff\x20\x00\x00\x00\xff\xff\xff\xff")
	if err := unix.Setxattr(dir, "system.posix_acl_default", probe, 0); errors.Is(err, unix.EOPNOTSUPP) {
		t.Skipf("the test folder's filesystem keeps no POSIX ACL (%v), so no default ACL can be inherited there", err)
	} else if err != nil {
		t.Fatal(err)
	}
	if err := unix.Removexattr(dir, "system.posix_acl_default"); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, _ := info.Sys().(*syscall.Stat_t)
	a := aclFixture{user: st.Uid + 1, group: st.Gid + 1}
	path, private := filepath.Join(dir, "x.db"), filepath.Join(dir, ".x.db.bolttable")
	before(t, a, dir, private)
	installed := bolttable.EnforceMode()
	var seen []uint64
	t.Cleanup(bolttable.SetEnforceMode(func(f *os.File, mode os.FileMode) (os.FileMode, error) {
		info, err := f.Stat()
		if err != nil {
			t.Error(err)
			return installed(f, mode)
		}
		if st, ok := info.Sys().(*syscall.Stat_t); ok {
			seen = append(seen, st.Ino)
		}
		if info.Mode().Perm() != 0o600 {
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
		return installed(f, mode)
	}))
	seenAt := func(p string) {
		t.Helper()
		info, err := os.Lstat(p)
		if err != nil {
			t.Fatal(err)
		}
		if st, ok := info.Sys().(*syscall.Stat_t); !ok || !slices.Contains(seen, st.Ino) {
			t.Errorf("%s was published without its mode checked when it was created", filepath.Base(p))
		}
	}
	rec, logger := newRecorder()
	o := bolttable.Options{Name: "app", Logger: logger}
	cl := clearable()
	s, tables := cl.declare(t)
	db, err := bolttable.Create(t.Context(), path, s, o, nil)
	if err != nil {
		t.Fatal(err)
	}
	seenAt(path)
	if err := update(t, db, func(tx *bolttable.Tx) error {
		return tables["app.t"].(*bolttable.Table[uint64, row]).Put(tx, 1, &row{N: 1})
	}); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	copies := filepath.Join(private, "copies")
	db, err = bolttable.Open(t.Context(), path, revised(cl, "app.t", "b").schema(t), o)
	if err != nil {
		t.Fatal(err)
	}
	upgradeCopy := db.UpgradeReport().Copy
	closeDB(t, db)
	wantCopy(t, upgradeCopy, copies, regexp.MustCompile(`^old-[0-9]+$`))
	l := holdLock(t, path, logger)
	taken := takeCopy(t, l, gen)
	wantCopy(t, taken.Path, copies, regexp.MustCompile(`^old-[0-9]+-`+regexp.QuoteMeta(gen)+`$`))
	if taken.Path == upgradeCopy {
		t.Errorf("TakeCopy published the upgrade copy's name %s", filepath.Base(upgradeCopy))
	}
	if err := l.MarkInstall([]byte("mark")); err != nil {
		t.Fatal(err)
	}
	seenAt(filepath.Join(private, "install.mark"))
	if err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == dir {
			return err
		}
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
	for _, want := range []struct {
		path string
		dir  bool
	}{
		{path, false},
		{path + ".lock", false},
		{private, true},
		{filepath.Join(private, "work"), true},
		{copies, true},
		{upgradeCopy, false},
		{taken.Path, false},
		{filepath.Join(private, "install.mark"), false},
	} {
		info, err := os.Lstat(want.path)
		if err != nil || info.IsDir() != want.dir || (!want.dir && !info.Mode().IsRegular()) {
			t.Errorf("%s: %v, want a regular file or, for a folder, a directory (folder %v)", filepath.Base(want.path), err, want.dir)
		}
	}
	for _, r := range rec.all() {
		if r.Message == "bolttable.file.reachable" {
			t.Errorf("a reach warning: %v", attrs(r))
		}
	}
}

func wantCopy(t *testing.T, path, copies string, name *regexp.Regexp) {
	t.Helper()
	if filepath.Dir(path) != copies || !name.MatchString(filepath.Base(path)) {
		t.Fatalf("a copy at %q, want a name matching %s in copies/", filepath.Base(path), name)
	}
	if info, err := os.Lstat(path); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("the copy %s: %v, want a regular file", filepath.Base(path), err)
	}
}
