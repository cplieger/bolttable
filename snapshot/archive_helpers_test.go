package snapshot

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// rawEntry is one tar entry as its header block encodes it, so a test can
// build archives the writer never makes.
type rawEntry struct {
	name string
	link string
	body []byte
	typ  byte
	// gnu writes the GNU magic in place of the USTAR one.
	gnu bool
}

// regular is a regular file entry.
func regular(name string, body []byte) rawEntry {
	return rawEntry{name: name, body: body, typ: tar.TypeReg}
}

// rawTar is entries as tar blocks, each body padded to a block, followed
// by the two zero blocks that end an archive.
func rawTar(entries ...rawEntry) []byte {
	var b bytes.Buffer
	for _, e := range entries {
		b.Write(headerBlock(&e))
		b.Write(e.body)
		b.Write(make([]byte, (512-len(e.body)%512)%512))
	}
	b.Write(make([]byte, 1024))
	return b.Bytes()
}

// headerBlock is e's 512-byte header in the USTAR layout (POSIX.1-1988),
// or the GNU one with e.gnu.
func headerBlock(e *rawEntry) []byte {
	blk := make([]byte, 512)
	copy(blk[0:100], e.name)
	copy(blk[100:108], "0000600\x00")
	copy(blk[108:116], "0000000\x00")
	copy(blk[116:124], "0000000\x00")
	copy(blk[124:136], fmt.Sprintf("%011o\x00", len(e.body)))
	copy(blk[136:148], fmt.Sprintf("%011o\x00", 0))
	blk[156] = e.typ
	copy(blk[157:257], e.link)
	if e.gnu {
		copy(blk[257:265], "ustar  \x00")
	} else {
		copy(blk[257:263], "ustar\x00")
		copy(blk[263:265], "00")
	}
	copy(blk[148:156], "        ")
	sum := 0
	for _, c := range blk {
		sum += int(c)
	}
	copy(blk[148:156], fmt.Sprintf("%06o\x00 ", sum))
	return blk
}

// paxRecord is one PAX extended header record, "<len> <key>=<value>\n",
// whose length counts itself.
func paxRecord(key, value string) []byte {
	rest := " " + key + "=" + value + "\n"
	n := len(rest) + 1
	for len(strconv.Itoa(n))+len(rest) != n {
		n++
	}
	return []byte(strconv.Itoa(n) + rest)
}

// testParts is a distinct body per part.
func testParts(parts ...string) map[string][]byte {
	m := make(map[string][]byte, len(parts))
	for _, p := range parts {
		m[p] = bytes.Repeat([]byte(p+" file bytes "), 40)
	}
	return m
}

// sealedEntries is a sealed archive of parts under s's keys as entries:
// manifest.json, then each part's entry in partOrder. edit, when not nil,
// changes the manifest before it is sealed.
func sealedEntries(t *testing.T, s *Snapshot, parts map[string][]byte, edit func(m *manifest)) []rawEntry {
	t.Helper()
	m := &manifest{
		Format: manifestFormat, App: s.c.app, AppVersion: s.c.appVersion,
		Created: time.Date(2026, 11, 19, 21, 4, 5, 0, time.UTC), Parts: map[string]partEntry{},
	}
	for part, body := range parts {
		sum := sha256.Sum256(body)
		m.Parts[part] = newPartEntry(part, s.c.part(part).version, s.c.accountsSchema, sum[:])
	}
	if edit != nil {
		edit(m)
	}
	if err := m.seal(fakeKeys{}); err != nil {
		t.Fatal(err)
	}
	raw, err := m.marshal()
	if err != nil {
		t.Fatal(err)
	}
	entries := []rawEntry{regular(entryManifest, raw)}
	for _, part := range partOrder {
		if body, ok := parts[part]; ok {
			entries = append(entries, regular(entryName(part), body))
		}
	}
	return entries
}

// readerFixture is a Snapshot over a fresh fixture whose archive bound is
// maxArchive.
func readerFixture(t *testing.T, maxArchive int64) (*fixture, *Snapshot) {
	t.Helper()
	f := newFixture(t)
	c := f.config(t)
	c.maxArchive = maxArchive
	s, err := newSnapshot(c)
	if err != nil {
		t.Fatal(err)
	}
	return f, s
}

// readUnchanged reads archive for parts, failing t when any file under the
// fixture's tree changed.
func readUnchanged(t *testing.T, f *fixture, s *Snapshot, archive []byte, parts ...string) (*verified, error) {
	t.Helper()
	before := scanTree(t, f.dir)
	v, err := s.readArchive(t.Context(), bytes.NewReader(archive), int64(len(archive)), parts)
	if after := scanTree(t, f.dir); !maps.Equal(before, after) {
		t.Errorf("reading the archive changed the tree:\nbefore %v\nafter  %v", before, after)
	}
	return v, err
}

// scanTree is each file under dir with its mode and the SHA-256 of its
// bytes.
func scanTree(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		line := info.Mode().String()
		if d.Type().IsRegular() {
			b, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(b)
			line += " " + hex.EncodeToString(sum[:])
		}
		out[path] = line
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}
