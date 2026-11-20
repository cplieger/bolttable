package snapshot

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// readerCodes are the codes a refused archive answers.
var readerCodes = []string{codeInvalid, codeKeyMismatch, codeSchemaMismatch, codePartMissing}

// FuzzArchiveReader_admitsOnlyNamed: whatever the bytes and the chosen
// parts, the reader refuses the archive with one of the format's codes or
// admits one whose raw headers, read without archive/tar, are manifest.json
// first and then only the parts the manifest lists, each once, as plain
// USTAR entries ending in exactly two zero blocks, each chosen part's span
// holding its entry's body. Nothing under the fixture's tree changes.
func FuzzArchiveReader_admitsOnlyNamed(f *testing.F) {
	fx, s := readerFixture(f, 1<<20)
	all := testParts(partData, partSettings, partAccounts)
	sealed := func() []rawEntry { return sealedEntries(f, s, all, nil) }
	for _, mix := range exportMixes {
		var mask uint8
		for i, part := range partOrder {
			if slices.Contains(mix, part) {
				mask |= 1 << i
			}
		}
		f.Add(rawTar(sealedEntries(f, s, testParts(mix...), nil)...), mask)
	}
	for _, edit := range []func(e []rawEntry) []rawEntry{
		// A PAX record renaming the entry after it.
		func(e []rawEntry) []rawEntry {
			name := e[1].name
			e[1].name = "other"
			return slices.Insert(e, 1, rawEntry{name: "pax", typ: tar.TypeXHeader, body: paxRecord("path", name)})
		},
		func(e []rawEntry) []rawEntry {
			return slices.Insert(e, 1, rawEntry{name: "pax", typ: tar.TypeXHeader, body: paxRecord("path", entryName(partAccounts))})
		},
		func(e []rawEntry) []rawEntry {
			return slices.Insert(e, 2, rawEntry{name: "pax", typ: tar.TypeXHeader, body: paxRecord("linkpath", "../sealing.key")})
		},
		// A PAX record the format admits.
		func(e []rawEntry) []rawEntry {
			return slices.Insert(e, 3, rawEntry{name: "pax", typ: tar.TypeXHeader, body: paxRecord("mtime", "1700000000")})
		},
		// A GNU long name for the entry after it.
		func(e []rawEntry) []rawEntry {
			name := e[1].name
			e[1].name, e[1].gnu = "x", true
			return slices.Insert(e, 1, rawEntry{name: "././@LongLink", typ: tar.TypeGNULongName, body: []byte(name + "\x00"), gnu: true})
		},
		func(e []rawEntry) []rawEntry { e[2].gnu = true; return e },
		// The legacy regular type.
		func(e []rawEntry) []rawEntry { e[1].typ = 0; return e },
		func(e []rawEntry) []rawEntry { e[0], e[1] = e[1], e[0]; return e },
		func(e []rawEntry) []rawEntry { return append(e, regular(entryName(partData), []byte("again"))) },
		func(e []rawEntry) []rawEntry { return append(e, e[3]) },
		func(e []rawEntry) []rawEntry { e[3].link = "../sealing.key"; return e },
		func(e []rawEntry) []rawEntry { return append(e, regular("../sealing.key", []byte("key"))) },
		func(e []rawEntry) []rawEntry {
			e[3].typ, e[3].link, e[3].body = tar.TypeSymlink, "../sealing.key", nil
			return e
		},
		func(e []rawEntry) []rawEntry { e[1].name = "./" + e[1].name; return e },
		func(e []rawEntry) []rawEntry { return e[:2] },
	} {
		f.Add(rawTar(edit(sealed())...), uint8(0))
	}
	unlisted := append(sealedEntries(f, s, testParts(partData), nil), regular(entryName(partSettings), all[partSettings]))
	f.Add(rawTar(unlisted...), uint8(4))
	valid := rawTar(sealed()...)
	f.Add(append(slices.Clone(valid), make([]byte, 512)...), uint8(0))
	f.Add(append(slices.Clone(valid), "junk"...), uint8(0))
	f.Add(valid[:len(valid)-512], uint8(0))
	f.Add([]byte{}, uint8(0))
	before := scanTree(f, fx.dir)
	f.Fuzz(func(t *testing.T, archive []byte, mask uint8) {
		parts := chosenParts(mask)
		v, err := s.readArchive(t.Context(), bytes.NewReader(archive), int64(len(archive)), parts)
		if after := scanTree(t, fx.dir); !maps.Equal(before, after) {
			t.Fatalf("reading the archive changed the tree:\nbefore %v\nafter  %v", before, after)
		}
		if err != nil {
			var r *refusal
			if !errors.As(err, &r) || !slices.Contains(readerCodes, r.Code) {
				t.Fatalf("readArchive = %v, want a refusal with one of %q", err, readerCodes)
			}
			return
		}
		entries, err := walkUSTAR(archive)
		if err != nil {
			t.Fatalf("admitted an archive the format does not name: %v", err)
		}
		if len(entries) == 0 || entries[0].name != entryManifest {
			t.Fatalf("admitted entries %v, want %s first", entries, entryManifest)
		}
		bodies := map[string]walkedEntry{}
		for _, e := range entries[1:] {
			part, ok := strings.CutSuffix(e.name, ".db")
			if !ok || !slices.Contains(partOrder[:], part) {
				t.Fatalf("admitted the entry %q", e.name)
			}
			if _, dup := bodies[part]; dup {
				t.Fatalf("admitted %q twice", e.name)
			}
			bodies[part] = e
		}
		if got, listed := slices.Sorted(maps.Keys(bodies)), slices.Sorted(maps.Keys(v.manifest.Parts)); !slices.Equal(got, listed) {
			t.Fatalf("admitted part entries %q, the manifest lists %q", got, listed)
		}
		if want, _ := swapOrder(parts); !slices.Equal(v.parts, want) {
			t.Fatalf("verified parts %q, chosen %q", v.parts, want)
		}
		for _, part := range v.parts {
			e, ok := bodies[part]
			if !ok {
				t.Fatalf("admitted the chosen part %s with no entry", part)
			}
			if sp := v.spans[part]; sp.offset != e.offset || sp.size != e.size {
				t.Fatalf("%s span = %+v, its entry's body is at %d for %d bytes", part, sp, e.offset, e.size)
			}
			sum := sha256.Sum256(archive[e.offset : e.offset+e.size])
			if got := hex.EncodeToString(sum[:]); got != v.manifest.Parts[part].SHA256 {
				t.Fatalf("%s body hashes to %s, the manifest says %s", part, got, v.manifest.Parts[part].SHA256)
			}
		}
	})
}

// chosenParts is the parts mask's low three bits choose, every part for
// none.
func chosenParts(mask uint8) []string {
	var parts []string
	for i, part := range partOrder {
		if mask&(1<<i) != 0 {
			parts = append(parts, part)
		}
	}
	if len(parts) == 0 {
		return partOrder[:]
	}
	return parts
}

// walkedEntry is one entry walkUSTAR found: its name and its body's place.
type walkedEntry struct {
	name         string
	offset, size int64
}

// walkUSTAR reads b's header blocks as POSIX.1-2001 lays them out, without
// archive/tar: each entry a regular file in a USTAR header, optionally
// after PAX extended headers carrying no name, link or sparse record,
// with no link name, and the archive ending in exactly two zero blocks.
func walkUSTAR(b []byte) ([]walkedEntry, error) {
	var out []walkedEntry
	var pax map[string]string
	for pos := int64(0); ; {
		if int64(len(b))-pos < 512 {
			return nil, fmt.Errorf("no header block at %d", pos)
		}
		blk := b[pos : pos+512]
		if !slices.ContainsFunc(blk, func(c byte) bool { return c != 0 }) {
			switch {
			case pax != nil:
				return nil, errors.New("a PAX header before the end")
			case int64(len(b))-pos != 1024 || slices.ContainsFunc(b[pos:], func(c byte) bool { return c != 0 }):
				return nil, fmt.Errorf("the end at %d is not exactly two zero blocks", pos)
			}
			return out, nil
		}
		if string(blk[257:263]) != "ustar\x00" || string(blk[263:265]) != "00" || string(blk[508:512]) == "tar\x00" {
			return nil, fmt.Errorf("the header at %d is not USTAR", pos)
		}
		size, err := strconv.ParseInt(strings.Trim(string(blk[124:136]), " \x00"), 8, 64)
		if err != nil {
			return nil, fmt.Errorf("the header at %d: size: %w", pos, err)
		}
		name := cString(blk[0:100])
		if prefix := cString(blk[345:500]); prefix != "" {
			name = prefix + "/" + name
		}
		body := pos + 512
		if size < 0 || size > int64(len(b))-body {
			return nil, fmt.Errorf("the header at %d: size %d past the end", pos, size)
		}
		switch blk[156] {
		case tar.TypeXHeader:
			if pax, err = paxRecords(b[body : body+size]); err != nil {
				return nil, fmt.Errorf("the PAX header at %d: %w", pos, err)
			}
		case tar.TypeReg, 0:
			if link := cString(blk[157:257]); link != "" {
				return nil, fmt.Errorf("%q has the link name %q", name, link)
			}
			if v, ok := pax["size"]; ok {
				if size, err = strconv.ParseInt(v, 10, 64); err != nil || size < 0 || size > int64(len(b))-body {
					return nil, fmt.Errorf("%q: PAX size %q", name, v)
				}
			}
			out = append(out, walkedEntry{name: name, offset: body, size: size})
			pax = nil
		default:
			return nil, fmt.Errorf("%q has the type %q", name, blk[156])
		}
		pos = body + (size+511)/512*512
	}
}

// paxRecords are a PAX extended header's records, "<len> <key>=<value>\n"
// each, refusing a record that names a path, a link or a sparse map.
func paxRecords(b []byte) (map[string]string, error) {
	out := map[string]string{}
	for s := string(b); s != ""; {
		lenText, _, ok := strings.Cut(s, " ")
		n, err := strconv.Atoi(lenText)
		if !ok || err != nil || n <= len(lenText)+1 || n > len(s) || s[n-1] != '\n' {
			return nil, fmt.Errorf("a record %q", s)
		}
		key, value, ok := strings.Cut(s[len(lenText)+1:n-1], "=")
		if !ok {
			return nil, fmt.Errorf("a record with no value %q", s[:n])
		}
		if key == "path" || key == "linkpath" || strings.HasPrefix(key, "GNU.sparse.") {
			return nil, fmt.Errorf("the record %s", key)
		}
		out[key] = value
		s = s[n:]
	}
	return out, nil
}

// cString is b up to its first NUL.
func cString(b []byte) string {
	if i := bytes.IndexByte(b, 0); i >= 0 {
		b = b[:i]
	}
	return string(b)
}
