package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
)

// The archive bound the reader tests run under.
const testMaxArchive = 1 << 20

// wantRefusal fails t unless err is a refusal of code with exactly the
// field paths given.
func wantRefusal(t *testing.T, err error, code string, paths ...string) *refusal {
	t.Helper()
	r, ok := errors.AsType[*refusal](err)
	if !ok {
		t.Fatalf("err = %v, want a %s refusal", err, code)
	}
	if r.Code != code {
		t.Fatalf("code = %s (%v), want %s", r.Code, err, code)
	}
	got := make([]string, 0, len(r.Fields))
	for _, fe := range r.Fields {
		got = append(got, fe.Path)
	}
	if !slices.Equal(got, paths) {
		t.Errorf("field paths = %q, want %q (%v)", got, paths, err)
	}
	return r
}

// wantInvalid fails t unless err is snapshot_invalid with one field whose
// message holds each of says.
func wantInvalid(t *testing.T, err error, path string, says ...string) {
	t.Helper()
	r := wantRefusal(t, err, codeInvalid, path)
	if len(r.Fields) != 1 {
		return
	}
	for _, s := range says {
		if !strings.Contains(r.Fields[0].Message, s) {
			t.Errorf("message %q does not name %q", r.Fields[0].Message, s)
		}
	}
}

func TestArchiveAdmitsSealedArchive(t *testing.T) {
	for _, chosen := range [][]string{
		{partData},
		{partSettings},
		{partAccounts},
		{partSettings, partAccounts},
		{partData, partSettings, partAccounts},
	} {
		t.Run(strings.Join(chosen, "_"), func(t *testing.T) {
			f, s := readerFixture(t, testMaxArchive)
			parts := testParts(partData, partSettings, partAccounts)
			archive := rawTar(sealedEntries(t, s, parts, nil)...)
			v, err := readUnchanged(t, f, s, archive, chosen...)
			if err != nil {
				t.Fatal(err)
			}
			want := slices.Clone(chosen)
			slices.SortFunc(want, func(a, b string) int { return slices.Index(partOrder[:], a) - slices.Index(partOrder[:], b) })
			if !slices.Equal(v.parts, want) {
				t.Errorf("parts = %q, want %q in swap order", v.parts, want)
			}
			if v.manifest.App != "media_app" {
				t.Errorf("manifest app = %q", v.manifest.App)
			}
			for _, part := range chosen {
				sp, ok := v.spans[part]
				if !ok {
					t.Errorf("no span for %s", part)
					continue
				}
				if got := archive[sp.offset : sp.offset+sp.size]; !bytes.Equal(got, parts[part]) {
					t.Errorf("span of %s holds %q, want the part's bytes", part, got)
				}
			}
		})
	}
}

func TestArchiveRefusesChosenParts(t *testing.T) {
	for name, parts := range map[string][]string{
		"none":      nil,
		"unknown":   {"secrets"},
		"twice":     {partData, partData},
		"entryname": {"data.db"},
	} {
		t.Run(name, func(t *testing.T) {
			f, s := readerFixture(t, testMaxArchive)
			archive := rawTar(sealedEntries(t, s, testParts(partData), nil)...)
			_, err := readUnchanged(t, f, s, archive, parts...)
			if err == nil {
				t.Fatal("readArchive admitted the parts")
			}
			if code := refusalCode(err); code != "" {
				t.Errorf("err = %v, want the caller's error, not a refusal", err)
			}
		})
	}
}

func TestArchiveRefusesSymlinkEntry(t *testing.T) {
	for name, typ := range map[string]byte{
		"symlink":       tar.TypeSymlink,
		"hard_link":     tar.TypeLink,
		"directory":     tar.TypeDir,
		"char_device":   tar.TypeChar,
		"block_device":  tar.TypeBlock,
		"fifo":          tar.TypeFifo,
		"contiguous":    tar.TypeCont,
		"global_header": tar.TypeXGlobalHeader,
		"old_sparse":    tar.TypeGNUSparse,
	} {
		t.Run(name, func(t *testing.T) {
			f, s := readerFixture(t, testMaxArchive)
			entries := sealedEntries(t, s, testParts(partData), nil)
			entries[1].typ = typ
			if typ == tar.TypeSymlink || typ == tar.TypeLink {
				entries[1].link, entries[1].body = "../sealing.key", nil
			}
			switch typ {
			case tar.TypeGNUSparse:
				entries[1].gnu = true
			case tar.TypeXGlobalHeader:
				entries[1].body = paxRecord("comment", "global")
			}
			_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
			wantRefusal(t, err, codeInvalid, "archive")
		})
	}
	t.Run("regular_with_link_name", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), nil)
		entries[1].link = "../sealing.key"
		_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
		wantInvalid(t, err, "archive", "link")
	})
	t.Run("manifest_symlink", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), nil)
		entries[0] = rawEntry{name: entryManifest, typ: tar.TypeSymlink, link: "/etc/passwd"}
		_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
		wantRefusal(t, err, codeInvalid, "archive")
	})
}

func TestArchiveRefusesTraversalName(t *testing.T) {
	for _, name := range []string{"../sealing.key", "./data.db", "data.db/", "/data.db", "DATA.db", "data.db\x00x", "sealing.key"} {
		t.Run(strings.NewReplacer("/", "slash", "\x00", "nul").Replace(name), func(t *testing.T) {
			f, s := readerFixture(t, testMaxArchive)
			entries := sealedEntries(t, s, testParts(partData), nil)
			entries = append(entries, regular(name, []byte("secret")))
			_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
			wantRefusal(t, err, codeInvalid, "archive")
		})
	}
	t.Run("legacy_directory_flag", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), nil)
		entries[1].name, entries[1].typ = "data.db/", tar.TypeRegA //nolint:staticcheck // the legacy flag a tar reader turns into a directory
		_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
		wantRefusal(t, err, codeInvalid, "archive")
	})
}

func TestArchiveRefusesDuplicateDataAfterValid(t *testing.T) {
	t.Run("part", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), nil)
		entries = append(entries, regular("data.db", []byte("other bytes")))
		_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
		wantInvalid(t, err, "archive", "data.db", "twice")
	})
	t.Run("manifest", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), nil)
		entries = append(entries, entries[0])
		_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
		wantInvalid(t, err, "archive", "manifest.json", "twice")
	})
}

func TestArchiveRefusesUnlistedEntry(t *testing.T) {
	t.Run("part", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), nil)
		entries = append(entries, regular("settings.db", testParts(partSettings)[partSettings]))
		_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
		wantInvalid(t, err, "archive", "settings.db", "not listed")
	})
	t.Run("before_the_mac", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), func(m *manifest) { m.AppVersion = "changed after sealing" })
		entries = append(entries, regular("settings.db", []byte("x")))
		raw := strings.Replace(string(entries[0].body), "changed after sealing", "changed after Sealing", 1)
		entries[0].body = []byte(raw)
		_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
		wantInvalid(t, err, "archive", "settings.db", "not listed")
	})
}

func TestArchiveRefusesListedPartWithoutEntry(t *testing.T) {
	f, s := readerFixture(t, testMaxArchive)
	entries := sealedEntries(t, s, testParts(partData, partSettings), nil)
	entries = slices.DeleteFunc(entries, func(e rawEntry) bool { return e.name == "settings.db" })
	_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
	wantInvalid(t, err, "archive", "settings")
}

func TestArchiveRefusesOversizeEntry(t *testing.T) {
	t.Run("one_entry", func(t *testing.T) {
		f, s := readerFixture(t, 2048)
		parts := map[string][]byte{partData: bytes.Repeat([]byte("d"), 2049)}
		_, err := readUnchanged(t, f, s, rawTar(sealedEntries(t, s, parts, nil)...), partData)
		wantInvalid(t, err, "archive", "data.db", "2048")
	})
	// The bound covers every entry's size, manifest.json's included; one
	// byte under the sum refuses and the sum itself admits.
	_, probe := readerFixture(t, testMaxArchive)
	parts := map[string][]byte{partData: bytes.Repeat([]byte("d"), 900), partSettings: bytes.Repeat([]byte("s"), 900)}
	total := int64(0)
	for _, e := range sealedEntries(t, probe, parts, nil) {
		total += int64(len(e.body))
	}
	t.Run("sum", func(t *testing.T) {
		f, s := readerFixture(t, total-1)
		_, err := readUnchanged(t, f, s, rawTar(sealedEntries(t, s, parts, nil)...), partData)
		wantInvalid(t, err, "archive", "sum")
	})
	t.Run("sum_at_the_bound", func(t *testing.T) {
		f, s := readerFixture(t, total)
		if _, err := readUnchanged(t, f, s, rawTar(sealedEntries(t, s, parts, nil)...), partData); err != nil {
			t.Errorf("an archive whose entries sum to the bound: %v", err)
		}
	})
}

func TestArchiveRefusesTrailingBytes(t *testing.T) {
	cases := map[string]func(b []byte) []byte{
		"one_byte":       func(b []byte) []byte { return append(b, 'x') },
		"zero_record":    func(b []byte) []byte { return append(b, make([]byte, 512)...) },
		"second_archive": func(b []byte) []byte { return append(b, b...) },
		"no_end_blocks":  func(b []byte) []byte { return b[:len(b)-1024] },
		"one_end_block":  func(b []byte) []byte { return b[:len(b)-512] },
		"cut_in_a_part":  func(b []byte) []byte { return b[:len(b)-1024-512-10] },
	}
	for name, edit := range cases {
		t.Run(name, func(t *testing.T) {
			f, s := readerFixture(t, testMaxArchive)
			archive := edit(rawTar(sealedEntries(t, s, testParts(partData), nil)...))
			_, err := readUnchanged(t, f, s, archive, partData)
			wantRefusal(t, err, codeInvalid, "archive")
		})
	}
}

func TestArchiveRefusesPAXPathAndGNUName(t *testing.T) {
	pax := func(records ...[]byte) rawEntry {
		return rawEntry{name: "PaxHeaders/data.db", typ: tar.TypeXHeader, body: bytes.Join(records, nil)}
	}
	cases := map[string]func(entries []rawEntry) []rawEntry{
		"pax_path": func(e []rawEntry) []rawEntry {
			e[1].name = "renamed"
			return slices.Insert(e, 1, pax(paxRecord("path", "data.db")))
		},
		"pax_linkpath": func(e []rawEntry) []rawEntry {
			return slices.Insert(e, 1, pax(paxRecord("linkpath", "../sealing.key")))
		},
		"pax_sparse_name": func(e []rawEntry) []rawEntry {
			return slices.Insert(e, 1, pax(paxRecord("GNU.sparse.name", "data.db")))
		},
		"gnu_long_name": func(e []rawEntry) []rawEntry {
			e[1].name, e[1].gnu = "renamed", true
			return slices.Insert(e, 1, rawEntry{name: "././@LongLink", typ: tar.TypeGNULongName, body: []byte("data.db\x00"), gnu: true})
		},
		"gnu_long_link": func(e []rawEntry) []rawEntry {
			e[1].gnu = true
			return slices.Insert(e, 1, rawEntry{name: "././@LongLink", typ: tar.TypeGNULongLink, body: []byte("../sealing.key\x00"), gnu: true})
		},
		"gnu_header": func(e []rawEntry) []rawEntry {
			e[1].gnu = true
			return e
		},
	}
	for name, edit := range cases {
		t.Run(name, func(t *testing.T) {
			f, s := readerFixture(t, testMaxArchive)
			archive := rawTar(edit(sealedEntries(t, s, testParts(partData), nil))...)
			_, err := readUnchanged(t, f, s, archive, partData)
			wantRefusal(t, err, codeInvalid, "archive")
		})
	}
	t.Run("pax_other_record", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), nil)
		entries = slices.Insert(entries, 1, pax(paxRecord("mtime", "1763586245.5")))
		if _, err := readUnchanged(t, f, s, rawTar(entries...), partData); err != nil {
			t.Errorf("a PAX record naming no path or link: %v", err)
		}
	})
}

func TestArchiveRefusesManifestNotFirst(t *testing.T) {
	t.Run("part_first", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), nil)
		entries[0], entries[1] = entries[1], entries[0]
		_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
		wantInvalid(t, err, "archive", "data.db", "manifest.json")
	})
	t.Run("empty_archive", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		_, err := readUnchanged(t, f, s, rawTar(), partData)
		wantInvalid(t, err, "archive", "manifest.json")
	})
	t.Run("not_a_tar", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		_, err := readUnchanged(t, f, s, bytes.Repeat([]byte("not a tar "), 100), partData)
		wantRefusal(t, err, codeInvalid, "archive")
	})
	t.Run("over_64_kib", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), nil)
		entries[0].body = append(entries[0].body, bytes.Repeat([]byte(" "), maxManifest+1-len(entries[0].body))...)
		_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
		wantInvalid(t, err, "archive", "manifest.json", "64 KiB")
	})
	t.Run("at_64_kib", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), nil)
		entries[0].body = append(entries[0].body, bytes.Repeat([]byte(" "), maxManifest-len(entries[0].body))...)
		if _, err := readUnchanged(t, f, s, rawTar(entries...), partData); err != nil {
			t.Errorf("a 64 KiB manifest.json: %v", err)
		}
	})
	t.Run("malformed_manifest", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), nil)
		entries[0].body = []byte(`{"format":1}`)
		_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
		wantRefusal(t, err, codeInvalid, entryManifest)
	})
}

func TestArchiveOtherKey(t *testing.T) {
	t.Run("keyless", func(t *testing.T) {
		f := newFixture(t)
		c := f.config(t)
		c.keys = fakeKeys{keyless: true}
		s, err := newSnapshot(c)
		if err != nil {
			t.Fatal(err)
		}
		_, err = readUnchanged(t, f, s, rawTar(sealedEntries(t, s, testParts(partData), nil)...), partData)
		wantRefusal(t, err, codeKeyMismatch)
	})
	t.Run("member_changed_after_sealing", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), func(m *manifest) { m.AppVersion = "3.2.0" })
		entries[0].body = bytes.Replace(entries[0].body, []byte(`"3.2.0"`), []byte(`"3.2.1"`), 1)
		_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
		wantRefusal(t, err, codeKeyMismatch)
	})
}

func TestArchiveOtherApp(t *testing.T) {
	f, s := readerFixture(t, testMaxArchive)
	entries := sealedEntries(t, s, testParts(partData), func(m *manifest) { m.App = "other_app" })
	_, err := readUnchanged(t, f, s, rawTar(entries...), partData)
	r := wantRefusal(t, err, codeSchemaMismatch, "app")
	if len(r.Fields) == 1 && r.Fields[0].Message != "archive other_app, this app media_app" {
		t.Errorf("message = %q", r.Fields[0].Message)
	}
}

func TestArchiveSchemaMismatch(t *testing.T) {
	cases := []struct {
		edit    func(m *manifest)
		name    string
		message string
		part    string
	}{
		{name: "data", part: partData, message: "archive 2, this app 1", edit: func(m *manifest) {
			m.Parts[partData] = newPartEntry(partData, 2, AccountsSchema{}, make([]byte, 32))
		}},
		{name: "settings", part: partSettings, message: "archive 0, this app 1", edit: func(m *manifest) {
			m.Parts[partSettings] = newPartEntry(partSettings, 0, AccountsSchema{}, make([]byte, 32))
		}},
		{name: "accounts_store", part: partAccounts, message: "archive store 3 codec 1, this app store 4 codec 1", edit: func(m *manifest) {
			m.Parts[partAccounts] = newPartEntry(partAccounts, 0, AccountsSchema{Store: 3, Codec: 1}, make([]byte, 32))
		}},
		{name: "accounts_codec", part: partAccounts, message: "archive store 4 codec 2, this app store 4 codec 1", edit: func(m *manifest) {
			m.Parts[partAccounts] = newPartEntry(partAccounts, 0, AccountsSchema{Store: 4, Codec: 2}, make([]byte, 32))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, s := readerFixture(t, testMaxArchive)
			entries := sealedEntries(t, s, testParts(tc.part), tc.edit)
			_, err := readUnchanged(t, f, s, rawTar(entries...), tc.part)
			r := wantRefusal(t, err, codeSchemaMismatch, tc.part)
			if len(r.Fields) == 1 {
				if fe := r.Fields[0]; fe.Code != "schema" || fe.Message != tc.message {
					t.Errorf("field = %+v, want code schema, message %q", fe, tc.message)
				}
			}
		})
	}
	t.Run("every_part", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		all := []string{partData, partSettings, partAccounts}
		entries := sealedEntries(t, s, testParts(all...), func(m *manifest) {
			for _, tc := range cases[:3] {
				tc.edit(m)
			}
		})
		_, err := readUnchanged(t, f, s, rawTar(entries...), all...)
		wantRefusal(t, err, codeSchemaMismatch, partAccounts, partSettings, partData)
	})
	t.Run("before_a_missing_part", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData), cases[0].edit)
		_, err := readUnchanged(t, f, s, rawTar(entries...), partData, partSettings)
		wantRefusal(t, err, codeSchemaMismatch, partData)
	})
	t.Run("part_not_chosen", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		entries := sealedEntries(t, s, testParts(partData, partSettings), cases[0].edit)
		if _, err := readUnchanged(t, f, s, rawTar(entries...), partSettings); err != nil {
			t.Errorf("a mismatched part not chosen: %v", err)
		}
	})
}

func TestArchivePartMissing(t *testing.T) {
	f, s := readerFixture(t, testMaxArchive)
	entries := sealedEntries(t, s, testParts(partData), nil)
	_, err := readUnchanged(t, f, s, rawTar(entries...), partData, partSettings)
	r := wantRefusal(t, err, codePartMissing, partSettings)
	if len(r.Fields) == 1 && r.Fields[0].Code != "missing" {
		t.Errorf("field code = %q, want missing", r.Fields[0].Code)
	}
}

func TestArchiveChangedPartHash(t *testing.T) {
	changed := func(t *testing.T, s *Snapshot, part string) []byte {
		t.Helper()
		entries := sealedEntries(t, s, testParts(partData, partSettings), nil)
		for i := range entries {
			if entries[i].name == entryName(part) {
				entries[i].body = bytes.Clone(entries[i].body)
				entries[i].body[7] ^= 1
			}
		}
		return rawTar(entries...)
	}
	t.Run("chosen", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		_, err := readUnchanged(t, f, s, changed(t, s, partData), partData)
		wantInvalid(t, err, partData, "sha256")
	})
	t.Run("not_chosen", func(t *testing.T) {
		f, s := readerFixture(t, testMaxArchive)
		if _, err := readUnchanged(t, f, s, changed(t, s, partSettings), partData); err != nil {
			t.Errorf("a changed part not chosen: %v", err)
		}
	})
}

// secondPass is an archive's bytes that runs then when the reader seeks
// back to an entry after its header pass.
type secondPass struct {
	*bytes.Reader
	then  func()
	seeks int
}

func (p *secondPass) Seek(offset int64, whence int) (int64, error) {
	if whence == io.SeekStart {
		if p.seeks++; p.seeks == 2 {
			p.then()
		}
	}
	return p.Reader.Seek(offset, whence)
}

func TestArchiveSpoolChangedAfterHeaderPass(t *testing.T) {
	t.Run("shortened", func(t *testing.T) {
		_, s := readerFixture(t, testMaxArchive)
		archive := rawTar(sealedEntries(t, s, testParts(partData), nil)...)
		p := &secondPass{Reader: bytes.NewReader(archive)}
		p.then = func() { p.Reader = bytes.NewReader(archive[:len(archive)-1024-512-100]) }
		_, err := s.readArchive(t.Context(), p, int64(len(archive)), []string{partData})
		wantInvalid(t, err, partData, "ends after")
	})
	t.Run("cancelled_while_hashing", func(t *testing.T) {
		_, s := readerFixture(t, testMaxArchive)
		archive := rawTar(sealedEntries(t, s, testParts(partData), nil)...)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := &secondPass{Reader: bytes.NewReader(archive), then: cancel}
		_, err := s.readArchive(ctx, p, int64(len(archive)), []string{partData})
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
	})
}

func TestArchiveReadCancelled(t *testing.T) {
	f, s := readerFixture(t, testMaxArchive)
	archive := rawTar(sealedEntries(t, s, testParts(partData), nil)...)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	before := scanTree(t, f.dir)
	_, err := s.readArchive(ctx, bytes.NewReader(archive), int64(len(archive)), []string{partData})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
	if after := scanTree(t, f.dir); !maps.Equal(before, after) {
		t.Errorf("reading the archive changed the tree")
	}
}
