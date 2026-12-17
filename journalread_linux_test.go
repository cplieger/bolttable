package bolttable_test

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// entryAt answers the entry of table id among entries whose table half is
// half.
func entryAt(t *testing.T, entries []bolttable.JournalEntry, id string, half uint64) bolttable.JournalEntry {
	t.Helper()
	for _, e := range entries {
		if e.Table == id && tableHalf(e.Generation) == half {
			return e
		}
	}
	t.Fatalf("PendingResets = %+v, want an entry of %s at table generation %d", entries, id, half)
	return bolttable.JournalEntry{}
}

// A journal entry's findings name what the reading build declares at that
// place: a later build that no longer declares a codec, an index or a
// cascade reads [*] where the clearing build named it, and one that
// declares a member the clearing build did not names it.
func TestJournalNamesAsTheReadingBuildDeclares(t *testing.T) {
	cl := clearable()
	withoutT := contract{namespaces: cl.namespaces, tables: []ctable{cl.tables[1]}}
	for _, c := range []struct {
		name                   string
		stored, clearing, read contract
		table                  string
		clearingSays, readSays func(path string) string
	}{
		{
			name: "a codec", stored: cl, clearing: revised(cl, "app.t", "b"), read: withoutT, table: "app.t",
			clearingSays: func(string) string { return "value codec bolttable.json (revision [*])" },
			readSays:     func(string) string { return "value codec [*] (revision [*])" },
		},
		{
			name: "a unique index", stored: cl, clearing: cl.declaring(uniqueByN("u1")), read: cl, table: "app.t",
			clearingSays: func(string) string { return "unique index by_n (revision u1)" },
			readSays:     func(string) string { return "unique index [*] (revision [*])" },
		},
		{
			name: "a cascade", stored: cl, clearing: cl.declaring(cascadeOwns("app.t", "app.u", "c1")), read: cl, table: "app.u",
			clearingSays: func(string) string { return "cascade owns (revision c1)" },
			readSays:     func(string) string { return "cascade [*] (revision [*])" },
		},
		{
			name: "a member", stored: valued(cl, jsonValue[moreMembers]()), clearing: cl, read: valued(cl, jsonValue[moreMembers]()), table: "app.t",
			clearingSays: func(path string) string {
				return "member " + fileFingerprint(t, path, []byte("extra")) + " (not kept)"
			},
			readSays: func(string) string { return `member "extra" (not kept)` },
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, c.stored)
			putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1,"extra":"x"}`})
			cleared, _ := openPending(t, path, c.clearing)
			first := entryAt(t, cleared, c.table, 2)
			if len(first.Findings) != 1 || first.Findings[0].Declaration != c.clearingSays(path) {
				t.Errorf("the clearing build reads %+v, want one finding %q", first.Findings, c.clearingSays(path))
			}
			later, _ := openPending(t, path, c.read)
			again := entryAt(t, later, c.table, 2)
			if len(again.Findings) != 1 || again.Findings[0].Declaration != c.readSays(path) ||
				again.Findings[0].Reason != first.Findings[0].Reason || again.Reason != first.Reason {
				t.Errorf("a later build reads %+v, want one %s finding %q", again, first.Findings[0].Reason, c.readSays(path))
			}
		})
	}
}

// piecesValue is a journal value of the current layout, its first byte
// lead, whose one finding of reason holds one piece of kind and side
// naming name and revision in app.t.
func piecesValue(lead byte, reason string, kind, side byte, name, revision string) []byte {
	str := func(b []byte, s string) []byte { return append(binary.AppendUvarint(b, uint64(len(s))), s...) }
	b := binary.AppendUvarint(str(str([]byte{lead}, "descriptor"), ""), 1)
	b = append(binary.AppendUvarint(str(b, reason), 1), kind, side)
	b = str(str(str(str(b, "app"), "app.t"), name), revision)
	return binary.BigEndian.AppendUint64(binary.AppendUvarint(b, 0), 0)
}

func TestPendingResetsRefusesDamagedPieces(t *testing.T) {
	cl := clearable()
	good := append([]byte("app\x00app.t\x00"), binary.BigEndian.AppendUint64(nil, 1)...)
	const fp = "0123456789abcdef"
	member := "\x11n" + fp // one name segment, a fingerprint
	for name, v := range map[string][]byte{
		"a first byte above the layout's":      piecesValue(0x81, "descriptor", 8, 0, member, "not kept"),
		"a piece of text":                      piecesValue(0x80, "descriptor", 0, 0, "x", "not kept"),
		"a piece of an unknown kind":           piecesValue(0x80, "descriptor", 10, 0, member, "not kept"),
		"a codec of no side":                   piecesValue(0x80, "descriptor", 6, 'x', "bolttable.json", "not kept"),
		"a member path that does not split":    piecesValue(0x80, "descriptor", 8, 0, "\x05n", "not kept"),
		"a member path with a cycle":           piecesValue(0x80, "descriptor", 8, 0, "\x02c\x01", "not kept"),
		"a member name that is no fingerprint": piecesValue(0x80, "descriptor", 8, 0, "\x02na", "not kept"),
		"a loss no pass reports":               piecesValue(0x80, "descriptor", 8, 0, member, "gone"),
		"a reason no clear takes":              piecesValue(0x80, "sealed", 8, 0, member, "not kept"),
	} {
		t.Run(name, func(t *testing.T) {
			path := createContract(t, cl)
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				j, err := tx.Bucket(bolttable.LibraryBucket).CreateBucketIfNotExists([]byte("journal"))
				if err != nil {
					return err
				}
				return j.Put(good, v)
			})
			db, _ := openUnder(t, path, cl)
			err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
				_, err := r.PendingResets()
				return err
			})
			if ce, ok := errors.AsType[*bolttable.CorruptError](err); !ok || ce.What != bolttable.CorruptRecord {
				t.Errorf("PendingResets = %v, want a *CorruptError CorruptRecord", err)
			}
		})
	}
	t.Run("a member piece reads", func(t *testing.T) {
		path := createContract(t, cl)
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			j, err := tx.Bucket(bolttable.LibraryBucket).CreateBucketIfNotExists([]byte("journal"))
			if err != nil {
				return err
			}
			return j.Put(good, piecesValue(0x80, "descriptor", 8, 0, member, "not kept"))
		})
		db, _ := openUnder(t, path, cl)
		if e := pendingOf(t, db); len(e) != 1 || len(e[0].Findings) != 1 || e[0].Findings[0].Declaration != "member "+fp+" (not kept)" {
			t.Errorf("PendingResets = %+v, want the planted member read as its stored fingerprint", e)
		}
	})
}
