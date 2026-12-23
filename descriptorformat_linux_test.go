package bolttable_test

import (
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func withFormats(t *testing.T, superseded bool) {
	t.Helper()
	t.Cleanup(bolttable.SetDescriptorFormats(2, superseded))
}

func storedFormat(t *testing.T, path, ns, id string) byte {
	t.Helper()
	return bolttable.DescriptorFormatOf(ns, manifestOnFile(t, path, ns), id)
}

func TestSupersededFormatRunsDecodePass(t *testing.T) {
	base := storedPair()
	path := createContract(t, base)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`, 2: `{"n":2}`})
	holding := createContract(t, valued(base, jsonValue[moreMembers]()))
	putRows(t, holding, "app", "app.t", map[uint64]string{1: `{"n":1,"extra":"e"}`})
	withFormats(t, true)
	read := countPassRows(t)
	opensUnder(t, path, base)
	if n := read(); n != 2 {
		t.Errorf("the pass read %d rows over a superseded record, want 2", n)
	}
	if f := storedFormat(t, path, "app", "app.t"); f != 2 {
		t.Errorf("the clean pass recorded format d%d, want d2", f)
	}
	opensUnder(t, path, base)
	if n := read(); n != 2 {
		t.Errorf("an open over a d2 record read %d rows, want none", n-2)
	}
	refusedUnchanged(t, holding, base, wantContract(diff("app", "app.t", notKept(fileFingerprint(t, holding, []byte("extra")), fileFingerprint(t, holding, rowKey(1))))))
}

func TestBlindSpotRollback(t *testing.T) {
	base := storedPair()
	r7 := valued(base, jsonValue[holdRow]())
	path := createContract(t, r7)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"hold":"h","n":1}`, 2: `{"n":2}`})
	// Use a descriptor that omits hold while leaving the stored row intact
	// so descriptor equality alone would miss the extra field.
	blind := manifestOnFile(t, createContract(t, base), "app")
	rewriteManifest(t, path, "app", func(b []byte) []byte {
		return bolttable.SetDescriptorBytes("app", b, "app.t", bolttable.DescriptorBytesOf("app", blind, "app.t"))
	})
	opensUnchanged(t, path, base)
	restore := bolttable.SetDescriptorFormats(2, true)
	t.Cleanup(restore)
	// The build has no hold declaration, so the finding renders its fingerprint.
	refusedUnchanged(t, path, base, func(t *testing.T, err error) {
		t.Helper()
		wantContractErr(t, err, diff("app", "app.t", notKept(fileFingerprint(t, path, []byte("hold")), fileFingerprint(t, path, rowKey(1)))))
	})
	restore()
	withTable(t, path, r7, "app.t", func(db *bolttable.DB, tb *bolttable.Table[uint64, holdRow]) {
		view(t, db, func(r *bolttable.ReadTx) {
			if v, ok, err := tb.Get(r, 1); err != nil || !ok || v.Hold != "h" {
				t.Errorf("Get(1) = %+v, %v, %v, want hold intact", v, ok, err)
			}
		})
	})
	t.Run("a d2 record on a d1-only library", func(t *testing.T) {
		path := createContract(t, base)
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		restore := bolttable.SetDescriptorFormats(2, true)
		t.Cleanup(restore)
		opensUnder(t, path, base)
		restore()
		refusedUnchanged(t, path, base, func(t *testing.T, err error) {
			t.Helper()
			d2 := finding(bolttable.FindingDescriptorFormat, "descriptor format d2")
			wantContractErr(t, err, diff("app", "app.t", d2), diff("app", "app.u", d2))
		})
	})
}

func TestUntrustedRecordPassChecksWidth(t *testing.T) {
	base := storedPair()
	t.Run("a value wider than the member", func(t *testing.T) {
		c := valued(base, jsonValue[onlyV[int8]]())
		path := createContract(t, c)
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"v":300}`})
		withFormats(t, true)
		refusedUnchanged(t, path, c, wantContract(diff("app", "app.t", lossy(`"v"`, fileFingerprint(t, path, rowKey(1))))))
	})
	for _, k := range []struct {
		name          string
		stored, build valueDef
		member        string
	}{
		{"int64 stored, int32 declared", jsonValue[count64](), jsonValue[count32](), `member "count"`},
		{"*int64 stored, int64 declared", jsonValue[limitPtr](), jsonValue[limitInt](), `member "limit"`},
	} {
		t.Run(k.name, func(t *testing.T) {
			path := createContract(t, valued(base, k.stored))
			putRows(t, path, "app", "app.t", map[uint64]string{1: `{"count":1,"limit":1}`, 2: `{"count":10,"limit":2}`})
			withFormats(t, true)
			read := countPassRows(t)
			refusedUnchanged(t, path, valued(base, k.build), wantContract(diff("app", "app.t", finding(bolttable.FindingMemberKind, k.member))))
			if n := read(); n != 0 {
				t.Errorf("the open read %d rows, want none", n)
			}
		})
	}
}

func TestLibraryUpdateAloneChangesNoDescriptor(t *testing.T) {
	base := storedPair()
	path := createContract(t, base)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	withFormats(t, false)
	read := countPassRows(t)
	opensUnchanged(t, path, base)
	if n := read(); n != 0 {
		t.Errorf("the open read %d rows, want none", n)
	}
	build := contract{namespaces: base.namespaces, tables: append(slices.Clone(base.tables), ctable{ns: "app", id: "app.v", prefix: 3, rev: "a"})}
	const kept = "app.app.t"
	db, err := openWith(t, path, build, bolttable.Options{})
	if r := wantStore(t, db, err).UpgradeReport(); !slices.Contains(r.Recorded, kept) {
		t.Errorf("Recorded = %q, want %s, whose descriptor the rewrite records in d2", r.Recorded, kept)
	}
	closeDB(t, db)
	if f := storedFormat(t, path, "app", "app.v"); f != 2 {
		t.Errorf("the created table is recorded in d%d, want d2", f)
	}
	if f := storedFormat(t, path, "app", "app.t"); f != 2 {
		t.Errorf("the rewritten manifest records the stored table in d%d, want d2", f)
	}
}

type nilMembers struct {
	S []string       `json:"s"`
	M map[string]int `json:"m"`
	P *int           `json:"p"`
	B []byte         `json:"b"`
	A any            `json:"a"`
}

func TestDecodePassNilCollectionsPass(t *testing.T) {
	base := storedPair()
	c := valued(base, jsonValue[nilMembers]())
	path := createContract(t, c)
	withTable(t, path, c, "app.t", func(db *bolttable.DB, tb *bolttable.Table[uint64, nilMembers]) {
		putIn(t, db, tb, 1, &nilMembers{})
	})
	withFormats(t, true)
	opensUnder(t, path, c)
	if f := storedFormat(t, path, "app", "app.t"); f != 2 {
		t.Errorf("the clean pass recorded format d%d, want d2", f)
	}
}
