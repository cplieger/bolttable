package bolttable_test

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// The decode pass's tests store rows under one contract and open the file
// with a second whose value type differs by members added or removed.

type (
	metaHoldInner struct {
		Hold string `json:"hold"`
		X    int    `json:"x"`
	}
	metaHold struct {
		Meta metaHoldInner `json:"meta"`
	}
	metaXInner struct {
		X int `json:"x"`
	}
	metaX struct {
		Meta metaXInner `json:"meta"`
	}
	metaXYInner struct {
		X int `json:"x"`
		Y int `json:"y"`
	}
	metaXY struct {
		Meta metaXYInner `json:"meta"`
	}
	// onlyV holds one member v; plusV adds an unrelated member, so a
	// table moving from one to the other runs the pass.
	onlyV[T any] struct {
		V T `json:"v"`
	}
	plusV[T any] struct {
		V T   `json:"v"`
		Z int `json:"zz"`
	}
	omitV struct {
		V int `json:"v,omitempty"`
	}
	omitVPlus struct {
		V int `json:"v,omitempty"`
		Z int `json:"zz"`
	}
	atOmitZeroPlus struct {
		At time.Time `json:"at,omitzero"`
		Z  int       `json:"zz"`
	}
	nameField struct {
		Name string
	}
	nField struct {
		N int `json:"n"`
	}
	nmField struct {
		N int `json:"n"`
		M int `json:"m"`
	}
	// caseTwinA has a field for each spelling; caseTwinB keeps Foo only.
	caseTwinA struct {
		Foo  string `json:"Foo,omitempty"`
		Foo2 string `json:"foo,omitempty"`
	}
	caseTwinB struct {
		Foo string `json:"Foo,omitempty"`
	}
	labelsPlus struct {
		Labels map[string]int `json:"labels"`
		Z      int            `json:"zz"`
	}
	opaqueMembers struct {
		Raw  json.RawMessage `json:"raw"`
		Any  any             `json:"any"`
		Leaf tagLeaf         `json:"leaf"`
	}
	opaqueMembersPlus struct {
		Raw  json.RawMessage `json:"raw"`
		Any  any             `json:"any"`
		Leaf tagLeaf         `json:"leaf"`
		Z    int             `json:"zz"`
	}
	twoPaths struct {
		A string `json:"a"`
		B string `json:"b"`
		N int    `json:"n"`
	}
	taskExempt struct {
		Title  string `json:"title"`
		Exempt bool   `json:"exempt"`
	}
	taskTitle struct {
		Title string `json:"title"`
	}
	oldTokenInner struct {
		Token string `json:"token"`
		X     int    `json:"x"`
	}
	oldToken struct {
		Old oldTokenInner `json:"old"`
		N   int           `json:"n"`
	}
	oldXInner struct {
		X int `json:"x"`
	}
	oldX struct {
		Old oldXInner `json:"old"`
		N   int       `json:"n"`
	}
)

// tagLeaf is a leaf with its own JSON form: a string it keeps lowercased.
type tagLeaf struct{ s string }

func (l tagLeaf) MarshalJSON() ([]byte, error) { return json.Marshal(l.s) }

func (l *tagLeaf) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	l.s = strings.ToLower(s)
	return nil
}

func (*tagLeaf) SchemaDescriptor() string { return "test.tag" }

// wordLeaf is a leaf whose IsZero also calls the word "none" zero.
type wordLeaf struct{ s string }

func (l wordLeaf) MarshalJSON() ([]byte, error) { return json.Marshal(l.s) }

func (l *wordLeaf) UnmarshalJSON(b []byte) error { return json.Unmarshal(b, &l.s) }

func (*wordLeaf) SchemaDescriptor() string { return "test.word" }

func (l wordLeaf) IsZero() bool { return l.s == "" || l.s == "none" }

type (
	wordOmit struct {
		W wordLeaf `json:"w,omitzero"`
	}
	wordOmitPlus struct {
		W wordLeaf `json:"w,omitzero"`
		Z int      `json:"zz"`
	}
)

// rowKey is a uint64 table key's stored encoding.
func rowKey(k uint64) []byte { return binary.BigEndian.AppendUint64(nil, k) }

// putRows writes each row's bytes under table id of namespace ns through
// the engine, keyed by its uint64 key.
func putRows(t *testing.T, path, ns, id string, rows map[uint64]string) {
	t.Helper()
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte(ns)).Bucket([]byte(id)).Bucket([]byte("r"))
		for _, k := range slices.Sorted(maps.Keys(rows)) {
			if err := b.Put(rowKey(k), []byte(rows[k])); err != nil {
				return err
			}
		}
		return nil
	})
}

// fileFingerprint answers b's keyed fingerprint in the file at path.
func fileFingerprint(t *testing.T, path string, b []byte) string {
	t.Helper()
	var fp string
	readEngine(t, path, func(tx *bbolt.Tx) error {
		fp = bolttable.FileFingerprint(tx, b)
		return nil
	})
	return fp
}

func notKept(path string, keys ...string) bolttable.Finding {
	return bolttable.Finding{Reason: bolttable.FindingDescriptor, Declaration: "member " + path + " (not kept)", Keys: keys}
}

func lossy(path string, keys ...string) bolttable.Finding {
	return bolttable.Finding{Reason: bolttable.FindingDescriptor, Declaration: "member " + path + " (lossy)", Keys: keys}
}

// valued answers c with app.t's values of type def.
func valued(c contract, def valueDef) contract {
	return c.with("app.t", func(d *ctable) { d.value = def })
}

// countPassRows answers a function reporting how many rows the decode
// pass has read since countPassRows was called.
func countPassRows(t *testing.T) func() int {
	t.Helper()
	n := 0
	t.Cleanup(bolttable.SetPassRowHook(func() { n++ }))
	return func() int { return n }
}

func TestDecodePassFindsUnknownMember(t *testing.T) {
	base := storedPair()
	rows := map[uint64]string{}
	for k := uint64(1); k <= 1000; k++ {
		rows[k] = `{"meta":{"x":1}}`
	}
	rows[500] = `{"meta":{"hold":"h","x":1}}`
	t.Run("a member the stored descriptor defines", func(t *testing.T) {
		path := createContract(t, valued(base, jsonValue[metaHold]()))
		putRows(t, path, "app", "app.t", rows)
		build := valued(base, jsonValue[metaX]())
		refusedUnchanged(t, path, build, wantContract(diff("app", "app.t",
			notKept(`"meta".`+fileFingerprint(t, path, []byte("hold")), fileFingerprint(t, path, rowKey(500))))))
		dropping := build.with("app.t", func(d *ctable) {
			d.drops = []bolttable.Dropped{{Path: bolttable.Member("meta").Member("hold"), Revision: "a+j1"}}
		})
		opensUnder(t, path, dropping, "build-b")
		wantManifestOf(t, path, dropping, "app", nil)
	})
	t.Run("a member the stored descriptor does not define", func(t *testing.T) {
		path := createContract(t, valued(base, jsonValue[metaX]()))
		putRows(t, path, "app", "app.t", rows)
		refusedUnchanged(t, path, valued(base, jsonValue[metaXY]()), wantContract(diff("app", "app.t",
			notKept(`"meta".`+fileFingerprint(t, path, []byte("hold")), fileFingerprint(t, path, rowKey(500))))))
	})
}

func TestDecodePassNullIsData(t *testing.T) {
	base := storedPair()
	path := createContract(t, valued(base, jsonValue[metaHold]()))
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"meta":{"x":1}}`, 2: `{"meta":{"hold":null,"x":1}}`})
	refusedUnchanged(t, path, valued(base, jsonValue[metaX]()), wantContract(diff("app", "app.t",
		notKept(`"meta".`+fileFingerprint(t, path, []byte("hold")), fileFingerprint(t, path, rowKey(2))))))
}

func TestDecodePassFieldNoRowSetIsFree(t *testing.T) {
	base := storedPair()
	path := createContract(t, valued(base, jsonValue[metaHold]()))
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"meta":{"x":1}}`, 2: `{"meta":{"x":2}}`})
	before := namespaceBytes(t, path, "app")
	build := valued(base, jsonValue[metaX]())
	read := countPassRows(t)
	opensUnder(t, path, build, "build-b")
	if n := read(); n != 2 {
		t.Errorf("the pass read %d rows, want 2", n)
	}
	wantManifestOf(t, path, build, "app", nil)
	if after := namespaceBytes(t, path, "app"); !slices.Equal(before[1:], after[1:]) {
		t.Errorf("the open rewrote rows: %q, were %q", after[1:], before[1:])
	}
}

func TestDecodePassRoundTrip(t *testing.T) {
	base := storedPair()
	type roundTrip struct {
		stored, build valueDef
		want          func(path, key string) []bolttable.Finding
		name, value   string
	}
	at := func(f func(path string, keys ...string) bolttable.Finding, member string) func(string, string) []bolttable.Finding {
		return func(_, key string) []bolttable.Finding { return []bolttable.Finding{f(member, key)} }
	}
	below := func(t *testing.T) func(prefix, name string) func(string, string) []bolttable.Finding {
		return func(prefix, name string) func(string, string) []bolttable.Finding {
			return func(path, key string) []bolttable.Finding {
				return []bolttable.Finding{notKept(prefix+fileFingerprint(t, path, []byte(name)), key)}
			}
		}
	}
	none := func(string, string) []bolttable.Finding { return nil }
	cases := func(t *testing.T) []roundTrip {
		fp := below(t)
		return []roundTrip{
			{jsonValue[onlyV[int8]](), jsonValue[plusV[int8]](), at(lossy, `"v"`), "an int8 holding 300", `{"v":300}`},
			{jsonValue[onlyV[nField]](), jsonValue[plusV[nField]](), at(lossy, `"v"`), "a string where the type has an object", `{"v":"s"}`},
			{jsonValue[onlyV[time.Time]](), jsonValue[plusV[time.Time]](), at(lossy, `"v"`), "a time.Time holding x", `{"v":"x"}`},
			{jsonValue[onlyV[[2]int]](), jsonValue[plusV[[2]int]](), at(notKept, `"v".[]`), "three elements in a [2]int", `{"v":[1,2,3]}`},
			{jsonValue[onlyV[int]](), jsonValue[plusV[int]](), at(notKept, `"v"`), "null on a non-nullable int", `{"v":null}`},
			{
				jsonValue[onlyV[nameField]](), jsonValue[plusV[nameField]](),
				func(path, key string) []bolttable.Finding {
					return []bolttable.Finding{notKept(`"v"."Name"`, key), notKept(`"v".`+fileFingerprint(t, path, []byte("name")), key)}
				},
				"Name and name against one field", `{"v":{"Name":"a","name":"b"}}`,
			},
			{jsonValue[onlyV[nField]](), jsonValue[plusV[nField]](), at(notKept, `"v"."n"`), "n twice in a struct", `{"v":{"n":1,"n":2}}`},
			{jsonValue[onlyV[any]](), jsonValue[plusV[any]](), fp(`"v".`, "n"), "n twice below any", `{"v":{"n":1,"n":2}}`},
			{jsonValue[onlyV[map[string]int]](), jsonValue[plusV[map[string]int]](), at(notKept, `"v".{}`), "n twice below a map", `{"v":{"n":1,"n":2}}`},
			{jsonValue[onlyV[float64]](), jsonValue[plusV[float64]](), at(notKept, `"v"`), "a float64 the type rounds", `{"v":0.1000000000000000000001}`},
			{jsonValue[onlyV[float64]](), jsonValue[plusV[float64]](), none, "a float64 holding 1.0", `{"v":1.0}`},
			{jsonValue[onlyV[float64]](), jsonValue[plusV[float64]](), none, "a float64 holding 1e2", `{"v":1e2}`},
			{jsonValue[onlyV[time.Time]](), jsonValue[plusV[time.Time]](), none, "a time.Time in another text", `{"v":"2024-01-01T00:00:00.000Z"}`},
			{jsonValue[onlyV[time.Time]](), jsonValue[plusV[time.Time]](), at(notKept, `"v"`), "null on a time.Time", `{"v":null}`},
			{jsonValue[omitV](), jsonValue[omitVPlus](), none, "an omitempty int stored as 0", `{"v":0}`},
			{jsonValue[omitV](), jsonValue[omitVPlus](), at(notKept, `"v"`), "null on a non-nullable omitempty int", `{"v":null}`},
			{jsonValue[atOmitZero](), jsonValue[atOmitZeroPlus](), none, "an omitzero time.Time stored as its zero", `{"at":"0001-01-01T00:00:00Z"}`},
			{jsonValue[wordOmit](), jsonValue[wordOmitPlus](), none, "an omitzero leaf its IsZero calls zero", `{"w":"none"}`},
			{jsonValue[onlyV[nField]](), jsonValue[plusV[nField]](), at(lossy, `"v"."n"`), "a string in a nested int", `{"v":{"n":"s"}}`},
			{
				jsonValue[onlyV[[1]nmField]](), jsonValue[plusV[[1]nmField]](), at(lossy, `"v".[]."n"`),
				"a lossy element and one past a fixed array's length", `{"v":[{"n":"s"},{"m":"t"}]}`,
			},
			{jsonValue[onlyV[*int]](), jsonValue[plusV[*int]](), none, "a nullable member holding null", `{"v":null}`},
		}
	}
	for _, c := range cases(t) {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, valued(base, c.stored))
			putRows(t, path, "app", "app.t", map[uint64]string{1: c.value})
			want := c.want(path, fileFingerprint(t, path, rowKey(1)))
			build := valued(base, c.build)
			if want == nil {
				opensUnder(t, path, build, "build-b")
				wantManifestOf(t, path, build, "app", nil)
				return
			}
			refusedUnchanged(t, path, build, wantContract(diff("app", "app.t", want...)))
		})
	}
	t.Run("a member moved to its case twin", func(t *testing.T) {
		path := createContract(t, valued(base, jsonValue[caseTwinA]()))
		withTable(t, path, valued(base, jsonValue[caseTwinA]()), "build-a", "app.t", func(db *bolttable.DB, tb *bolttable.Table[uint64, caseTwinA]) {
			putIn(t, db, tb, 1, &caseTwinA{Foo2: "private"})
		})
		key := fileFingerprint(t, path, rowKey(1))
		refusedUnchanged(t, path, valued(base, jsonValue[caseTwinB]()), wantContract(diff("app", "app.t", notKept(fileFingerprint(t, path, []byte("foo")), key))))
		cl := base.kind("app", true)
		path = createContract(t, valued(cl, jsonValue[caseTwinA]()))
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"foo":"private"}`})
		clearsOne("app.t", bolttable.ClearDescriptor)(t, path, valued(cl, jsonValue[caseTwinB]()), "build-b")
	})
	t.Run("two map keys that differ only in case", func(t *testing.T) {
		cl := base.kind("app", true)
		path := createContract(t, valued(cl, jsonValue[labelsRow]()))
		withTable(t, path, valued(cl, jsonValue[labelsRow]()), "build-a", "app.t", func(db *bolttable.DB, tb *bolttable.Table[uint64, labelsRow]) {
			putIn(t, db, tb, 1, &labelsRow{Labels: map[string]int{"A": 1, "a": 2}})
		})
		before := namespaceBytes(t, path, "app")
		build := valued(cl, jsonValue[labelsPlus]())
		opensUnder(t, path, build, "build-b")
		wantManifestOf(t, path, build, "app", nil)
		if after := namespaceBytes(t, path, "app"); !slices.Equal(before[1:], after[1:]) {
			t.Errorf("the open changed the rows: %q, were %q", after[1:], before[1:])
		}
	})
}

func TestDecodePassSkipsDamagedRows(t *testing.T) {
	base := storedPair()
	path := createContract(t, valued(base, jsonValue[metaHold]()))
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"meta":{"x":1}}`, 2: `{"meta":`, 3: `{"meta":{"x":3}} {}`, 4: `{"meta":{"x":4}}`})
	build := valued(base, jsonValue[metaX]())
	var damaged []bolttable.DamagedRows
	withTable(t, path, build, "build-b", "app.t", func(db *bolttable.DB, _ *bolttable.Table[uint64, metaX]) {
		damaged = db.UpgradeReport().Damaged
		r, err := db.Report(t.Context())
		if err != nil || !reflect.DeepEqual(r.Upgrade.Damaged, damaged) {
			t.Errorf("Report = %+v, %v; want its Upgrade.Damaged %+v", r, err, damaged)
		}
	})
	if len(damaged) != 1 || damaged[0].Namespace != "app" || damaged[0].Table != "app.t" || damaged[0].Count != 2 || len(damaged[0].Keys) != 2 {
		t.Fatalf("the open report's damaged rows = %+v, want rows 2 and 3 of app.t", damaged)
	}
	wantManifestOf(t, path, build, "app", nil)
	withTable(t, path, build, "build-c", "app.t", func(db *bolttable.DB, tb *bolttable.Table[uint64, metaX]) {
		err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return tb.Put(tx, 2, &metaX{}) })
		if ce, ok := errors.AsType[*bolttable.CorruptError](err); !ok || ce.What != bolttable.CorruptRowValue {
			t.Errorf("Put over the damaged row: %v, want a *CorruptError CorruptRowValue", err)
		} else if !slices.Contains(damaged[0].Keys, ce.Key) {
			t.Errorf("the damaged row's fingerprint %q is not among the report's %q", ce.Key, damaged[0].Keys)
		}
		if len(db.UpgradeReport().Damaged) != 0 {
			t.Errorf("an open whose pass did not run reports %+v", db.UpgradeReport().Damaged)
		}
		var deleted bool
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) (err error) {
			deleted, err = tb.DeleteDamaged(tx, 2)
			return err
		}); err != nil || !deleted {
			t.Fatalf("DeleteDamaged of the damaged row = %v, %v, want true, nil", deleted, err)
		}
		if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
			_, found, err := tb.Get(r, 2)
			if found {
				t.Error("the damaged row is still stored after DeleteDamaged")
			}
			return err
		}); err != nil {
			t.Error(err)
		}
	})
}

func TestDecodePassOverAMissingRowsBucket(t *testing.T) {
	base := storedPair()
	path := createContract(t, valued(base, jsonValue[metaHold]()))
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte("app")).Bucket([]byte("app.t")).DeleteBucket([]byte("r"))
	})
	build := valued(base, jsonValue[metaX]())
	want := func(t *testing.T, what string, err error) {
		t.Helper()
		ce, ok := errors.AsType[*bolttable.CorruptError](err)
		if !ok || ce.What != bolttable.CorruptMissing || ce.Namespace != "app" || ce.Table != "app.t" {
			t.Errorf("%s = %v, want a *CorruptError CorruptMissing naming app.t", what, err)
		}
	}
	refusedUnchanged(t, path, build, func(t *testing.T, err error) { want(t, "Open", err) })
	db, err := bolttable.OpenReadOnly(t.Context(), path, build.schema(t), bolttable.ReadOptions{})
	if db != nil {
		_ = db.Close(closeContext(t))
	}
	want(t, "OpenReadOnly", err)
}

func TestDecodePassBelowOpaqueAndAny(t *testing.T) {
	base := storedPair()
	path := createContract(t, valued(base, jsonValue[opaqueMembers]()))
	putRows(t, path, "app", "app.t", map[uint64]string{
		1: `{"raw":{"n":1,"n":2,"m":[1.0,{"k":"v"}]},"any":{"a":{"b":[1.0,2e1,null]},"c":"d"},"leaf":"x"}`,
	})
	build := valued(base, jsonValue[opaqueMembersPlus]())
	opensUnder(t, path, build, "build-b")
	wantManifestOf(t, path, build, "app", nil)
}

func TestMemberReservationAuthorisesResidue(t *testing.T) {
	base := storedPair()
	path := createContract(t, valued(base, jsonValue[capHoldRow]()))
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"Hold":"h","n":1}`, 2: `{"Hold":"","n":2}`})
	b := base.with("app.t", func(d *ctable) {
		d.drops = []bolttable.Dropped{{Path: bolttable.Member("Hold"), Revision: "a+j1"}}
	})
	opensUnder(t, path, b, "build-b")
	before := namespaceBytes(t, path, "app")
	c := valued(base, jsonValue[moreMembers]())
	opensUnder(t, path, c, "build-c")
	if after := namespaceBytes(t, path, "app"); !slices.Equal(before[1:], after[1:]) {
		t.Errorf("C's open changed the rows: %q, were %q", after[1:], before[1:])
	}
	// C's manifest keeps B's reservation beside C's own declaration.
	wantManifestOf(t, path, c.with("app.t", func(d *ctable) { d.drops = b.tables[0].drops }), "app", nil)
}

func TestDecodePassReportsEveryPath(t *testing.T) {
	base := storedPair()
	path := createContract(t, valued(base, jsonValue[twoPaths]()))
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"a":"x","n":1}`, 2: `{"n":2}`, 3: `{"b":"y","n":3}`})
	refusedUnchanged(t, path, base, wantContract(diff("app", "app.t",
		notKept(fileFingerprint(t, path, []byte("a")), fileFingerprint(t, path, rowKey(1))),
		notKept(fileFingerprint(t, path, []byte("b")), fileFingerprint(t, path, rowKey(3))))))
}

// A finding's rows are named by up to 8 fingerprints, in key order.
func TestDecodePassKeepsEightKeys(t *testing.T) {
	base := storedPair()
	path := createContract(t, valued(base, jsonValue[holdRow]()))
	rows := map[uint64]string{}
	var keys []string
	for k := uint64(1); k <= 12; k++ {
		rows[k] = `{"hold":"h","n":1}`
	}
	putRows(t, path, "app", "app.t", rows)
	for k := uint64(1); k <= 8; k++ {
		keys = append(keys, fileFingerprint(t, path, rowKey(k)))
	}
	refusedUnchanged(t, path, base, wantContract(diff("app", "app.t", notKept(fileFingerprint(t, path, []byte("hold")), keys...))))
}

func TestDecodePassClearableTableIsCleared(t *testing.T) {
	cl := storedPair().kind("app", true)
	path := createContract(t, valued(cl, jsonValue[holdRow]()))
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"hold":"h","n":1}`})
	want := notKept(fileFingerprint(t, path, []byte("hold")), fileFingerprint(t, path, rowKey(1)))
	entries, _ := openPending(t, path, cl, "build-b")
	if len(entries) != 1 || entries[0].Table != "app.t" || entries[0].Reason != bolttable.ClearDescriptor {
		t.Fatalf("PendingResets = %+v, want one descriptor entry for app.t", entries)
	}
	if f := entries[0].Findings; len(f) != 1 || f[0].Declaration != want.Declaration || !slices.Equal(f[0].Keys, want.Keys) {
		t.Errorf("the entry's findings = %+v, want %+v", f, want)
	}
	if n := storedRowCount(t, path, "app", "app.t"); n != 0 {
		t.Errorf("app.t holds %d rows after its clear", n)
	}
}

func TestHotfixRewriteRefused(t *testing.T) {
	work := func(def valueDef) contract {
		return contract{namespaces: []cns{{id: "work"}}, tables: []ctable{{value: def, ns: "work", id: "work.tasks", prefix: 1, rev: "a"}}}
	}
	v21, v22 := work(jsonValue[taskTitle]()), work(jsonValue[taskExempt]())
	path := createContract(t, v21)
	withTable(t, path, v22, "v2.2", "work.tasks", func(db *bolttable.DB, tb *bolttable.Table[uint64, taskExempt]) {
		putIn(t, db, tb, 1, &taskExempt{Title: "a", Exempt: true})
		putIn(t, db, tb, 2, &taskExempt{Title: "b"})
	})
	refusedUnchanged(t, path, v21, func(t *testing.T, err error) {
		t.Helper()
		wantContractErr(t, err, diff("work", "work.tasks", notKept(fileFingerprint(t, path, []byte("exempt")), fileFingerprint(t, path, rowKey(1)), fileFingerprint(t, path, rowKey(2)))))
	})
	withTable(t, path, v22, "v2.2", "work.tasks", func(db *bolttable.DB, tb *bolttable.Table[uint64, taskExempt]) {
		view(t, db, func(r *bolttable.ReadTx) {
			if v, ok, err := tb.Get(r, 1); err != nil || !ok || !v.Exempt {
				t.Errorf("Get(1) = %+v, %v, %v, want Exempt intact", v, ok, err)
			}
		})
	})
}

// A member added, then the build rolled back, each run the pass, and the
// descriptor is recorded only when it passes.
func TestDescriptorDifferenceRunsDecodePassBothWays(t *testing.T) {
	base := storedPair()
	path := createContract(t, base)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`, 2: `{"n":2}`})
	added := valued(base, jsonValue[moreMembers]())
	read := countPassRows(t)
	opensUnder(t, path, added, "build-b")
	if n := read(); n != 2 {
		t.Errorf("the forward pass read %d rows, want 2", n)
	}
	wantManifestOf(t, path, added, "app", nil)
	putRows(t, path, "app", "app.t", map[uint64]string{3: `{"n":3,"extra":"e"}`})
	refusedUnchanged(t, path, base, wantContract(diff("app", "app.t", notKept(fileFingerprint(t, path, []byte("extra")), fileFingerprint(t, path, rowKey(3))))))
	if n := read(); n != 5 {
		t.Errorf("the passes read %d rows, want 5", n)
	}
	putRows(t, path, "app", "app.t", map[uint64]string{3: `{"n":3}`})
	opensUnder(t, path, base, "build-c")
	wantManifestOf(t, path, base, "app", nil)
	// An equal descriptor in a format the build does not mark superseded
	// runs no pass.
	opensUnder(t, path, base, "build-d")
	if n := read(); n != 8 {
		t.Errorf("the passes read %d rows, want 8: an open over an equal descriptor read rows", n)
	}
}

// A drop authorises discarding only the member at its exact stored path,
// under the value codec revision it names.
func TestDroppedBindsExactMember(t *testing.T) {
	base := storedPair()
	both := valued(base, jsonValue[bothHolds]())
	path := createContract(t, both)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"Hold":"H","hold":"h","n":1}`})
	key := fileFingerprint(t, path, rowKey(1))
	dropping := func(paths ...string) contract {
		return base.with("app.t", func(d *ctable) {
			for _, p := range paths {
				d.drops = append(d.drops, bolttable.Dropped{Path: bolttable.Member(p), Revision: "a+j1"})
			}
		})
	}
	refusedUnchanged(t, path, dropping("hold"), wantContract(diff("app", "app.t", notKept(fileFingerprint(t, path, []byte("Hold")), key))))
	opensUnder(t, path, dropping("hold", "Hold"), "build-b")
}

type bothHolds struct {
	Hold  string `json:"Hold"`
	Hold2 string `json:"hold"`
	N     int    `json:"n"`
}

func FuzzDecodePass(f *testing.F) {
	for _, s := range []string{`{"n":1}`, `{"n":1,"x":2}`, `{"n":null}`, `{"n":1.5}`, `[]`, `"s"`, `{"n":1,"n":2}`, `{"N":3}`, `{`, `1e400`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		findings, damaged := bolttable.DecodePassRow[row](b)
		if damaged {
			if json.Valid(b) {
				t.Errorf("%q is valid JSON and was counted damaged", b)
			}
			return
		}
		var v row
		if json.Unmarshal(b, &v) != nil {
			return
		}
		// Every top-level member the type lacks is reported not kept.
		var top map[string]json.RawMessage
		if json.Unmarshal(b, &top) == nil {
			for name := range top {
				if name != "n" && !slices.Contains(findings, "member "+bolttable.PassFingerprint(name)+" (not kept)") {
					t.Errorf("%q: member %q is not reported; findings %q", b, name, findings)
				}
			}
		}
		// The re-encoding of a row that decodes passes in its turn.
		again, _ := json.Marshal(&v)
		if f, dmg := bolttable.DecodePassRow[row](again); dmg || len(f) > 0 {
			t.Errorf("the re-encoding %q of %q gives %q", again, b, f)
		}
	})
}

// withTable opens path under c with build and calls fn with the table of
// ID id, its values V.
func withTable[V any](t *testing.T, path string, c contract, build, id string, fn func(db *bolttable.DB, tb *bolttable.Table[uint64, V])) {
	t.Helper()
	s, tables := c.declare(t)
	tb, ok := tables[id].(*bolttable.Table[uint64, V])
	if !ok {
		t.Fatalf("table %q holds %T", id, tables[id])
	}
	db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app", Build: build})
	if err != nil {
		t.Fatalf("Open under %s: %v", build, err)
	}
	defer closeDB(t, db)
	fn(db, tb)
}

// putIn writes v at k in one Update.
func putIn[V any](t *testing.T, db *bolttable.DB, tb *bolttable.Table[uint64, V], k uint64, v *V) {
	t.Helper()
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return tb.Put(tx, k, v) }); err != nil {
		t.Fatalf("Put(%d): %v", k, err)
	}
}

func init() {
	storedBytesCases = append(storedBytesCases, storedBytesCase{"the decode pass", func(t *testing.T, marker string, logger *slog.Logger) error {
		base := storedPair()
		path := createContract(t, valued(base, jsonValue[labelsRow]()))
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"labels":{"` + marker + `":1},"` + marker + `":"` + marker + `"}`})
		db, err := bolttable.Open(t.Context(), path, valued(base, jsonValue[labelsPlus]()).schema(t), bolttable.Options{Name: "app", Build: "build-b", Logger: logger})
		if db != nil {
			closeDB(t, db)
		}
		if _, ok := errors.AsType[*bolttable.ContractError](err); !ok {
			t.Errorf("err = %v, want a *ContractError", err)
		}
		return err
	}})
}
