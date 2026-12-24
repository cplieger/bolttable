package bolttable_test

import (
	"encoding/binary"
	"encoding/json"
	"github.com/cplieger/bolttable/v2"
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"go.etcd.io/bbolt"
)

// ackAll acknowledges every entry PendingResets lists in tx.
func ackAll(tx *bolttable.Tx) error {
	entries, err := tx.Read().PendingResets()
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := tx.AckClear(e.Namespace, e.Table, e.Generation); err != nil {
			return err
		}
	}
	return nil
}

// bind binds an Op at now to tx.
func bind(tx *bolttable.Tx, now time.Time) error { return tx.SetOp(bolttable.Op{Now: now}) }

// clearHooks is what the declared functions and BeforeCommit of
// txClearContract call while a test arms them: each runs try once and
// records its answer.
type clearHooks struct {
	try func() error
	got []error
	mu  sync.Mutex
}

func (h *clearHooks) arm(try func() error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.try, h.got = try, nil
}

func (h *clearHooks) fire() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.try != nil {
		h.got = append(h.got, h.try())
		h.try = nil
	}
}

func (h *clearHooks) answers() []error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.got)
}

// clearIn runs one Update of db that binds an Op, clears tb with Tx.Clear,
// then runs then, and answers the Update's error.
func clearIn(t *testing.T, db *bolttable.DB, tb *bolttable.Table[uint64, row], then func(tx *bolttable.Tx) error) error {
	t.Helper()
	return db.Update(t.Context(), func(tx *bolttable.Tx) error {
		if err := bind(tx, time.Now()); err != nil {
			return err
		}
		if err := tx.Clear(tb); err != nil {
			return err
		}
		return then(tx)
	})
}

// clearable is storedPair with namespace app clearable.
func clearable() contract { return storedPair().kind("app", true) }

// cns is a namespace of a contract; its name is its ID.
type cns struct {
	id        string
	clearable bool
}

type contract struct {
	// structures declares indexes, counters and cascades over the tables
	// whose values are row, by table ID, once every table is declared.
	structures func(t *testing.T, tables map[string]*bolttable.Table[uint64, row])
	schemaName string // "app" when empty
	namespaces []cns
	tables     []ctable
}

// schema declares c under the schema name "app".
func (c contract) schema(t *testing.T) *bolttable.Schema {
	t.Helper()
	s, _ := c.declare(t)
	return s
}

// declare declares c under the schema name "app" and answers its tables
// by ID.
func (c contract) declare(t *testing.T) (*bolttable.Schema, map[string]remover) {
	t.Helper()
	s := mustSchema(t, cmpOr(c.schemaName, "app"))
	all := map[string]remover{}
	nss := map[string]*bolttable.Namespace{}
	rows := map[string]*bolttable.Table[uint64, row]{}
	for _, n := range c.namespaces {
		nss[n.id] = mustNamespace(t, s, n.id, bolttable.NamespaceOptions{ID: n.id, Clearable: n.clearable})
	}
	for _, d := range c.tables {
		value := d.value
		if value == nil {
			value = jsonValue[row]()
		}
		o := d.o
		o.ID = d.id
		tb, err := value(nss[d.ns], d.prefix, cmpOr(d.name, d.id), o, bolttable.JSONOptions{Revision: d.rev, Dropped: d.drops})
		if err != nil {
			t.Fatalf("DefineTable(%q): %v", d.id, err)
		}
		for _, r := range d.removals {
			if err := tb.Remove(r); err != nil {
				t.Fatalf("Remove on %q: %v", d.id, err)
			}
		}
		all[d.id] = tb
		if rt, ok := tb.(*bolttable.Table[uint64, row]); ok {
			rows[d.id] = rt
		}
	}
	if c.structures != nil {
		c.structures(t, rows)
	}
	return s, all
}

// with answers c with the table of ID id changed by change.
func (c contract) with(id string, change func(*ctable)) contract {
	out := c
	out.namespaces, out.tables = slices.Clone(c.namespaces), slices.Clone(c.tables)
	for i := range out.tables {
		if out.tables[i].id == id {
			change(&out.tables[i])
		}
	}
	return out
}

// kind answers c with namespace id's kind set to clearable.
func (c contract) kind(id string, clearable bool) contract {
	out := c
	out.namespaces, out.tables = slices.Clone(c.namespaces), slices.Clone(c.tables)
	for i := range out.namespaces {
		if out.namespaces[i].id == id {
			out.namespaces[i].clearable = clearable
		}
	}
	return out
}

// declaring answers c with structures declaring its indexes, counters and
// cascades.
func (c contract) declaring(structures func(t *testing.T, tables map[string]*bolttable.Table[uint64, row])) contract {
	out := c
	out.structures = structures
	return out
}

// copyNumbers lists the numbers of the copies the opens of path took,
// newest first.
func copyNumbers(t *testing.T, path string) []int {
	t.Helper()
	copies, err := bolttable.Copies(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	var out []int
	for _, c := range copies {
		if c.Generation != "" {
			t.Errorf("copy %s is an install's copy", c.Path)
		}
		out = append(out, c.N)
	}
	return out
}

// createAtLayout creates a store while the build serves layout.
func createAtLayout(t *testing.T, layout uint32) string {
	t.Helper()
	restore := bolttable.SetServedLayout(layout)
	defer restore()
	return newStore(t)
}

// createContract's store is closed when it returns.
func createContract(t *testing.T, c contract) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, c.schema(t), bolttable.Options{Name: "app"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return path
}

// ctable is a table of a contract; name defaults to the ID and value to
// jsonValue[row].
type ctable struct {
	value    valueDef
	ns       string
	id       string
	name     string
	rev      string
	drops    []bolttable.Dropped
	removals []bolttable.Removal
	o        bolttable.TableOptions
	prefix   byte
}

// declareRows declares c and answers its schema with its row tables by ID.
func declareRows(t *testing.T, c contract) (*bolttable.Schema, map[string]*bolttable.Table[uint64, row]) {
	t.Helper()
	s, all := c.declare(t)
	rows := map[string]*bolttable.Table[uint64, row]{}
	for id, tb := range all {
		if rt, ok := tb.(*bolttable.Table[uint64, row]); ok {
			rows[id] = rt
		}
	}
	return s, rows
}

// diff is one table's difference with its findings.
func diff(ns, table string, findings ...bolttable.Finding) bolttable.Difference {
	return bolttable.Difference{Namespace: ns, Table: table, Name: table, Findings: findings}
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

func finding(r bolttable.FindingReason, declaration string) bolttable.Finding {
	return bolttable.Finding{Reason: r, Declaration: declaration}
}

func jsonValue[V any]() valueDef {
	return func(ns *bolttable.Namespace, prefix byte, name string, o bolttable.TableOptions, jo bolttable.JSONOptions) (remover, error) {
		return bolttable.DefineTable(ns, prefix, name, bolttable.Uint64Key{}, bolttable.JSON[V](jo), o)
	}
}

// manifestOnFile answers the manifest stored for namespace ns.
func manifestOnFile(t *testing.T, path, ns string) []byte {
	t.Helper()
	var b []byte
	readEngine(t, path, func(tx *bbolt.Tx) error {
		b = slices.Clone(tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("manifest")).Get([]byte(ns)))
		return nil
	})
	return b
}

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

// newTxClearStore is txClearStoreOf over txClearContract.
func newTxClearStore(t *testing.T, o bolttable.Options) (*bolttable.DB, map[string]*bolttable.Table[uint64, row], string) {
	t.Helper()
	c := txClearContract(&clearHooks{})
	s, tables := declareRows(t, c)
	db, path := txClearStoreOf(t, c, s, o)
	return db, tables, path
}

// openPending reads once the open's retired deletion has finished, and
// closes the open before it returns.
func openPending(t *testing.T, path string, c contract) ([]bolttable.JournalEntry, [16]byte) {
	t.Helper()
	db, err := bolttable.Open(t.Context(), path, c.schema(t), bolttable.Options{Name: "app"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closeAtEnd(t, db)
	if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
		t.Fatalf("the retired area's deletion: %v", err)
	}
	entries, epoch := pendingOf(t, db), db.Epoch()
	closeDB(t, db)
	return entries, epoch
}

// openUnder's DB closes when the test ends.
func openUnder(t *testing.T, path string, c contract) (*bolttable.DB, map[string]*bolttable.Table[uint64, row]) {
	t.Helper()
	s, all := c.declare(t)
	db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closeAtEnd(t, db)
	rows := map[string]*bolttable.Table[uint64, row]{}
	for id, tb := range all {
		if rt, ok := tb.(*bolttable.Table[uint64, row]); ok {
			rows[id] = rt
		}
	}
	return db, rows
}

// putJournalEntry writes a pending entry of table id of namespace ns at
// table generation 1, its reason reason and its At the epoch.
func putJournalEntry(t *testing.T, path, ns, id, reason string) {
	t.Helper()
	str := func(b []byte, s string) []byte { return append(binary.AppendUvarint(b, uint64(len(s))), s...) }
	v := binary.BigEndian.AppendUint64(binary.AppendUvarint(str(str(nil, reason), ""), 0), 0)
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		j, err := tx.Bucket(bolttable.LibraryBucket).CreateBucketIfNotExists([]byte("journal"))
		if err != nil {
			return err
		}
		return j.Put(binary.BigEndian.AppendUint64([]byte(ns+"\x00"+id+"\x00"), 1), v)
	})
}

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

// putStoredRow writes one row under table id of namespace ns through the
// engine, so the table holds a row whatever the value encoding is.
func putStoredRow(t *testing.T, path, ns, id, value string) {
	t.Helper()
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte(ns)).Bucket([]byte(id)).Bucket([]byte("r")).Put([]byte{0, 0, 0, 0, 0, 0, 0, 1}, []byte(value))
	})
}

func revised(c contract, id, rev string) contract {
	return c.with(id, func(d *ctable) { d.rev = rev })
}

// rowKey is a uint64 table key's stored encoding.
func rowKey(k uint64) []byte { return binary.BigEndian.AppendUint64(nil, k) }

// storedPair is the stored contract most cases change: app.t at prefix 1
// and app.u at prefix 2 in the durable namespace app.
func storedPair() contract {
	return contract{
		namespaces: []cns{{id: "app"}},
		tables:     []ctable{{ns: "app", id: "app.t", prefix: 1, rev: "a"}, {ns: "app", id: "app.u", prefix: 2, rev: "a"}},
	}
}

// txClearContract is the clearable namespace app (app.t and app.v in group
// app.g, app.c a cascade child of app.t, app.w outside every closure) and
// the kept namespace app.k (app.k1, whose index by_n and cascade k1_w into
// app.w call h).
func txClearContract(h *clearHooks) contract {
	return contract{
		namespaces: []cns{{id: "app", clearable: true}, {id: "app.k"}},
		tables: []ctable{
			{ns: "app", id: "app.t", prefix: 1, rev: "a", o: bolttable.TableOptions{ClearGroup: "app.g"}},
			{ns: "app", id: "app.c", prefix: 2, rev: "a"},
			{ns: "app", id: "app.v", prefix: 3, rev: "a", o: bolttable.TableOptions{ClearGroup: "app.g"}},
			{ns: "app", id: "app.w", prefix: 4, rev: "a"},
			{ns: "app.k", id: "app.k1", prefix: 5, rev: "a"},
		},
	}.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		declareCascade(t, tables["app.t"], tables["app.c"], "owns", "c1")
		entries := func(k uint64, v *row) ([]bolttable.Entry, error) {
			h.fire()
			return rowEntries(k, v)
		}
		if _, err := bolttable.DefineIndex(tables["app.k1"], "by_n", bolttable.IndexOptions{Revision: "i1"}, entries); err != nil {
			t.Fatal(err)
		}
		prefix := func(k uint64) []byte {
			h.fire()
			return rowKey(k)
		}
		if _, err := bolttable.DefineCascadePrefix(tables["app.k1"], tables["app.w"], "k1_w", prefix, bolttable.CascadeOptions[uint64, uint64, row]{Revision: "c1"}); err != nil {
			t.Fatal(err)
		}
	})
}

// valued answers c with app.t's values of type def.
func valued(c contract, def valueDef) contract {
	return c.with("app.t", func(d *ctable) { d.value = def })
}

// wantContract requires err to be a *ContractError naming exactly tables,
// that matches ErrNewerBuild, never ErrWriteFenced, and classes newer.
func wantContract(tables ...bolttable.Difference) func(t *testing.T, err error) {
	return func(t *testing.T, err error) {
		t.Helper()
		wantContractErr(t, err, tables...)
	}
}
