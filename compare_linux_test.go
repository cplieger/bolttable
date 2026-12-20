package bolttable_test

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// The comparison's tests build the stored file with one contract and open
// it with a second, both in this binary over the same IDs.

// remover is a declared table, which takes tombstones.
type remover interface {
	Remove(r bolttable.Removal) error
}

// valueDef declares a table whose values are one JSON type.
type valueDef func(ns *bolttable.Namespace, prefix byte, name string, o bolttable.TableOptions, jo bolttable.JSONOptions) (remover, error)

func jsonValue[V any]() valueDef {
	return func(ns *bolttable.Namespace, prefix byte, name string, o bolttable.TableOptions, jo bolttable.JSONOptions) (remover, error) {
		return bolttable.DefineTable(ns, prefix, name, bolttable.Uint64Key{}, bolttable.JSON[V](jo), o)
	}
}

// jsonStringKey is jsonValue with string keys.
func jsonStringKey[V any]() valueDef {
	return func(ns *bolttable.Namespace, prefix byte, name string, o bolttable.TableOptions, jo bolttable.JSONOptions) (remover, error) {
		return bolttable.DefineTable(ns, prefix, name, bolttable.StringKey{}, bolttable.JSON[V](jo), o)
	}
}

// The value types the cases change between builds.
type (
	count32 struct {
		Count int32 `json:"count"`
	}
	count64 struct {
		Count int64 `json:"count"`
	}
	limitPtr struct {
		Limit *int `json:"limit"`
	}
	limitInt struct {
		Limit int `json:"limit"`
	}
	holdRow struct {
		Hold string `json:"hold"`
		N    int    `json:"n"`
	}
	rawRow struct {
		V json.RawMessage `json:"v"`
	}
	anyValue struct {
		V any `json:"v"`
	}
	tagsRow struct {
		Tags []string `json:"tags"`
	}
	tagsOmit struct {
		Tags []string `json:"tags,omitempty"`
	}
	labelsRow struct {
		Labels map[string]int `json:"labels"`
	}
	labelsOmit struct {
		Labels map[string]int `json:"labels,omitzero"`
	}
	atRow struct {
		At time.Time `json:"at"`
	}
	atOmitZero struct {
		At time.Time `json:"at,omitzero"`
	}
	nOmitEmpty struct {
		N int `json:"n,omitempty"`
	}
	nOmitBoth struct {
		N int `json:"n,omitempty,omitzero"`
	}
	nString struct {
		N string `json:"n,omitempty"`
	}
	capHoldRow struct {
		Hold string `json:"Hold"`
		N    int    `json:"n"`
	}
	moreMembers struct {
		N     int    `json:"n"`
		Extra string `json:"extra"`
	}
)

// cns is a namespace of a contract; its name is its ID.
type cns struct {
	id        string
	clearable bool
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

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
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

// rowEntries is an index's entries for a row: one, the row's N.
func rowEntries(_ uint64, v *row) ([]bolttable.Entry, error) {
	return []bolttable.Entry{{Key: []byte(strconv.Itoa(v.N))}}, nil
}

// declareIndex declares index name on tb under revision, unique or not,
// its entries rowEntries.
func declareIndex(t *testing.T, tb *bolttable.Table[uint64, row], name, revision string, unique bool) {
	t.Helper()
	if _, err := bolttable.DefineIndex(tb, name, bolttable.IndexOptions{Unique: unique, Revision: revision}, rowEntries); err != nil {
		t.Fatalf("DefineIndex(%q): %v", name, err)
	}
}

// declareCounter declares counter name on tb under revision, each row
// weighing 1.
func declareCounter(t *testing.T, tb *bolttable.Table[uint64, row], name, revision string) *bolttable.Counter[uint64, row] {
	t.Helper()
	c, err := bolttable.DefineCounter(tb, name, bolttable.CounterOptions{Revision: revision}, func(uint64, *row) (int64, error) { return 1, nil })
	if err != nil {
		t.Fatalf("DefineCounter(%q): %v", name, err)
	}
	return c
}

// declareCascade declares the ownerless prefix cascade name from parent
// to child under revision: a parent row's children are the child rows
// at its key.
func declareCascade(t *testing.T, parent, child *bolttable.Table[uint64, row], name, revision string) {
	t.Helper()
	prefix := func(k uint64) []byte { return binary.BigEndian.AppendUint64(nil, k) }
	if _, err := bolttable.DefineCascadePrefix(parent, child, name, prefix, bolttable.CascadeOptions[uint64, uint64, row]{Revision: revision}); err != nil {
		t.Fatalf("DefineCascadePrefix(%q): %v", name, err)
	}
}

// storedPair is the stored contract most cases change: app.t at prefix 1
// and app.u at prefix 2 in the durable namespace app.
func storedPair() contract {
	return contract{
		namespaces: []cns{{id: "app"}},
		tables:     []ctable{{ns: "app", id: "app.t", prefix: 1, rev: "a"}, {ns: "app", id: "app.u", prefix: 2, rev: "a"}},
	}
}

// createContract's store is closed when it returns.
func createContract(t *testing.T, c contract) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
		return bolttable.Create(t.Context(), path, c.schema(t), bolttable.Options{Name: "app"}, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return path
}

// openContract closes the DB before it returns.
func openContract(t *testing.T, path string, c contract) error {
	t.Helper()
	db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
		return bolttable.Open(t.Context(), path, c.schema(t), bolttable.Options{Name: "app"})
	})
	if db != nil {
		closeDB(t, db)
	}
	return err
}

// opensUnder requires the open of path under c to succeed.
func opensUnder(t *testing.T, path string, c contract) {
	t.Helper()
	if err := openContract(t, path, c); err != nil {
		t.Fatalf("Open: %v", err)
	}
}

// refusedUnchanged opens path under c and requires check to accept the
// answer, with the directory byte-identical.
func refusedUnchanged(t *testing.T, path string, c contract, check func(t *testing.T, err error)) {
	t.Helper()
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	check(t, openContract(t, path, c))
	sameTree(t, dir, before)
}

// wantContract requires err to be a *ContractError naming exactly tables,
// that matches ErrNewerBuild, never ErrWriteFenced, and classes newer.
func wantContract(tables ...bolttable.Difference) func(t *testing.T, err error) {
	return func(t *testing.T, err error) {
		t.Helper()
		wantContractErr(t, err, tables...)
	}
}

// wantContractErr is wantContract over err.
func wantContractErr(t *testing.T, err error, tables ...bolttable.Difference) {
	t.Helper()
	ce, ok := errors.AsType[*bolttable.ContractError](err)
	if !ok {
		t.Fatalf("err = %v, want a *ContractError", err)
	}
	if !errors.Is(err, bolttable.ErrNewerBuild) || errors.Is(err, bolttable.ErrWriteFenced) {
		t.Errorf("err = %v: want it to match ErrNewerBuild and not ErrWriteFenced", err)
	}
	if c, ok := bolttable.OutageClass(err); !ok || c != bolttable.ClassNewer {
		t.Errorf("OutageClass = %q, %v, want newer", c, ok)
	}
	if !slices.EqualFunc(ce.Differences, tables, sameDifference) {
		t.Errorf("Differences = %+v,\nwant %+v", ce.Differences, tables)
	}
}

func sameDifference(a, b bolttable.Difference) bool {
	return a.Namespace == b.Namespace && a.Table == b.Table && a.Name == b.Name &&
		slices.EqualFunc(a.Findings, b.Findings, func(x, y bolttable.Finding) bool {
			return x.Reason == y.Reason && x.Declaration == y.Declaration && slices.Equal(x.Keys, y.Keys)
		})
}

// diff is one table's difference with its findings.
func diff(ns, table string, findings ...bolttable.Finding) bolttable.Difference {
	return bolttable.Difference{Namespace: ns, Table: table, Name: table, Findings: findings}
}

// nsDiff is namespace ns's own difference with its findings.
func nsDiff(ns string, findings ...bolttable.Finding) bolttable.Difference {
	return bolttable.Difference{Namespace: ns, Findings: findings}
}

func finding(r bolttable.FindingReason, declaration string) bolttable.Finding {
	return bolttable.Finding{Reason: r, Declaration: declaration}
}

// wantBlocked requires err to be the dev tag's ErrUpgradeBlocked refusal
// naming this build, the step and the table, and no *ContractError.
func wantBlocked(step, table string) func(t *testing.T, err error) {
	return wantBlockedFor(step, table, "")
}

// wantBlockedFor is wantBlocked with the declaration that needs the step
// named too, when declaration is not empty.
func wantBlockedFor(step, table, declaration string) func(t *testing.T, err error) {
	return func(t *testing.T, err error) {
		t.Helper()
		if !errors.Is(err, bolttable.ErrUpgradeBlocked) {
			t.Fatalf("err = %v, want ErrUpgradeBlocked", err)
		}
		if _, ok := errors.AsType[*bolttable.ContractError](err); ok {
			t.Errorf("err = %v is a *ContractError", err)
		}
		for _, n := range []string{"this build of bolttable", step, `"` + table + `"`, declaration} {
			if !strings.Contains(err.Error(), n) {
				t.Errorf("%q does not name %q", err, n)
			}
		}
	}
}

// putStoredRow writes one row under table id of namespace ns through the
// engine, so the table holds a row whatever the value encoding is.
func putStoredRow(t *testing.T, path, ns, id, value string) {
	t.Helper()
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte(ns)).Bucket([]byte(id)).Bucket([]byte("r")).Put([]byte{0, 0, 0, 0, 0, 0, 0, 1}, []byte(value))
	})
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

// rewriteManifest replaces namespace ns's stored manifest by change's
// answer.
func rewriteManifest(t *testing.T, path, ns string, change func(b []byte) []byte) {
	t.Helper()
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		mb := tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("manifest"))
		return mb.Put([]byte(ns), change(slices.Clone(mb.Get([]byte(ns)))))
	})
}

// wantManifestOf requires namespace ns's stored manifest to be the one c
// declares, each table at generation 1 unless generations names it.
func wantManifestOf(t *testing.T, path string, c contract, ns string, generations map[string]uint64) {
	t.Helper()
	g := map[string]uint64{}
	for _, d := range c.tables {
		g[d.id] = 1
	}
	maps.Copy(g, generations)
	if got, want := manifestOnFile(t, path, ns), bolttable.EncodeManifest(c.schema(t), ns, g); string(got) != string(want) {
		t.Errorf("manifest/%s = %x,\nwant %x", ns, got, want)
	}
}

func TestContractDifferenceRefusesOpen(t *testing.T) {
	base := storedPair()
	for _, c := range []struct {
		name   string
		build  contract
		before func(t *testing.T, path string)
		want   []bolttable.Difference
	}{
		{"a new table at a stored table's prefix", contract{
			namespaces: base.namespaces,
			tables:     []ctable{base.tables[0], {ns: "app", id: "app.v", prefix: 2, rev: "a"}},
		}, nil, []bolttable.Difference{diff("app", "app.v", finding(bolttable.FindingReserved, "prefix 2 (held by table [*])"))}},
		{
			"the declared prefix differs", base.with("app.t", func(d *ctable) { d.prefix = 3 }), nil,
			[]bolttable.Difference{diff("app", "app.t", finding(bolttable.FindingReserved, "prefix 3 (stored prefix 1)"))},
		},
		{"a table stored in another namespace", contract{
			namespaces: []cns{{id: "app"}, {id: "app.other"}},
			tables:     []ctable{base.tables[0], {ns: "app.other", id: "app.u", prefix: 2, rev: "a"}},
		}, nil, []bolttable.Difference{diff("app.other", "app.u", finding(bolttable.FindingReserved, "table ID app.u (held by namespace app)"))}},
		{"an unknown section", base, func(t *testing.T, path string) {
			rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.AddSection("app", b, "zz", "app.t") })
		}, []bolttable.Difference{diff("app", "app.t", finding(bolttable.FindingFeature, "section [*]"))}},
		{
			"the value codec revision", base.with("app.t", func(d *ctable) { d.rev = "b" }), nil,
			[]bolttable.Difference{diff("app", "app.t", finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])"))},
		},
		{
			"the key codec", base.with("app.t", func(d *ctable) { d.value = jsonStringKey[row]() }), nil,
			[]bolttable.Difference{diff("app", "app.t", finding(bolttable.FindingCodec, "key codec [*] (revision [*])"))},
		},
		{"an unknown descriptor format", base, func(t *testing.T, path string) {
			rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.SetDescriptorFormat("app", b, "app.t", 9) })
		}, []bolttable.Difference{diff("app", "app.t", finding(bolttable.FindingDescriptorFormat, "descriptor format d9"))}},
		{"a member's kind", base.with("app.t", func(d *ctable) { d.value = jsonValue[count64]() }), nil, nil},
		{"a reserved member", base, nil, nil},
		{
			"Sealed dropped over a row", base.with("app.t", func(d *ctable) { d.o.Sealed = false }), nil,
			[]bolttable.Difference{diff("app", "app.t", finding(bolttable.FindingSealed, "Sealed"))},
		},
		{
			"one side durable: stored as kept", base.kind("app", true).with("app.t", func(d *ctable) { d.rev = "b" }), nil,
			[]bolttable.Difference{diff("app", "app.t", storedAsKept(), finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])"))},
		},
		{
			"every changed table", base.with("app.t", func(d *ctable) { d.prefix = 3 }).with("app.u", func(d *ctable) { d.rev = "b" }), nil,
			[]bolttable.Difference{
				diff("app", "app.t", finding(bolttable.FindingReserved, "prefix 3 (stored prefix 1)")),
				diff("app", "app.u", finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])")),
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			stored := base
			switch {
			case strings.HasPrefix(c.name, "a member's kind"):
				stored = base.with("app.t", func(d *ctable) { d.value = jsonValue[count32]() })
				c.want = []bolttable.Difference{diff("app", "app.t", finding(bolttable.FindingMemberKind, `member "count"`))}
			case strings.HasPrefix(c.name, "a reserved member"):
				stored = base.with("app.t", func(d *ctable) {
					d.value, d.drops = jsonValue[row](), []bolttable.Dropped{{Path: bolttable.Member("hold"), Revision: "a+j1"}}
				})
				c.build = base.with("app.t", func(d *ctable) { d.value = jsonValue[holdRow]() })
				c.want = []bolttable.Difference{diff("app", "app.t", finding(bolttable.FindingReserved, `member "hold" (reserved under revision a+j1)`))}
			case strings.HasPrefix(c.name, "Sealed"):
				stored = base.with("app.t", func(d *ctable) { d.o.Sealed = true })
			case strings.HasPrefix(c.name, "one side"):
				stored = base.kind("app", false)
			}
			path := createContract(t, stored)
			putStoredRow(t, path, "app", "app.t", `{"n":1}`)
			if c.before != nil {
				c.before(t, path)
			}
			refusedUnchanged(t, path, c.build, wantContract(c.want...))
		})
	}
	t.Run("declared kept", func(t *testing.T) {
		path := createContract(t, base.kind("app", true))
		refusedUnchanged(t, path, base.kind("app", false).with("app.t", func(d *ctable) { d.rev = "b" }), wantContract(diff("app", "app.t",
			finding(bolttable.FindingClearBlocked, "declared kept"),
			finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])"))))
	})
}

func TestReadOnlyOpenReadsMatchingTable(t *testing.T) {
	t.Run("a differing table and a matching one", func(t *testing.T) {
		var count *bolttable.Counter[uint64, row]
		path := createContract(t, countingT(storedPair(), &count))
		putStoredRow(t, path, "app", "app.t", `{"n":1}`)
		putStoredRow(t, path, "app", "app.u", `{"n":2}`)
		build := countingT(storedPair().with("app.t", func(d *ctable) { d.rev = "b" }), &count)
		readOnly(t, path, build, func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
			want := diff("app", "app.t", finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])"))
			_, err := tables["app.t"].Sequence(r)
			wantContractErr(t, err, want)
			_, err = count.Total(r)
			wantContractErr(t, err, want)
			if v, found, err := tables["app.u"].Get(r, 1); err != nil || !found || v.N != 2 {
				t.Errorf("Get of the matching table = %+v, %v, %v, want {N:2}", v, found, err)
			}
			_, _, err = tables["app.t"].Get(r, 1)
			wantContractErr(t, err, want)
			// An edit of one answer reaches no later read's answer.
			if ce, ok := errors.AsType[*bolttable.ContractError](err); ok {
				ce.Differences[0].Findings[0].Declaration = "edited"
			}
			err = tables["app.t"].Scan(r, bolttable.Range{}, func(uint64, *row) (bool, error) { return true, nil })
			wantContractErr(t, err, want)
		})
	})
	t.Run("a View's refusals beside its marker", func(t *testing.T) {
		path := createContract(t, storedPair())
		putStoredRow(t, path, "app", "app.t", `{"n":1}`)
		build := storedPair().with("app.t", func(d *ctable) { d.rev = "b" })
		var tables map[string]*bolttable.Table[uint64, row]
		build.structures = func(_ *testing.T, m map[string]*bolttable.Table[uint64, row]) { tables = m }
		db, err := bolttable.OpenReadOnly(t.Context(), path, build.schema(t), bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		closeAtEnd(t, db)
		var kept *bolttable.ReadTx
		if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
			kept = r
			_, _, err := tables["app.t"].Get(r, 1)
			wantContractErr(t, err, diff("app", "app.t", finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])")))
			wantReentrant(t, db.View(r.Context(), viewNothing), "View")
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := tables["app.t"].Get(kept, 1); !errors.Is(err, bolttable.ErrTxDone) {
			t.Errorf("Get of the refused table through the ended ReadTx = %v, want ErrTxDone", err)
		}
	})
	t.Run("a table the decode pass finds a member on", func(t *testing.T) {
		path := createContract(t, valued(storedPair(), jsonValue[moreMembers]()))
		putStoredRow(t, path, "app", "app.t", `{"n":1,"extra":"e"}`)
		putStoredRow(t, path, "app", "app.u", `{"n":2}`)
		readOnly(t, path, storedPair(), func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
			_, _, err := tables["app.t"].Get(r, 1)
			want := diff("app", "app.t", notKept(fileFingerprint(t, path, []byte("extra")), fileFingerprint(t, path, rowKey(1))))
			wantContractErr(t, err, want)
			if ce, ok := errors.AsType[*bolttable.ContractError](err); ok {
				ce.Differences[0].Findings[0].Keys[0] = "edited"
			}
			_, _, err = tables["app.t"].Get(r, 1)
			wantContractErr(t, err, want)
			if v, found, err := tables["app.u"].Get(r, 1); err != nil || !found || v.N != 2 {
				t.Errorf("Get of the matching table = %+v, %v, %v, want {N:2}", v, found, err)
			}
		})
	})
	t.Run("a table whose decode pass is clean", func(t *testing.T) {
		path := createContract(t, valued(storedPair(), jsonValue[moreMembers]()))
		putStoredRow(t, path, "app", "app.t", `{"n":1}`)
		readOnly(t, path, storedPair(), func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
			if v, found, err := tables["app.t"].Get(r, 1); err != nil || !found || v.N != 1 {
				t.Errorf("Get = %+v, %v, %v, want {N:1}", v, found, err)
			}
		})
	})
	t.Run("a namespace's own difference", func(t *testing.T) {
		path := createContract(t, storedPair())
		rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.AddSection("app", b, "zz", "") })
		readOnly(t, path, storedPair(), func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
			for _, id := range []string{"app.t", "app.u"} {
				_, _, err := tables[id].Get(r, 1)
				wantContractErr(t, err, nsDiff("app", finding(bolttable.FindingFeature, "section [*]")))
			}
		})
	})
	t.Run("a table whose step the tag lacks", func(t *testing.T) {
		var count *bolttable.Counter[uint64, row]
		counted := func(revision string) contract {
			return storedPair().declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
				count = declareCounter(t, tables["app.t"], "n", revision)
			})
		}
		path := createContract(t, counted("1"))
		putStoredRow(t, path, "app", "app.t", `{"n":1}`)
		readOnly(t, path, counted("2"), func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
			_, _, err := tables["app.t"].Get(r, 1)
			wantBlocked("the rebuild", "app.t")(t, err)
			_, err = tables["app.t"].Sequence(r)
			wantBlocked("the rebuild", "app.t")(t, err)
			_, err = count.Total(r)
			wantBlocked("the rebuild", "app.t")(t, err)
			if _, found, err := tables["app.u"].Get(r, 1); err != nil || found {
				t.Errorf("Get of the matching table = %v, %v, want (false, nil)", found, err)
			}
		})
	})
	t.Run("a declared table the file does not hold", func(t *testing.T) {
		stored := storedPair()
		path := createContract(t, stored)
		var count *bolttable.Counter[uint64, row]
		build := stored.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			count = declareCounter(t, tables["app.v"], "n", "1")
		})
		build.tables = append(slices.Clone(stored.tables), ctable{ns: "app", id: "app.v", prefix: 3})
		readOnly(t, path, build, func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
			v := tables["app.v"]
			if _, found, err := v.Get(r, 1); err != nil || found {
				t.Errorf("Get = %v, %v, want (false, nil)", found, err)
			}
			visited := 0
			if err := v.Scan(r, bolttable.Range{}, func(uint64, *row) (bool, error) { visited++; return true, nil }); err != nil || visited != 0 {
				t.Errorf("Scan = %v after %d rows, want nothing visited", err, visited)
			}
			if n, err := count.Total(r); err != nil || n != 0 {
				t.Errorf("Total = %d, %v, want 0", n, err)
			}
			if n, err := v.Sequence(r); err != nil || n != 0 {
				t.Errorf("Sequence = %d, %v, want 0", n, err)
			}
		})
	})
}

// countingT answers c with the counter n declared on app.t, set in count.
func countingT(c contract, count **bolttable.Counter[uint64, row]) contract {
	return c.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		*count = declareCounter(t, tables["app.t"], "n", "1")
	})
}

// readOnly opens path read-only under c, runs fn in a View with c's
// row-valued tables by ID, and requires the directory byte-identical.
func readOnly(t *testing.T, path string, c contract, fn func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row])) {
	t.Helper()
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	var tables map[string]*bolttable.Table[uint64, row]
	inner := c.structures
	c.structures = func(t *testing.T, m map[string]*bolttable.Table[uint64, row]) {
		tables = m
		if inner != nil {
			inner(t, m)
		}
	}
	db, err := returns2(t, "OpenReadOnly", func() (*bolttable.ReadDB, error) {
		return bolttable.OpenReadOnly(t.Context(), path, c.schema(t), bolttable.ReadOptions{})
	})
	if err != nil {
		t.Fatalf("OpenReadOnly over a differing file: %v", err)
	}
	if err := returns(t, "the View", func() error {
		return db.View(t.Context(), func(r *bolttable.ReadTx) error { fn(r, tables); return nil })
	}); err != nil {
		t.Error(err)
	}
	if err := returns(t, "the store's Close", func() error { return db.Close(closeContext(t)) }); err != nil {
		t.Fatal(err)
	}
	sameTree(t, dir, before)
}

func TestCodecChangeOnKeptTableRefuses(t *testing.T) {
	base := storedPair()
	changed := func(c contract) contract { return c.with("app.t", func(d *ctable) { d.rev = "b" }) }
	t.Run("durable", func(t *testing.T) {
		path := createContract(t, base)
		putStoredRow(t, path, "app", "app.t", `{"n":1}`)
		refusedUnchanged(t, path, changed(base), wantContract(diff("app", "app.t",
			finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])"))))
	})
	t.Run("clearable on both sides", func(t *testing.T) {
		path := createContract(t, base.kind("app", true))
		putStoredRow(t, path, "app", "app.t", `{"n":1}`)
		clearsOne("app.t", bolttable.ClearCodec)(t, path, changed(base.kind("app", true)))
	})
	t.Run("clearable in the build only", func(t *testing.T) {
		path := createContract(t, base)
		putStoredRow(t, path, "app", "app.t", `{"n":1}`)
		refusedUnchanged(t, path, changed(base.kind("app", true)), wantContract(diff("app", "app.t",
			storedAsKept(), finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])"))))
	})
}

func TestMemberKindChangeIsCodecDifference(t *testing.T) {
	base := storedPair()
	for _, c := range []struct {
		name          string
		stored, build valueDef
		member, value string
	}{
		{"int32 to int64", jsonValue[count32](), jsonValue[count64](), `member "count"`, `{"count":1}`},
		{"*int to int", jsonValue[limitPtr](), jsonValue[limitInt](), `member "limit"`, `{"limit":null}`},
		{"int to *int", jsonValue[limitInt](), jsonValue[limitPtr](), `member "limit"`, `{"limit":1}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, base.with("app.t", func(d *ctable) { d.value = c.stored }))
			putStoredRow(t, path, "app", "app.t", c.value)
			refusedUnchanged(t, path, base.with("app.t", func(d *ctable) { d.value = c.build }),
				wantContract(diff("app", "app.t", finding(bolttable.FindingMemberKind, c.member))))
			refusedUnchanged(t, path, base.with("app.t", func(d *ctable) { d.value, d.rev = c.build, "b" }),
				wantContract(diff("app", "app.t", finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])"))))
		})
	}
}

func TestRawAndAnyAreDistinctKinds(t *testing.T) {
	base := storedPair()
	path := createContract(t, base.with("app.t", func(d *ctable) { d.value = jsonValue[rawRow]() }))
	putStoredRow(t, path, "app", "app.t", `{"v":{"n":1,"n":2}}`)
	refusedUnchanged(t, path, base.with("app.t", func(d *ctable) { d.value = jsonValue[anyValue]() }),
		wantContract(diff("app", "app.t", finding(bolttable.FindingMemberKind, `member "v"`))))
	clearable := base.kind("app", true)
	path = createContract(t, clearable.with("app.t", func(d *ctable) { d.value = jsonValue[rawRow]() }))
	clearsOne("app.t", bolttable.ClearMemberKind)(t, path, clearable.with("app.t", func(d *ctable) { d.value = jsonValue[anyValue]() }))
}

func TestEmissionPolicyRollback(t *testing.T) {
	base := storedPair()
	for _, c := range []struct {
		name          string
		stored, build valueDef
		member        string
	}{
		{"omitempty on a slice", jsonValue[tagsRow](), jsonValue[tagsOmit](), `member "tags"`},
		{"omitempty off a slice", jsonValue[tagsOmit](), jsonValue[tagsRow](), `member "tags"`},
		{"omitzero on a map", jsonValue[labelsRow](), jsonValue[labelsOmit](), `member "labels"`},
		{"omitzero through IsZero", jsonValue[atRow](), jsonValue[atOmitZero](), `member "at"`},
		{"a kind and an emission change at once", jsonValue[row](), jsonValue[nString](), `member "n"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, base.with("app.t", func(d *ctable) { d.value = c.stored }))
			refusedUnchanged(t, path, base.with("app.t", func(d *ctable) { d.value = c.build }),
				wantContract(diff("app", "app.t", finding(bolttable.FindingMemberKind, c.member))))
		})
	}
	for _, c := range []struct {
		name          string
		stored, build valueDef
	}{
		{"omitempty on an int", jsonValue[row](), jsonValue[nOmitEmpty]()},
		{"omitzero beside omitempty on an int", jsonValue[nOmitEmpty](), jsonValue[nOmitBoth]()},
	} {
		t.Run(c.name+" records the descriptor", func(t *testing.T) {
			path := createContract(t, base.with("app.t", func(d *ctable) { d.value = c.stored }))
			putStoredRow(t, path, "app", "app.t", `{"n":1}`)
			build := base.with("app.t", func(d *ctable) { d.value = c.build })
			opensUnder(t, path, build)
			wantManifestOf(t, path, build, "app", nil)
		})
	}
}

func TestSilentComparedAtEveryOpen(t *testing.T) {
	base := storedPair()
	silent := base.with("app.t", func(d *ctable) { d.o.Silent = true })
	path := createContract(t, silent)
	digests := func(c contract) []bolttable.DeclarationDigest {
		d, err := c.schema(t).Declarations()
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	if !slices.Equal(digests(silent), digests(base)) {
		t.Error("Silent changed the declaration digest")
	}
	opensUnder(t, path, base)
	wantManifestOf(t, path, base, "app", nil)
	opensUnder(t, path, silent)
	wantManifestOf(t, path, silent, "app", nil)
}

func TestIDMapCrossKind(t *testing.T) {
	held := finding(bolttable.FindingReserved, "namespace ID app.shared (held by table [*] of namespace app.live)")
	live := contract{
		namespaces: []cns{{id: "app.live"}},
		tables:     []ctable{{ns: "app.live", id: "app.shared", prefix: 1}, {ns: "app.live", id: "app.live.t", prefix: 2}},
	}
	t.Run("a declared namespace at a stored table's ID", func(t *testing.T) {
		path := createContract(t, live)
		build := contract{
			namespaces: []cns{{id: "app.live"}, {id: "app.shared"}},
			tables: []ctable{
				{ns: "app.live", id: "app.live.t", prefix: 2},
				{ns: "app.shared", id: "app.shared.a", prefix: 3},
				{ns: "app.shared", id: "app.shared.b", prefix: 4},
			},
		}
		refusedUnchanged(t, path, build, wantContract(nsDiff("app.shared", held)))
	})
	t.Run("a declared namespace with no table at a stored table's ID", func(t *testing.T) {
		path := createContract(t, live)
		build := contract{
			namespaces: []cns{{id: "app.live"}, {id: "app.shared"}},
			tables:     []ctable{{ns: "app.live", id: "app.live.t", prefix: 2}},
		}
		refusedUnchanged(t, path, build, wantContract(nsDiff("app.shared", held)))
	})
	t.Run("a declared namespace at a stored table's ID beside a table's own difference", func(t *testing.T) {
		path := createContract(t, live)
		build := contract{
			namespaces: []cns{{id: "app.live"}, {id: "app.shared"}},
			tables:     []ctable{{ns: "app.shared", id: "app.live.t", prefix: 2}},
		}
		refusedUnchanged(t, path, build, wantContract(
			nsDiff("app.shared", held),
			diff("app.shared", "app.live.t", finding(bolttable.FindingReserved, "table ID app.live.t (held by namespace app.live)")),
		))
	})
	t.Run("a declared table at a stored namespace's ID", func(t *testing.T) {
		path := createContract(t, contract{namespaces: []cns{{id: "app"}, {id: "app.x"}}, tables: []ctable{{ns: "app.x", id: "app.x.t", prefix: 1}}})
		build := contract{namespaces: []cns{{id: "app"}}, tables: []ctable{{ns: "app", id: "app.x", prefix: 2}}}
		refusedUnchanged(t, path, build, wantContract(diff("app", "app.x", finding(bolttable.FindingReserved, "table ID app.x (held by namespace [*])"))))
	})
	t.Run("a stored table declared in another namespace", func(t *testing.T) {
		path := createContract(t, live)
		build := contract{
			namespaces: []cns{{id: "app.live"}, {id: "app.other"}},
			tables:     []ctable{{ns: "app.live", id: "app.shared", prefix: 1}, {ns: "app.other", id: "app.live.t", prefix: 2}},
		}
		refusedUnchanged(t, path, build, wantContract(diff("app.other", "app.live.t", finding(bolttable.FindingReserved, "table ID app.live.t (held by namespace app.live)"))))
	})
}

func TestPrefixFixedForLife(t *testing.T) {
	stored := storedPair()
	t.Run("a stored table at another prefix", func(t *testing.T) {
		path := createContract(t, stored)
		refusedUnchanged(t, path, stored.with("app.t", func(d *ctable) { d.prefix = 3 }),
			wantContract(diff("app", "app.t", finding(bolttable.FindingReserved, "prefix 3 (stored prefix 1)"))))
	})
	t.Run("a new table at an unknown table's prefix", func(t *testing.T) {
		path := createContract(t, stored)
		build := contract{namespaces: stored.namespaces, tables: []ctable{stored.tables[0], {ns: "app", id: "app.v", prefix: 2}}}
		refusedUnchanged(t, path, build, wantContract(diff("app", "app.v", finding(bolttable.FindingReserved, "prefix 2 (held by table [*])"))))
	})
}

func TestUnknownTableKept(t *testing.T) {
	stored := storedPair()
	path := createContract(t, stored)
	putStoredRow(t, path, "app", "app.u", `{"n":1}`)
	rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.AddSection("app", b, "zz", "app.u") })
	before := namespaceBytes(t, path, "app")
	build := contract{namespaces: stored.namespaces, tables: []ctable{{ns: "app", id: "app.t", name: "renamed", prefix: 1, rev: "a"}}}
	opensUnder(t, path, build)
	after := namespaceBytes(t, path, "app")
	if !slices.Equal(before[1:], after[1:]) {
		t.Errorf("namespace app's buckets changed: %q, were %q", after[1:], before[1:])
	}
	// The manifest is replaced whole: the rename recorded, app.u's entry
	// and the section scoped to it carried as stored.
	renamed := stored.with("app.t", func(d *ctable) { d.name = "renamed" })
	want := bolttable.AddSection("app", bolttable.EncodeManifest(renamed.schema(t), "app", map[string]uint64{"app.t": 1, "app.u": 1}), "zz", "app.u")
	if got := manifestOnFile(t, path, "app"); string(got) != string(want) {
		t.Errorf("manifest/app = %x,\nwant %x", got, want)
	}
	// The carried section still binds app.u when a build declares it again.
	refusedUnchanged(t, path, renamed, func(t *testing.T, err error) {
		t.Helper()
		wantContractErr(t, err, diff("app", "app.u", finding(bolttable.FindingFeature, "section [*]")))
	})
}

func TestUnreadableStoredDescriptorRefuses(t *testing.T) {
	c := storedPair()
	// d1 member b, then a: each a path, kind int64, no fixed array, length
	// 0, no key, no emission fields.
	member := func(name byte) []byte { return []byte{3, 2, 'n', name, 5, 'i', 'n', 't', '6', '4', 0, 0, 0, 0, 0} }
	outOfOrder := append(append([]byte{2}, member('b')...), member('a')...)
	repeated := append(append([]byte{2}, member('a')...), member('a')...)
	for _, desc := range [][]byte{{}, {1}, {9, 0}, {1, 3, 'n', 'n', 0}, outOfOrder, repeated} {
		path := createContract(t, c)
		rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.SetDescriptorBytes("app", b, "app.t", desc) })
		refusedUnchanged(t, path, c, func(t *testing.T, err error) {
			t.Helper()
			ce, ok := errors.AsType[*bolttable.CorruptError](err)
			if !ok || ce.What != bolttable.CorruptManifest || ce.Namespace != "app" || ce.Table != "app.t" {
				t.Errorf("descriptor %x: err = %v, want a *CorruptError CorruptManifest naming app and app.t", desc, err)
			}
		})
	}
}

func TestCreationAtExhaustedGenerationRefuses(t *testing.T) {
	stored := storedPair()
	path := createContract(t, stored)
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		return tx.Bucket(bolttable.LibraryBucket).Put([]byte("generation"), []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
	})
	build := contract{namespaces: stored.namespaces, tables: append(slices.Clone(stored.tables), ctable{ns: "app", id: "app.v", prefix: 3})}
	refusedUnchanged(t, path, build, func(t *testing.T, err error) {
		t.Helper()
		if !errors.Is(err, bolttable.ErrSequenceExhausted) {
			t.Errorf("err = %v, want ErrSequenceExhausted", err)
		}
	})
	opensUnder(t, path, stored)
}

func TestUnknownFeatureRefusesOpen(t *testing.T) {
	for _, clearable := range []bool{false, true} {
		c := storedPair().kind("app", clearable)
		c.namespaces = append(c.namespaces, cns{id: "app.n"})
		c.tables = append(c.tables, ctable{ns: "app.n", id: "app.n.v", prefix: 3})
		for _, sc := range []struct {
			scope string
			want  []bolttable.Difference
		}{
			{"app.t", []bolttable.Difference{diff("app", "app.t", finding(bolttable.FindingFeature, "section [*]"))}},
			{"", []bolttable.Difference{nsDiff("app", finding(bolttable.FindingFeature, "section [*]"))}},
		} {
			path := createContract(t, c)
			rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.AddSection("app", b, "zz", sc.scope) })
			refusedUnchanged(t, path, c, wantContract(sc.want...))
			db, err := bolttable.OpenReadOnly(t.Context(), path, c.schema(t), bolttable.ReadOptions{})
			if err != nil {
				t.Fatalf("OpenReadOnly: %v", err)
			}
			if err := db.Close(closeContext(t)); err != nil {
				t.Fatal(err)
			}
		}
		// A namespace that declares no table still carries its own
		// difference.
		path := createContract(t, c)
		rewriteManifest(t, path, "app.n", func(b []byte) []byte { return bolttable.AddSection("app.n", b, "zz", "") })
		rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.AddSection("app", b, "yy", "") })
		empty := contract{namespaces: c.namespaces, tables: c.tables[:2]}
		refusedUnchanged(t, path, empty, wantContract(
			nsDiff("app", finding(bolttable.FindingFeature, "section [*]")),
			nsDiff("app.n", finding(bolttable.FindingFeature, "section [*]")),
		))
	}
}

func TestUnknownDescriptorFormatRefuses(t *testing.T) {
	for _, clearable := range []bool{false, true} {
		c := storedPair().kind("app", clearable)
		path := createContract(t, c)
		rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.SetDescriptorFormat("app", b, "app.t", 9) })
		if clearable {
			clearsOne("app.t", bolttable.ClearDescriptorFormat)(t, path, c)
			db, tables := openUnder(t, path, c)
			if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return tables["app.u"].Put(tx, 1, &row{N: 1}) }); err != nil {
				t.Errorf("a write to app.u after the clear: %v", err)
			}
			continue
		}
		refusedUnchanged(t, path, c, wantContract(diff("app", "app.t", finding(bolttable.FindingDescriptorFormat, "descriptor format d9"))))
	}
}

func TestDevTagRefusesMissingStep(t *testing.T) {
	base := storedPair()
	index := func(name, revision string, unique bool) func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		return func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareIndex(t, tables["app.t"], name, revision, unique)
		}
	}
	counter := func(revision string) func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		return func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareCounter(t, tables["app.t"], "rows", revision)
		}
	}
	cascade := func(parent, child, revision string) func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		return func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareCascade(t, tables[parent], tables[child], "owns", revision)
		}
	}
	tombstone := base.with("app.t", func(d *ctable) {
		d.removals = []bolttable.Removal{{Kind: bolttable.RemoveIndex, Name: "by_n", Revision: "u1"}}
	})
	for _, c := range []struct {
		name, step, table, declaration string
		stored, build                  contract
	}{
		{"an index under a new revision", "the rebuild", "", "index by_n (revision i2)", base.declaring(index("by_n", "i1", false)), base.declaring(index("by_n", "i2", false))},
		{"an index no longer declared", "the rebuild", "", "index [*] (revision [*])", base.declaring(index("by_n", "i1", false)), base},
		{"a counter added", "the rebuild", "", "counter rows (revision c1)", base, base.declaring(counter("c1"))},
		{"an index added beside a counter added", "the rebuild", "", "counter rows (revision c1)", base, base.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			index("by_n", "i1", false)(t, tables)
			counter("c1")(t, tables)
		})},
		{"a counter under a new revision", "the rebuild", "", "counter rows (revision c2)", base.declaring(counter("c1")), base.declaring(counter("c2"))},
		{"a counter no longer declared", "the rebuild", "", "counter [*] (revision [*])", base.declaring(counter("c1")), base},
		{"a unique index added", "the unique-index build", "", "unique index by_n (revision u1)", base, base.declaring(index("by_n", "u1", true))},
		{"a unique index removed by its tombstone", "the constraint removal", "", "unique index by_n (revision u1)", base.declaring(index("by_n", "u1", true)), tombstone},
		{
			"a unique index removed by its tombstone on a table clearable on both sides", "the constraint removal", "", "unique index by_n (revision u1)",
			base.kind("app", true).declaring(index("by_n", "u1", true)), tombstone.kind("app", true),
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, c.stored)
			putStoredRow(t, path, "app", "app.t", `{"n":1}`)
			refusedUnchanged(t, path, c.build, wantBlockedFor(c.step, cmpOr(c.table, "app.t"), c.declaration))
		})
	}
	t.Run("a cascade recorded with no row read", func(t *testing.T) {
		path := createContract(t, base)
		putStoredRow(t, path, "app", "app.t", `{"n":1}`)
		build := base.declaring(cascade("app.t", "app.u", "c1"))
		opensUnder(t, path, build)
		wantManifestOf(t, path, build, "app", nil)
	})
	t.Run("a created table gets its index", func(t *testing.T) {
		path := createContract(t, base)
		build := contract{namespaces: base.namespaces, tables: append(slices.Clone(base.tables), ctable{ns: "app", id: "app.v", prefix: 3, rev: "a"})}
		var ix *bolttable.Index[uint64, row]
		build = build.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			var err error
			if ix, err = bolttable.DefineIndex(tables["app.v"], "by_n", bolttable.IndexOptions{Revision: "i1"}, rowEntries); err != nil {
				t.Fatal(err)
			}
		})
		s, tables := build.declare(t)
		db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app"})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer closeDB(t, db)
		created := tables["app.v"].(*bolttable.Table[uint64, row])
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return created.Put(tx, 1, &row{N: 7}) }); err != nil {
			t.Fatalf("Put: %v", err)
		}
		view(t, db, func(r *bolttable.ReadTx) {
			hits := 0
			if err := ix.Scan(r, bolttable.Exact([]byte("7")), func(bolttable.IndexHit[uint64]) (bool, error) {
				hits++
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}
			if hits != 1 {
				t.Errorf("the created table's index answers %d hits, want 1", hits)
			}
		})
	})
}

// A stored constraint the build lacks at its identity, with no tombstone
// that applies, refuses at every table it protects that is not clearable
// on both sides, the file byte-identical.
func TestConstraintComparedByFullIdentity(t *testing.T) {
	base := storedPair()
	index := func(revision string, unique bool) func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		return func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareIndex(t, tables["app.t"], "by_n", revision, unique)
		}
	}
	cascade := func(parent, child, revision string) func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		return func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareCascade(t, tables[parent], tables[child], "owns", revision)
		}
	}
	// A finding names a stored name or revision only where the build
	// declares it at that place, and [*] where it does not.
	uniqueAs := func(declaration string) []bolttable.Difference {
		return []bolttable.Difference{diff("app", "app.t", finding(bolttable.FindingConstraint, declaration))}
	}
	unique, uniqueBound := uniqueAs("unique index [*] (revision [*])"), uniqueAs("unique index by_n (revision [*])")
	owns := finding(bolttable.FindingConstraint, "cascade [*] (revision [*])")
	ownsBound := finding(bolttable.FindingConstraint, "cascade owns (revision [*])")
	for _, c := range []struct {
		name          string
		stored, build contract
		want          []bolttable.Difference
	}{
		{"a unique index no longer declared", base.declaring(index("u1", true)), base, unique},
		{"a unique index under a new revision", base.declaring(index("u1", true)), base.declaring(index("u2", true)), uniqueBound},
		{"a unique index made non-unique", base.declaring(index("u1", true)), base.declaring(index("u1", false)), uniqueAs("unique index [*] (revision [*])")},
		{
			"a unique index removed by a tombstone of another revision", base.declaring(index("u1", true)),
			base.with("app.t", func(d *ctable) {
				d.removals = []bolttable.Removal{{Kind: bolttable.RemoveIndex, Name: "by_n", Revision: "u0"}}
			}),
			uniqueBound,
		},
		{
			"a cascade no longer declared", base.declaring(cascade("app.t", "app.u", "c1")), base,
			[]bolttable.Difference{diff("app", "app.t", owns), diff("app", "app.u", owns)},
		},
		{
			"a cascade under a new revision", base.declaring(cascade("app.t", "app.u", "c1")), base.declaring(cascade("app.t", "app.u", "c2")),
			[]bolttable.Difference{diff("app", "app.t", ownsBound), diff("app", "app.u", ownsBound)},
		},
		{
			"a stored cascade from a table the build drops", base.declaring(cascade("app.u", "app.t", "c1")),
			contract{namespaces: base.namespaces, tables: base.tables[:1]},
			[]bolttable.Difference{diff("app", "app.t", owns)},
		},
		{
			"a cascade no longer declared, its namespace now kept", base.kind("app", true).declaring(cascade("app.t", "app.u", "c1")), base,
			[]bolttable.Difference{
				diff("app", "app.t", finding(bolttable.FindingClearBlocked, "declared kept"), owns),
				diff("app", "app.u", finding(bolttable.FindingClearBlocked, "declared kept"), owns),
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, c.stored)
			putStoredRow(t, path, "app", "app.t", `{"n":1}`)
			refusedUnchanged(t, path, c.build, wantContract(c.want...))
		})
	}
}

// A tombstone that applies to nothing records its reservation, and a
// later build declaring the removed constraint again refuses, the file
// byte-identical, while the removing build still opens.
func TestReservationRefusesOlderBuild(t *testing.T) {
	base := storedPair()
	for _, c := range []struct {
		name    string
		removal bolttable.Removal
		declare func(t *testing.T, tables map[string]*bolttable.Table[uint64, row])
		want    bolttable.Finding
	}{
		{
			"a unique index",
			bolttable.Removal{Kind: bolttable.RemoveIndex, Name: "by_n", Revision: "u1"},
			func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
				declareIndex(t, tables["app.t"], "by_n", "u1", true)
			},
			finding(bolttable.FindingReserved, "unique index by_n (reserved under revision u1)"),
		},
		{
			"a cascade",
			bolttable.Removal{Kind: bolttable.RemoveCascade, Name: "owns", Revision: "c1"},
			func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
				declareCascade(t, tables["app.t"], tables["app.u"], "owns", "c1")
			},
			finding(bolttable.FindingReserved, "cascade owns (reserved under revision c1)"),
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, base)
			removing := base.with("app.t", func(d *ctable) { d.removals = []bolttable.Removal{c.removal} })
			opensUnder(t, path, removing)
			refusedUnchanged(t, path, base.declaring(c.declare), func(t *testing.T, err error) {
				t.Helper()
				wantContractErr(t, err, diff("app", "app.t", c.want))
			})
			opensUnder(t, path, removing)
		})
	}
}

// A tombstone that applies removes the stored cascade at the commit
// point: the manifest holds its reservation and no cascade, and the next
// open of that build writes nothing.
func TestCascadeRemovedWithTombstone(t *testing.T) {
	base := storedPair()
	path := createContract(t, base.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		declareCascade(t, tables["app.t"], tables["app.u"], "owns", "c1")
	}))
	putStoredRow(t, path, "app", "app.t", `{"n":1}`)
	removing := base.with("app.t", func(d *ctable) {
		d.removals = []bolttable.Removal{{Kind: bolttable.RemoveCascade, Name: "owns", Revision: "c1"}}
	})
	opensUnder(t, path, removing)
	wantManifestOf(t, path, removing, "app", nil)
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	opensUnder(t, path, removing)
	sameTree(t, dir, before)
}

// A removed cascade's reservation names its parent by table ID, so a
// renamed parent still refuses the cascade declared again.
func TestCascadeReservationFollowsParent(t *testing.T) {
	base := storedPair()
	owns := func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		declareCascade(t, tables["app.t"], tables["app.u"], "owns", "c1")
	}
	path := createContract(t, base.declaring(owns))
	removing := base.with("app.t", func(d *ctable) {
		d.removals = []bolttable.Removal{{Kind: bolttable.RemoveCascade, Name: "owns", Revision: "c1"}}
	})
	opensUnder(t, path, removing)
	renamed := base.with("app.t", func(d *ctable) { d.name = "parent" })
	refusedUnchanged(t, path, renamed.declaring(owns), func(t *testing.T, err error) {
		t.Helper()
		renamedDiff := diff("app", "app.t", finding(bolttable.FindingReserved, "cascade owns (reserved under revision c1)"))
		renamedDiff.Name = "parent"
		wantContractErr(t, err, renamedDiff)
	})
}

// A drop over rows that hold the member passes the decode pass and
// records its reservation, which then refuses the build that declares
// the member, while the dropping build reopens.
func TestReservationRefusesOlderBuildMember(t *testing.T) {
	base := storedPair()
	a := valued(base, jsonValue[holdRow]())
	path := createContract(t, a)
	putStoredRow(t, path, "app", "app.t", `{"hold":"h","n":1}`)
	b := base.with("app.t", func(d *ctable) {
		d.drops = []bolttable.Dropped{{Path: bolttable.Member("hold"), Revision: "a+j1"}}
	})
	opensUnder(t, path, b)
	wantManifestOf(t, path, b, "app", nil)
	refusedUnchanged(t, path, a, func(t *testing.T, err error) {
		t.Helper()
		wantContractErr(t, err, diff("app", "app.t", finding(bolttable.FindingReserved, `member "hold" (reserved under revision a+j1)`)))
	})
	opensUnder(t, path, b)
}

// A drop nested under a member a later build drops too: both are
// accepted, both reservations recorded at the open, and a fresh file of
// that build stores the same two.
func TestNestedDropUnderDroppedParent(t *testing.T) {
	base := storedPair()
	path := createContract(t, valued(base, jsonValue[oldToken]()))
	putStoredRow(t, path, "app", "app.t", `{"old":{"token":"s","x":1},"n":1}`)
	token := bolttable.Dropped{Path: bolttable.Member("old").Member("token"), Revision: "a+j1"}
	b := valued(base, jsonValue[oldX]()).with("app.t", func(d *ctable) { d.drops = []bolttable.Dropped{token} })
	opensUnder(t, path, b)
	c := base.with("app.t", func(d *ctable) {
		d.drops = []bolttable.Dropped{token, {Path: bolttable.Member("old"), Revision: "a+j1"}}
	})
	opensUnder(t, path, c)
	wantManifestOf(t, path, c, "app", nil)
	if got, fresh := manifestOnFile(t, path, "app"), manifestOnFile(t, createContract(t, c), "app"); string(got) != string(fresh) {
		t.Errorf("the upgraded manifest %x differs from the fresh %x", got, fresh)
	}
}

func TestNewCascadeRecordedAtCommitPoint(t *testing.T) {
	base := storedPair()
	created := contract{namespaces: base.namespaces, tables: append(slices.Clone(base.tables), ctable{ns: "app", id: "app.v", prefix: 3, rev: "a"})}
	for _, c := range []struct {
		name          string
		build         contract
		generations   map[string]uint64
		parent, child string
	}{
		{"between stored tables", base, nil, "app.t", "app.u"},
		{"into a created child", created, map[string]uint64{"app.v": 2}, "app.t", "app.v"},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, base)
			build := c.build.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
				declareCascade(t, tables[c.parent], tables[c.child], "owns", "c1")
			})
			opensUnder(t, path, build)
			wantManifestOf(t, path, build, "app", c.generations)
			dir := filepath.Dir(path)
			before := snapshot(t, dir)
			opensUnder(t, path, build)
			sameTree(t, dir, before)
		})
	}
	// A stored cascade between two tables the build does not declare is
	// carried as stored when the commit point replaces the manifest.
	stored := contract{namespaces: base.namespaces, tables: append(slices.Clone(base.tables), ctable{ns: "app", id: "app.x", prefix: 3, rev: "a"})}.
		declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareCascade(t, tables["app.u"], tables["app.x"], "owns", "c1")
		})
	path := createContract(t, stored)
	opensUnder(t, path, contract{namespaces: base.namespaces, tables: []ctable{{ns: "app", id: "app.t", name: "renamed", prefix: 1, rev: "a"}}})
	renamed := stored.with("app.t", func(d *ctable) { d.name = "renamed" })
	wantManifestOf(t, path, renamed, "app", nil)
}

func TestSatisfiedRemovalIsNoOp(t *testing.T) {
	base := storedPair()
	removing := base.with("app.t", func(d *ctable) {
		d.removals = []bolttable.Removal{{Kind: bolttable.RemoveExpiry, Name: "ttl", Revision: "a"}}
	})
	path := createContract(t, base)
	opensUnder(t, path, removing)
	wantManifestOf(t, path, removing, "app", nil)
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	opensUnder(t, path, removing)
	later := removing.with("app.u", func(d *ctable) { d.name = "users" })
	sameTree(t, dir, before)
	opensUnder(t, path, later)
	wantManifestOf(t, path, later, "app", nil)
}

func TestReservedMemberFoldsNames(t *testing.T) {
	base := storedPair()
	path := createContract(t, base.with("app.t", func(d *ctable) {
		d.drops = []bolttable.Dropped{{Path: bolttable.Member("hold"), Revision: "a+j1"}}
	}))
	refusedUnchanged(t, path, base.with("app.t", func(d *ctable) { d.value = jsonValue[capHoldRow]() }),
		wantContract(diff("app", "app.t", finding(bolttable.FindingReserved, `member "Hold" (reserved under revision a+j1)`))))
}

func TestSealedDropOverEmptyTableRecorded(t *testing.T) {
	base := storedPair()
	path := createContract(t, base.with("app.t", func(d *ctable) { d.o.Sealed = true }))
	opensUnder(t, path, base)
	wantManifestOf(t, path, base, "app", nil)
}

func TestReservationsOnFreshFile(t *testing.T) {
	base := storedPair()
	b := base.with("app.t", func(d *ctable) {
		d.drops = []bolttable.Dropped{{Path: bolttable.Member("hold"), Revision: "a+j1"}}
	})
	path := createContract(t, b)
	refusedUnchanged(t, path, base.with("app.t", func(d *ctable) { d.value = jsonValue[holdRow]() }),
		wantContract(diff("app", "app.t", finding(bolttable.FindingReserved, `member "hold" (reserved under revision a+j1)`))))
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	opensUnder(t, path, b)
	sameTree(t, dir, before)
	// A build that stops declaring the drop keeps the stored reservation.
	opensUnder(t, path, base)
	refusedUnchanged(t, path, base.with("app.t", func(d *ctable) { d.value = jsonValue[holdRow]() }),
		wantContract(diff("app", "app.t", finding(bolttable.FindingReserved, `member "hold" (reserved under revision a+j1)`))))
}

func TestTombstoneDigestsMatchFreshAndUpgraded(t *testing.T) {
	base := storedPair()
	c := base.with("app.t", func(d *ctable) {
		d.removals = []bolttable.Removal{{Kind: bolttable.RemoveExpiry, Name: "ttl", Revision: "a"}}
		d.drops = []bolttable.Dropped{{Path: bolttable.Member("hold"), Revision: "a+j1"}}
	})
	fresh := createContract(t, c)
	upgraded := createContract(t, base)
	opensUnder(t, upgraded, c)
	if a, b := manifestOnFile(t, fresh, "app"), manifestOnFile(t, upgraded, "app"); string(a) != string(b) {
		t.Errorf("the upgraded manifest %x differs from the fresh %x", b, a)
	}
}

// The commit point: a declared table or namespace the file does not
// store is created with empty buckets at the next file generation, and
// every other table keeps its generation.
func TestCommitPointCreatesDeclaredTables(t *testing.T) {
	stored := storedPair()
	path := createContract(t, stored)
	// app.v declares a unique index and a counter, which the commit point
	// creates with the table, as a birth does.
	var created *bolttable.Table[uint64, row]
	var total *bolttable.Counter[uint64, row]
	build := contract{
		namespaces: []cns{{id: "app"}, {id: "app.n", clearable: true}},
		tables:     append(slices.Clone(stored.tables), ctable{ns: "app", id: "app.v", prefix: 3}, ctable{ns: "app.n", id: "app.n.w", prefix: 4}),
		structures: func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			created = tables["app.v"]
			declareIndex(t, created, "by_n", "u1", true)
			total = declareCounter(t, created, "rows", "c1")
		},
	}
	opensUnder(t, path, build)
	wantManifestOf(t, path, build, "app", map[string]uint64{"app.v": 2})
	wantManifestOf(t, path, build, "app.n", map[string]uint64{"app.n.w": 2})
	readEngine(t, path, func(tx *bbolt.Tx) error {
		if g := tx.Bucket(bolttable.LibraryBucket).Get([]byte("generation")); string(g) != "\x00\x00\x00\x00\x00\x00\x00\x02" {
			t.Errorf("the generation record holds %x, want 2", g)
		}
		for _, c := range []struct{ ns, table string }{{"app", "app.v"}, {"app.n", "app.n.w"}} {
			nsb := tx.Bucket([]byte(c.ns))
			if nsb == nil || nsb.Bucket([]byte(c.table)) == nil {
				t.Errorf("%s has no bucket", c.table)
				continue
			}
			if tb := nsb.Bucket([]byte(c.table)); tb.Bucket([]byte("r")) == nil || tb.Bucket([]byte("r")).Stats().KeyN != 0 {
				t.Errorf("%s has no empty rows bucket", c.table)
			}
		}
		return nil
	})
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	opensUnder(t, path, build)
	sameTree(t, dir, before)
	db, err := bolttable.Open(t.Context(), path, build.schema(t), bolttable.Options{Name: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db)
	wantTotal := func(want int64) {
		t.Helper()
		view(t, db, func(r *bolttable.ReadTx) {
			if n, err := total.Total(r); err != nil || n != want {
				t.Errorf("Total = %d, %v, want %d", n, err, want)
			}
		})
	}
	wantTotal(0)
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return created.Put(tx, 1, &row{N: 1}) }); err != nil {
		t.Fatalf("Put on the created table: %v", err)
	}
	wantTotal(1)
	wantClean(t, db)
}

func init() {
	storedBytesCases = append(storedBytesCases, storedBytesCase{"the contract refusal", func(t *testing.T, marker string, logger *slog.Logger) error {
		base := storedPair()
		path := createContract(t, base)
		putStoredRow(t, path, "app", "app.t", `{"n":1,"`+marker+`":"`+marker+`"}`)
		build := base.with("app.t", func(d *ctable) { d.rev = "b" })
		db, err := bolttable.Open(t.Context(), path, build.schema(t), bolttable.Options{Name: "app", Logger: logger})
		if db != nil {
			closeDB(t, db)
		}
		if _, ok := errors.AsType[*bolttable.ContractError](err); !ok {
			t.Errorf("err = %v, want a *ContractError", err)
		}
		return err
	}})
}

func TestCommitPointRollbackPanicAbandonsTheEngine(t *testing.T) {
	var failed error = syscall.EIO
	for _, c := range []struct {
		name   string
		commit func(func() error) error
		is     []error
		panics []any
	}{
		{"an error", func(func() error) error { return failed }, []error{bolttable.ErrUpgrade, bolttable.ErrCommit, failed}, []any{"engine rollback"}},
		{"a panic", func(func() error) error { panic("engine commit") }, []error{bolttable.ErrUpgrade, bolttable.ErrCommit}, []any{"engine commit", "engine rollback"}},
	} {
		t.Run("a commit that answers "+c.name, func(t *testing.T) {
			stored := clearable()
			path := createContract(t, stored)
			schema := revised(stored, "app.t", "b").schema(t)
			restoreCommit := bolttable.SetCommitHook(c.commit)
			restoreRollback := bolttable.SetRollbackPanicFirst()
			restore := sync.OnceFunc(func() { restoreRollback(); restoreCommit() })
			t.Cleanup(restore)
			done := make(chan error, 1)
			go func() {
				db, err := bolttable.Open(t.Context(), path, schema, bolttable.Options{Name: "app"})
				closeIfOpen(t, db)
				done <- err
			}()
			err := await(t, done, "Open's answer after closing an engine whose rollback panicked")
			restore()
			wantPanicked(t, "Open", err, c.is, c.panics)
			if n := descriptorsUnder(t, filepath.Dir(path)); n != 0 {
				t.Errorf("%d descriptors still open beside the store", n)
			}
			db, err := bolttable.Open(t.Context(), path, schema, bolttable.Options{Name: "app"})
			if err != nil {
				t.Fatalf("the next Open, which needs the lease and the engine lock released: %v", err)
			}
			closeDB(t, db)
		})
	}
}

// A build that declares a reserved member and a reserved unique index of
// one kept table again is refused naming both, the member first.
func TestReservedMemberSortsBeforeAReservedIndex(t *testing.T) {
	stored := storedPair().with("app.t", func(d *ctable) {
		d.value, d.drops = jsonValue[count32](), []bolttable.Dropped{{Path: bolttable.Member("n"), Revision: "a+j1"}}
		d.removals = []bolttable.Removal{{Kind: bolttable.RemoveIndex, Name: "by_n", Revision: "u1"}}
	})
	path := createContract(t, stored)
	build := storedPair().with("app.t", func(d *ctable) {
		d.drops = []bolttable.Dropped{{Path: bolttable.Member("count"), Revision: "a+j1"}}
	}).declaring(uniqueByN("u1"))
	refusedUnchanged(t, path, build, wantContract(diff("app", "app.t",
		finding(bolttable.FindingReserved, `member "n" (reserved under revision a+j1)`),
		finding(bolttable.FindingReserved, "unique index by_n (reserved under revision u1)"))))
}
