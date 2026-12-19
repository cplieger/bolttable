package bolttabletest

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
)

// GoldenKeys pins a key codec's bytes in the committed file at path. For
// each named case it encodes the key and compares the bytes with the file,
// parses the bytes the file records and re-encodes them to the same bytes,
// and checks that the case's own bytes parse and re-encode alike. Under the
// revision the file records, a case whose bytes changed or whose recorded
// bytes no longer parse fails; a plain run under another revision fails
// before any case.
func GoldenKeys[K any](t testing.TB, c bolttable.KeyCodec[K], path string, cases map[string]K) {
	t.Helper()
	golden(t, path, goldenCodec[K]{
		kind: "keys", format: c.Format(), revision: c.Revision(),
		encode: func(k K) ([]byte, error) { return c.AppendKey(nil, k), nil },
		check: func(b []byte, _ K) string {
			parsed, err := c.ParseKey(bytes.Clone(b))
			if err != nil {
				return fmt.Sprintf("its bytes %x do not parse: %v", b, err)
			}
			if again := c.AppendKey(nil, parsed); !bytes.Equal(again, b) {
				return fmt.Sprintf("its bytes %x parse to a key that encodes to %x", b, again)
			}
			return ""
		},
	}, cases)
}

// GoldenValues pins the forms a value codec emits. For each case it
// compares the value's encoding with the bytes the file records, then
// checks that the recorded bytes decode to the case's value
// (reflect.DeepEqual), so under JSON a Canonical type's case is canonical.
// Under the revision the file records, a changed encoding or decoding
// fails and is never rewritten; under a changed revision UPDATE_GOLDEN=1
// rewrites the file. A decoder that learns to read another form while
// Append's bytes stay the same passes with the file unchanged.
func GoldenValues[V any](t testing.TB, c bolttable.Codec[V], path string, cases map[string]V) {
	t.Helper()
	GoldenValuesEqual(t, c, path, cases, func(a, b V) bool { return reflect.DeepEqual(a, b) })
}

// GoldenValuesEqual is GoldenValues comparing values with equal, for a
// type reflect.DeepEqual misjudges.
func GoldenValuesEqual[V any](t testing.TB, c bolttable.Codec[V], path string, cases map[string]V, equal func(a, b V) bool) {
	t.Helper()
	golden(t, path, goldenCodec[V]{
		kind: "values", format: c.Format(), revision: c.Revision(),
		encode: func(v V) ([]byte, error) { return c.Append(nil, &v) },
		check: func(b []byte, want V) string {
			var got V
			if err := c.Decode(bytes.Clone(b), &got); err != nil {
				return fmt.Sprintf("its bytes %x do not decode: %v", b, err)
			}
			if !equal(got, want) {
				return fmt.Sprintf("its bytes %x decode to %+v, want %+v", b, got, want)
			}
			return ""
		},
	}, cases)
}

// goldenCodec adapts one codec kind to golden. check answers what is
// wrong with bytes for the case value, or "".
type goldenCodec[T any] struct {
	encode   func(T) ([]byte, error)
	check    func(b []byte, v T) string
	kind     string
	format   string
	revision string
}

// goldenFile is the keys and values kinds' file.
//
//nolint:govet // fieldalignment: the field order is the file's member order.
type goldenFile struct {
	Version  int        `json:"version"`
	Kind     string     `json:"kind"`
	Format   string     `json:"format"`
	Revision string     `json:"revision"`
	Cases    []byteCase `json:"cases"`
}

type byteCase struct {
	Name  string   `json:"name"`
	Bytes hexBytes `json:"bytes"`
}

// hexBytes is a byte member: lowercase hex, "" for empty bytes.
type hexBytes []byte

func (b hexBytes) MarshalJSON() ([]byte, error) { return json.Marshal(hex.EncodeToString(b)) }

func (b *hexBytes) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	if strings.IndexFunc(s, func(r rune) bool { return (r < '0' || r > '9') && (r < 'a' || r > 'f') }) >= 0 {
		return fmt.Errorf("byte member %q is not lowercase hex", s)
	}
	v, err := hex.DecodeString(s)
	if err != nil {
		return fmt.Errorf("byte member %q: %w", s, err)
	}
	*b = v
	return nil
}

var caseName = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

func golden[T any](t testing.TB, path string, c goldenCodec[T], cases map[string]T) {
	t.Helper()
	cmd := regenerateCommand(t)
	current := goldenFile{Version: 1, Kind: c.kind, Format: c.format, Revision: c.revision}
	for _, name := range slices.Sorted(maps.Keys(cases)) {
		if !caseName.MatchString(name) {
			t.Fatalf("%s: case name %q: a name is 1 to 64 bytes of ASCII letters, digits, '.', '-' and '_'", path, name)
		}
		b, err := c.encode(cases[name])
		if err != nil {
			t.Fatalf("%s: case %q does not encode: %v", path, name, err)
		}
		current.Cases = append(current.Cases, byteCase{Name: name, Bytes: b})
	}
	update := os.Getenv("UPDATE_GOLDEN") == "1"
	recorded, found := loadGolden(t, path, c.kind, c.format, cmd)
	switch {
	case !found && !update:
		t.Fatalf("%s is missing; write it with %s", path, cmd)
	case !found:
		if roundTrips(t, path, c, cases, current.Cases) {
			writeGolden(t, path, &current, "a new file")
		}
	case recorded.Revision == c.revision:
		compare(t, path, c, cases, &current, &recorded, update, cmd)
	case !update:
		t.Fatalf("%s records revision %q and the codec reports %q; regenerate it with %s", path, recorded.Revision, c.revision, cmd)
	default:
		if roundTrips(t, path, c, cases, current.Cases) {
			writeGolden(t, path, &current, fmt.Sprintf("revision %q replaces %q", c.revision, recorded.Revision))
		}
	}
}

// loadGolden reads the file at path, answering false when it is missing
// and failing t when it does not read or is not this codec's.
func loadGolden(t testing.TB, path, kind, format, cmd string) (goldenFile, bool) {
	t.Helper()
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return goldenFile{}, false
	}
	if err != nil {
		t.Fatal(err)
	}
	f, err := readGolden(data, kind, format)
	if err != nil {
		t.Fatalf("%s: %v; fix or delete the file, then run %s", path, err, cmd)
	}
	return f, true
}

// compare checks current against the file recorded under one revision.
func compare[T any](t testing.TB, path string, c goldenCodec[T], cases map[string]T, current, recorded *goldenFile, update bool, cmd string) {
	t.Helper()
	guarded, stale, added := diffCases(c, cases, current, recorded)
	if !roundTrips(t, path, c, cases, added) && len(guarded) == 0 {
		return
	}
	verdict(t, path, "the codec", c.revision, guarded, stale, update, cmd, func(why string) { writeGolden(t, path, current, why) })
}

// verdict reports a file's comparison under the revision that recorded
// it: a guarded change fails and is never rewritten; a stale case fails a
// plain run, and UPDATE_GOLDEN=1 rewrites the file through rewrite.
// subject names what changed in the failure ("the codec").
func verdict(t testing.TB, path, subject, revision string, guarded, stale []string, update bool, cmd string, rewrite func(why string)) {
	t.Helper()
	if len(guarded) > 0 {
		for _, g := range guarded {
			t.Errorf("%s: %s under revision %q", path, g, revision)
		}
		what := "a rewrite is refused under the revision that recorded them"
		if !update {
			what = subject + " changed what it stores"
		}
		t.Errorf("%s: %s; declare a new revision, for example %q, then run %s", path, what, freshRevision(), cmd)
		return
	}
	if len(stale) == 0 {
		return
	}
	if !update {
		t.Errorf("%s is out of date: %s; regenerate it with %s", path, strings.Join(stale, "; "), cmd)
		return
	}
	rewrite(strings.Join(stale, "; "))
}

// diffCases answers the recorded cases the revision guards that changed
// or no longer read back, the cases only one side holds, and the cases
// the file lacks.
func diffCases[T any](c goldenCodec[T], cases map[string]T, current, recorded *goldenFile) (guarded, stale []string, added []byteCase) {
	now := map[string][]byte{}
	for _, k := range current.Cases {
		now[k.Name] = k.Bytes
	}
	seen := map[string]bool{}
	for _, r := range recorded.Cases {
		seen[r.Name] = true
		b, ok := now[r.Name]
		switch {
		case !ok:
			stale = append(stale, fmt.Sprintf("case %q is recorded and no longer a case", r.Name))
		case !bytes.Equal(b, r.Bytes):
			guarded = append(guarded, fmt.Sprintf("case %q: its bytes changed from %x to %x", r.Name, []byte(r.Bytes), b))
		default:
			if problem := c.check(r.Bytes, cases[r.Name]); problem != "" {
				guarded = append(guarded, fmt.Sprintf("case %q: %s", r.Name, problem))
			}
		}
	}
	for _, k := range current.Cases {
		if !seen[k.Name] {
			added = append(added, k)
			stale = append(stale, fmt.Sprintf("case %q is not recorded", k.Name))
		}
	}
	return guarded, stale, added
}

// roundTrips checks the bytes of cases the file does not hold under the
// codec's revision, failing t for each that the codec does not read back.
func roundTrips[T any](t testing.TB, path string, c goldenCodec[T], values map[string]T, cases []byteCase) bool {
	t.Helper()
	ok := true
	for _, k := range cases {
		if problem := c.check(k.Bytes, values[k.Name]); problem != "" {
			t.Errorf("%s: case %q: %s", path, k.Name, problem)
			ok = false
		}
	}
	return ok
}

// readGolden decodes a file strictly and checks it is this codec's.
func readGolden(data []byte, kind, format string) (goldenFile, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var f goldenFile
	if err := dec.Decode(&f); err != nil {
		return f, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return f, errors.New("data after the object")
	}
	switch {
	case f.Version != 1:
		return f, fmt.Errorf("version %d, not 1", f.Version)
	case f.Kind != kind:
		return f, fmt.Errorf("kind %q, not %q", f.Kind, kind)
	case f.Format != format:
		return f, fmt.Errorf("format %q, not the codec's %q", f.Format, format)
	}
	names := map[string]bool{}
	for _, k := range f.Cases {
		if !caseName.MatchString(k.Name) || names[k.Name] {
			return f, fmt.Errorf("case name %q is outside the rules or repeated", k.Name)
		}
		names[k.Name] = true
	}
	return f, nil
}

// writeGolden writes f, a golden file's struct, as indented JSON with a
// final newline, leaving an identical file untouched.
func writeGolden(t testing.TB, path string, f any, why string) {
	t.Helper()
	data, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	data = append(data, '\n')
	if old, err := os.ReadFile(path); err == nil && bytes.Equal(old, data) {
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil { //nolint:gosec // G306: a committed fixture, readable like any source file
		t.Fatal(err)
	}
	t.Logf("%s rewritten: %s", path, why)
}

// regenerateCommand names the go test run that rewrites t's golden files.
func regenerateCommand(t testing.TB) string {
	dir := "."
	if wd, err := os.Getwd(); err == nil {
		for root := wd; ; root = filepath.Dir(root) {
			if _, err := os.Stat(filepath.Join(root, "go.mod")); err == nil {
				if rel, err := filepath.Rel(root, wd); err == nil {
					dir = filepath.ToSlash(rel)
				}
				break
			}
			if filepath.Dir(root) == root {
				break
			}
		}
	}
	pkg := "./"
	if dir != "." {
		pkg = "./" + dir + "/"
	}
	parts := strings.Split(t.Name(), "/")
	for i, p := range parts {
		parts[i] = "^" + regexp.QuoteMeta(p) + "$"
	}
	return fmt.Sprintf("UPDATE_GOLDEN=1 go test %s -run '%s'", pkg, strings.Join(parts, "/"))
}

// freshRevision is a random revision to declare for a changed encoding.
func freshRevision() string {
	return rand.Text()[:16]
}

// IndexCase is one sample row for GoldenIndex, GoldenCounter and
// GoldenOwner.
//
//nolint:govet // fieldalignment: the field order is the documented API's.
type IndexCase[K, V any] struct {
	Name  string
	Key   K
	Value V
}

// GoldenCounter pins the weight a counter gives sample rows. It puts every
// case in a temporary store, reading each case's weight as the change of
// Total its Put makes, then deletes each row in turn and checks that the
// total falls by exactly that weight. Under the revision the file
// records, a case whose weight changed fails and is never rewritten;
// under a changed revision UPDATE_GOLDEN=1 rewrites the file. A failed
// close of the temporary store fails the test.
func GoldenCounter[K, V any](t testing.TB, c *bolttable.Counter[K, V], path string, cases []IndexCase[K, V]) {
	t.Helper()
	d, ok := seam.DescribeCounter(c)
	if !ok {
		t.Fatalf("%s: GoldenCounter of a nil counter or one DefineCounter did not make", path)
	}
	table, _ := d.Table.(*bolttable.Table[K, V])
	sorted := sortedCases(t, path, d.Key, cases)
	db := goldenStore(t, d.Schema)
	total := func() int64 {
		t.Helper()
		var n int64
		if err := db.View(t.Context(), func(r *bolttable.ReadTx) (err error) { n, err = c.Total(r); return err }); err != nil {
			t.Fatalf("%s: Total: %v", path, err)
		}
		return n
	}
	current := make([]counterCase, len(sorted))
	before := total()
	for i, cs := range sorted {
		v := cs.Value
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return table.Put(tx, cs.Key, &v) }); err != nil {
			t.Fatalf("%s: case %q does not put: %v", path, cs.Name, err)
		}
		now := total()
		current[i] = counterCase{Name: cs.Name, Key: d.Key(cs.Key), Weight: decimal(now - before)}
		before = now
	}
	sound := true
	for i, cs := range sorted {
		deleteCase(t, path, db, table, cs)
		now := total()
		if fell := before - now; fell != int64(current[i].Weight) {
			t.Errorf("%s: case %q: deleting its row lowered the total by %d, want its weight %d", path, cs.Name, fell, current[i].Weight)
			sound = false
		}
		before = now
	}
	declGolden(t, path, "the counter", "counter", &d, current, sound, func(r, n counterCase) string {
		switch {
		case !bytes.Equal(r.Key, n.Key):
			return fmt.Sprintf("its key changed from %x to %x", []byte(r.Key), []byte(n.Key))
		case r.Weight != n.Weight:
			return fmt.Sprintf("its weight changed from %d to %d", r.Weight, n.Weight)
		}
		return ""
	})
}

// deleteCase deletes c's row, failing t unless one was stored.
func deleteCase[K, V any](t testing.TB, path string, db *bolttable.DB, table *bolttable.Table[K, V], c IndexCase[K, V]) {
	t.Helper()
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		deleted, err := table.Delete(tx, c.Key)
		if err == nil && !deleted {
			err = errors.New("no row was stored")
		}
		return err
	}); err != nil {
		t.Fatalf("%s: case %q does not delete: %v", path, c.Name, err)
	}
}

// GoldenOwner pins the parent key a cascade's Owner or OwnerKey names for
// sample child rows, or none for ok false. It stores every child case with
// no parent row and checks that the cascade walk from each recorded parent
// key reaches exactly the cases recording it. A cascade with neither
// function fails naming it. Under the file's revision a changed owner
// fails and is never rewritten; under a changed revision UPDATE_GOLDEN=1
// rewrites the file. A failed close of the temporary store fails the test.
func GoldenOwner[PK, PV, CK, CV any](t testing.TB, parent *bolttable.Table[PK, PV],
	child *bolttable.Table[CK, CV], cs *bolttable.Cascade, path string, cases []IndexCase[CK, CV],
) {
	t.Helper()
	d, ok := seam.DescribeCascade(cs)
	if !ok {
		t.Fatalf("%s: GoldenOwner of a nil cascade or one DefineCascadePrefix or DefineCascadeIndex did not make", path)
	}
	if !sameTable(d.Schema, parent, d.Parent) || !sameTable(d.Schema, child, d.Table) {
		t.Fatalf("%s: the parent and child tables are not cascade %s's", path, d.Name)
	}
	sorted := sortedCases(t, path, d.Key, cases)
	current := make([]ownerCase, len(sorted))
	owned := map[string][]string{} // parent key to the cases naming it
	for i, c := range sorted {
		v := c.Value
		owner, declared, err := seam.CascadeOwner(cs, c.Key, &v)
		switch {
		case err != nil:
			t.Fatalf("%s: case %q: %v", path, c.Name, err)
		case !declared:
			t.Fatalf("%s: cascade %s names its owner by neither Owner nor OwnerKey, so it has no owner to pin", path, d.Name)
		}
		current[i] = ownerCase{Name: c.Name, Key: d.Key(c.Key)}
		if owner != nil {
			o := hexBytes(owner)
			current[i].Owner = &o
			owned[string(owner)] = append(owned[string(owner)], c.Name)
		}
	}
	sound := ownersReachTheirChildren(t, path, &d, cs, child, sorted, current, owned)
	declGolden(t, path, "the cascade", "owner", &d, current, sound, func(r, n ownerCase) string {
		switch {
		case !bytes.Equal(r.Key, n.Key):
			return fmt.Sprintf("its key changed from %x to %x", []byte(r.Key), []byte(n.Key))
		case ownerText(r.Owner) != ownerText(n.Owner):
			return fmt.Sprintf("its owner changed from %s to %s", ownerText(r.Owner), ownerText(n.Owner))
		}
		return ""
	})
}

// ownersReachTheirChildren stores every child case and checks, for each
// parent key a case names, that the cascade's walk from it reaches
// exactly the cases naming it.
func ownersReachTheirChildren[CK, CV any](t testing.TB, path string, d *seam.Declaration, cs *bolttable.Cascade,
	child *bolttable.Table[CK, CV], sorted []IndexCase[CK, CV], current []ownerCase, owned map[string][]string,
) bool {
	t.Helper()
	db := goldenStore(t, d.Schema)
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		for _, c := range sorted {
			v := c.Value
			if err := child.Put(tx, c.Key, &v); err != nil {
				return fmt.Errorf("case %q does not put: %w", c.Name, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	byKey := map[string]ownerCase{}
	for _, c := range current {
		byKey[string(c.Key)] = c
	}
	sound := true
	for _, parent := range slices.Sorted(maps.Keys(owned)) {
		var reached [][]byte
		if err := db.View(t.Context(), func(r *bolttable.ReadTx) (err error) {
			reached, err = seam.CascadeChildren(r, cs, []byte(parent))
			return err
		}); err != nil {
			t.Fatalf("%s: the cascade walk from parent %x: %v", path, parent, err)
		}
		if !walkReachesOwned(t, path, []byte(parent), reached, byKey, owned[parent]) {
			sound = false
		}
	}
	return sound
}

// walkReachesOwned checks that the children a walk from parent reached
// are exactly the cases named owned, failing t for each that differs.
func walkReachesOwned(t testing.TB, path string, parent []byte, reached [][]byte, byKey map[string]ownerCase, owned []string) bool {
	t.Helper()
	sound := true
	hit := map[string]bool{}
	for _, k := range reached {
		c := byKey[string(k)]
		hit[c.Name] = true
		if !slices.Contains(owned, c.Name) {
			t.Errorf("%s: case %q: a delete of parent %x cascades to it, and its owner is %s", path, c.Name, parent, ownerText(c.Owner))
			sound = false
		}
	}
	for _, name := range owned {
		if !hit[name] {
			t.Errorf("%s: case %q: its owner names parent %x, whose cascade walk does not reach it", path, name, parent)
			sound = false
		}
	}
	return sound
}

// sameTable reports whether a and b are one table of the schema s.
func sameTable(s, a, b any) bool {
	schema, _ := s.(*bolttable.Schema)
	ra, okA := a.(bolttable.TableRef)
	rb, okB := b.(bolttable.TableRef)
	if schema == nil || !okA || !okB {
		return false
	}
	ia, okA := schema.Table(ra)
	ib, okB := schema.Table(rb)
	return okA && okB && ia.ID == ib.ID
}

// sortedCases answers cases in name order, failing t for a name outside
// the rules or repeated and for two cases of one key.
func sortedCases[K, V any](t testing.TB, path string, key func(any) []byte, cases []IndexCase[K, V]) []IndexCase[K, V] {
	t.Helper()
	sorted := slices.SortedFunc(slices.Values(cases), func(a, b IndexCase[K, V]) int { return strings.Compare(a.Name, b.Name) })
	keys := map[string]string{}
	for i, c := range sorted {
		if !caseName.MatchString(c.Name) {
			t.Fatalf("%s: case name %q: a name is 1 to 64 bytes of ASCII letters, digits, '.', '-' and '_'", path, c.Name)
		}
		if i > 0 && sorted[i-1].Name == c.Name {
			t.Fatalf("%s: case name %q is repeated", path, c.Name)
		}
		k := string(key(c.Key))
		if other, ok := keys[k]; ok {
			t.Fatalf("%s: cases %q and %q hold one key", path, other, c.Name)
		}
		keys[k] = c.Name
	}
	return sorted
}

// goldenStore creates a store of schema s in a temporary directory, closed
// when the test ends.
func goldenStore(t testing.TB, s any) *bolttable.DB {
	t.Helper()
	schema, _ := s.(*bolttable.Schema)
	db, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "golden.db"), schema,
		bolttable.Options{Name: "golden"}, nil)
	if err != nil {
		t.Fatalf("a temporary store: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := kitContext()
		defer cancel()
		if err := db.Close(ctx); err != nil {
			t.Errorf("bolttabletest: close the temporary store: %v", err)
		}
	})
	return db
}

// counterCase is a counter file's case: its row's key and weight.
type counterCase struct {
	Name   string   `json:"name"`
	Key    hexBytes `json:"key"`
	Weight decimal  `json:"weight"`
}

func (c counterCase) caseName() string { return c.Name }

// ownerCase is an owner file's case: its child row's key and the parent
// key its owner function names, nil for none.
//
//nolint:govet // fieldalignment: the field order is the file's member order.
type ownerCase struct {
	Name  string    `json:"name"`
	Key   hexBytes  `json:"key"`
	Owner *hexBytes `json:"owner"`
}

func (c ownerCase) caseName() string { return c.Name }

func ownerText(o *hexBytes) string {
	if o == nil {
		return "none"
	}
	return fmt.Sprintf("parent %x", []byte(*o))
}

// decimal is an int64 member written as a decimal string, so every value
// reads back exactly in any JSON reader.
type decimal int64

func (d decimal) MarshalJSON() ([]byte, error) { return json.Marshal(strconv.FormatInt(int64(d), 10)) }

func (d *decimal) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || strconv.FormatInt(n, 10) != s {
		return fmt.Errorf("member %q is not a decimal int64", s)
	}
	*d = decimal(n)
	return nil
}

// declCase is one case of a declaration's golden file.
type declCase interface{ caseName() string }

// declFile is the counter and owner kinds' file.
//
//nolint:govet // fieldalignment: the field order is the file's member order.
type declFile[C declCase] struct {
	Version  int    `json:"version"`
	Kind     string `json:"kind"`
	Name     string `json:"name"`
	Revision string `json:"revision"`
	Cases    []C    `json:"cases"`
}

// declGolden pins current, d's cases in name order, against the file at
// path; changed says what differs between a recorded case and the
// current one, "" for nothing. sound false, after a store check failed,
// writes nothing.
func declGolden[C declCase](t testing.TB, path, subject, kind string, d *seam.Declaration, current []C, sound bool, changed func(recorded, now C) string) {
	t.Helper()
	cmd := regenerateCommand(t)
	update := os.Getenv("UPDATE_GOLDEN") == "1"
	f := declFile[C]{Version: 1, Kind: kind, Name: d.Name, Revision: d.Revision, Cases: current}
	write := func(why string) {
		if sound {
			writeGolden(t, path, &f, why)
		}
	}
	recorded, found := loadDecl[C](t, path, kind, d.Name, cmd)
	switch {
	case !found && !update:
		t.Fatalf("%s is missing; write it with %s", path, cmd)
	case !found:
		write("a new file")
	case recorded.Revision == d.Revision:
		guarded, stale := diffDecl(recorded.Cases, current, changed)
		verdict(t, path, subject, d.Revision, guarded, stale, update, cmd, write)
	case !update:
		t.Fatalf("%s records revision %q and the declaration reports %q; regenerate it with %s", path, recorded.Revision, d.Revision, cmd)
	default:
		write(fmt.Sprintf("revision %q replaces %q", d.Revision, recorded.Revision))
	}
}

// diffDecl answers the recorded cases that changed, and the cases only
// one side holds.
func diffDecl[C declCase](recorded, current []C, changed func(recorded, now C) string) (guarded, stale []string) {
	now := map[string]C{}
	for _, c := range current {
		now[c.caseName()] = c
	}
	seen := map[string]bool{}
	for _, r := range recorded {
		seen[r.caseName()] = true
		c, ok := now[r.caseName()]
		switch {
		case !ok:
			stale = append(stale, fmt.Sprintf("case %q is recorded and no longer a case", r.caseName()))
		case changed(r, c) != "":
			guarded = append(guarded, fmt.Sprintf("case %q: %s", r.caseName(), changed(r, c)))
		}
	}
	for _, c := range current {
		if !seen[c.caseName()] {
			stale = append(stale, fmt.Sprintf("case %q is not recorded", c.caseName()))
		}
	}
	return guarded, stale
}

// loadDecl reads a declaration's file strictly, answering false when it
// is missing and failing t when it does not read or is not this
// declaration's.
func loadDecl[C declCase](t testing.TB, path, kind, name, cmd string) (declFile[C], bool) {
	t.Helper()
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return declFile[C]{}, false
	}
	if err != nil {
		t.Fatal(err)
	}
	var f declFile[C]
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	err = dec.Decode(&f)
	if err == nil {
		if _, tail := dec.Token(); !errors.Is(tail, io.EOF) {
			err = errors.New("data after the object")
		}
	}
	names := map[string]bool{}
	for _, c := range f.Cases {
		if err == nil && (!caseName.MatchString(c.caseName()) || names[c.caseName()]) {
			err = fmt.Errorf("case name %q is outside the rules or repeated", c.caseName())
		}
		names[c.caseName()] = true
	}
	switch {
	case err != nil:
	case f.Version != 1:
		err = fmt.Errorf("version %d, not 1", f.Version)
	case f.Kind != kind:
		err = fmt.Errorf("kind %q, not %q", f.Kind, kind)
	case f.Name != name:
		err = fmt.Errorf("name %q, not the declaration's %q", f.Name, name)
	}
	if err != nil {
		t.Fatalf("%s: %v; fix or delete the file, then run %s", path, err, cmd)
	}
	return f, true
}
