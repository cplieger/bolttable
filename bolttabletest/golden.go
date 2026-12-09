// Package bolttabletest holds test helpers for programs built on
// bolttable. The golden helpers pin what a declaration stores, so a change
// of stored bytes fails its own pull request, not a lookup in production.
//
// A golden file is encoding/json of one object, two-space indented with a
// final newline, its cases in name order and its bytes lowercase hex ("" for
// none). A file with an unknown member, trailing data, another version,
// kind or format, or bad hex fails before any case, in every mode. A case
// name is 1 to 64 bytes of ASCII letters, digits, '.', '-' and '_'.
//
// UPDATE_GOLDEN=1 rewrites a file, but never records new bytes for a case
// under the revision that wrote the old ones, nor keeps one its codec no
// longer reads: that fails, printing a fresh revision to declare. Every
// failure names the case, what changed and the regeneration command.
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
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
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
// (reflect.DeepEqual). Under the revision the file records, a changed
// encoding or decoding fails and is never rewritten; under a changed
// revision UPDATE_GOLDEN=1 rewrites the file. A decoder that learns to read
// another form while Append's bytes stay the same passes with the file
// unchanged.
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
	readable := roundTrips(t, path, c, cases, added)
	if len(guarded) > 0 {
		for _, g := range guarded {
			t.Errorf("%s: %s under revision %q", path, g, c.revision)
		}
		what := "a rewrite is refused under the revision that recorded them"
		if !update {
			what = "the codec changed what it stores"
		}
		t.Errorf("%s: %s; declare a new revision, for example %q, then run %s", path, what, freshRevision(), cmd)
		return
	}
	if !readable || len(stale) == 0 {
		return
	}
	if !update {
		t.Errorf("%s is out of date: %s; regenerate it with %s", path, strings.Join(stale, "; "), cmd)
		return
	}
	writeGolden(t, path, current, strings.Join(stale, "; "))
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

func writeGolden(t testing.TB, path string, f *goldenFile, why string) {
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
