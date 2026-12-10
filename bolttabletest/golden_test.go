package bolttabletest_test

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

// recorder is a testing.TB that records failures instead of failing the
// test; Fatal and FailNow end the helper's goroutine.
type recorder struct {
	testing.TB
	mu     sync.Mutex
	failed bool
	text   []string
}

func (r *recorder) note(failed bool, s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failed = r.failed || failed
	r.text = append(r.text, s)
}

func (*recorder) Helper()                     {}
func (r *recorder) Log(a ...any)              { r.note(false, fmt.Sprint(a...)) }
func (r *recorder) Logf(f string, a ...any)   { r.note(false, fmt.Sprintf(f, a...)) }
func (r *recorder) Error(a ...any)            { r.note(true, fmt.Sprint(a...)) }
func (r *recorder) Errorf(f string, a ...any) { r.note(true, fmt.Sprintf(f, a...)) }
func (r *recorder) Fail()                     { r.note(true, "") }
func (r *recorder) FailNow()                  { r.Fail(); runtime.Goexit() }
func (r *recorder) Fatal(a ...any)            { r.Error(a...); runtime.Goexit() }
func (r *recorder) Fatalf(f string, a ...any) { r.Errorf(f, a...); runtime.Goexit() }
func (r *recorder) Failed() bool              { r.mu.Lock(); defer r.mu.Unlock(); return r.failed }
func (r *recorder) output() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.text, "\n")
}

// record runs fn against a recorder on its own goroutine.
func record(t *testing.T, fn func(tb testing.TB)) *recorder {
	t.Helper()
	r := &recorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn(r)
	}()
	<-done
	return r
}

// wantPass and wantFail check a recorded run, and wantFail that its output
// holds each of parts.
func wantPass(t *testing.T, what string, r *recorder) {
	t.Helper()
	if r.Failed() {
		t.Errorf("%s failed:\n%s", what, r.output())
	}
}

func wantFail(t *testing.T, what string, r *recorder, parts ...string) {
	t.Helper()
	if !r.Failed() {
		t.Errorf("%s passed, want a failure", what)
		return
	}
	for _, p := range parts {
		if !strings.Contains(r.output(), p) {
			t.Errorf("%s: the failure does not hold %q:\n%s", what, p, r.output())
		}
	}
}

// regenerate is the part of every failure that names the command.
const regenerate = "UPDATE_GOLDEN=1 go test ./bolttabletest/ -run "

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestLibraryKeyCodecs(t *testing.T) {
	ts := func(sec, nsec int64) time.Time { return time.Unix(sec, nsec).UTC() }
	// The first instant time.Time holds is math.MinInt64 seconds after year
	// 1; its Unix seconds wrap, as time.Time's own arithmetic does.
	firstSec := int64(math.MinInt64)
	firstSec -= 62135596800
	t.Run("uint64", func(t *testing.T) {
		bolttabletest.GoldenKeys(t, bolttable.Uint64Key{}, "testdata/keys/uint64.json",
			map[string]uint64{"zero": 0, "one": 1, "max": math.MaxUint64, "mixed": 0x0102030405060708})
	})
	t.Run("bytes", func(t *testing.T) {
		bolttabletest.GoldenKeys(t, bolttable.BytesKey{}, "testdata/keys/bytes.json",
			map[string][]byte{"one": {0}, "plain": []byte("abc"), "high": {0xff, 0x00, 0xfe}})
	})
	t.Run("string", func(t *testing.T) {
		bolttabletest.GoldenKeys(t, bolttable.StringKey{}, "testdata/keys/string.json",
			map[string]string{"empty": "", "plain": "abc", "zero-byte": "a\x00b", "long": strings.Repeat("x", 32000)})
	})
	t.Run("int64", func(t *testing.T) {
		bolttabletest.GoldenKeys(t, bolttable.Int64Key{}, "testdata/keys/int64.json",
			map[string]int64{"min": math.MinInt64, "minus-one": -1, "zero": 0, "max": math.MaxInt64})
	})
	t.Run("time", func(t *testing.T) {
		bolttabletest.GoldenKeys(t, bolttable.TimeKey{}, "testdata/keys/time.json",
			map[string]time.Time{
				"first": time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
				"epoch": ts(0, 0),
				"nanos": ts(1765274400, 123456789),
				"last":  time.Unix(math.MaxInt64-62135596800, 999999999).UTC(),
				"min":   time.Unix(firstSec, 0).UTC(),
			})
	})
}

// fixtureKey is an app key codec whose bytes and parser a case changes.
type fixtureKey struct {
	revision string
	suffix   string // appended after the key
	refuse   string // a key ParseKey refuses
}

func (fixtureKey) Format() string     { return "dev.test.key" }
func (c fixtureKey) Revision() string { return c.revision }
func (c fixtureKey) AppendKey(dst []byte, k string) []byte {
	return append(append(dst, k...), c.suffix...)
}

func (c fixtureKey) ParseKey(b []byte) (string, error) {
	k, ok := strings.CutSuffix(string(b), c.suffix)
	if !ok || k == c.refuse {
		return "", errors.New("unparsable")
	}
	return k, nil
}

var fixtureKeys = map[string]string{"a": "alpha", "b": "beta"}

func TestGoldenKeysFailsOnChangedBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.json")
	keys := func(c fixtureKey) func(testing.TB) {
		return func(tb testing.TB) { bolttabletest.GoldenKeys(tb, c, path, fixtureKeys) }
	}
	wantFail(t, "a missing file", record(t, keys(fixtureKey{revision: "1"})), regenerate+"'^TestGoldenKeysFailsOnChangedBytes$'")
	t.Setenv("UPDATE_GOLDEN", "1")
	wantPass(t, "the first write", record(t, keys(fixtureKey{revision: "1"})))
	written := readFile(t, path)

	t.Setenv("UPDATE_GOLDEN", "")
	wantPass(t, "a plain run", record(t, keys(fixtureKey{revision: "1"})))
	changed := fixtureKey{revision: "1", suffix: "!"}
	wantFail(t, "changed bytes", record(t, keys(changed)), `"a"`, "bytes", "new revision", regenerate)
	t.Setenv("UPDATE_GOLDEN", "1")
	wantFail(t, "a rewrite under the old revision", record(t, keys(changed)), `"a"`, "new revision")
	if !bytes.Equal(readFile(t, path), written) {
		t.Error("a refused rewrite changed the file")
	}
	wantPass(t, "a rewrite under a new revision", record(t, keys(fixtureKey{revision: "2", suffix: "!"})))
	if bytes.Equal(readFile(t, path), written) {
		t.Error("the rewrite left the file as it was")
	}
	t.Setenv("UPDATE_GOLDEN", "")
	wantPass(t, "a plain run after the rewrite", record(t, keys(fixtureKey{revision: "2", suffix: "!"})))
	wantFail(t, "a plain run under another revision", record(t, keys(fixtureKey{revision: "3", suffix: "!"})), `"2"`, `"3"`, regenerate)

	other := filepath.Join(t.TempDir(), "other.json")
	if err := os.WriteFile(other, bytes.Replace(readFile(t, path), []byte(`"dev.test.key"`), []byte(`"dev.test.other"`), 1), 0o600); err != nil {
		t.Fatal(err)
	}
	wantFail(t, "a file recording another format", record(t, func(tb testing.TB) {
		bolttabletest.GoldenKeys(tb, fixtureKey{revision: "2", suffix: "!"}, other, fixtureKeys)
	}), `"dev.test.other"`, regenerate)
}

func TestGoldenKeysRecordedFormsParse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.json")
	t.Setenv("UPDATE_GOLDEN", "1")
	wantPass(t, "the first write", record(t, func(tb testing.TB) {
		bolttabletest.GoldenKeys(tb, fixtureKey{revision: "1"}, path, fixtureKeys)
	}))
	strict := fixtureKey{revision: "1", refuse: "beta"}
	wantFail(t, "a rewrite with a stricter parser", record(t, func(tb testing.TB) {
		bolttabletest.GoldenKeys(tb, strict, path, fixtureKeys)
	}), `"b"`, "parse", "new revision")
	t.Setenv("UPDATE_GOLDEN", "")
	wantFail(t, "a plain run with a stricter parser", record(t, func(tb testing.TB) {
		bolttabletest.GoldenKeys(tb, strict, path, map[string]string{"a": "alpha", "b": "beta"})
	}), `"b"`, "parse")
}

// counted is the value of the value fixtures: Double is derived from N.
type counted struct {
	N      int
	Double int
}

// fixtureValue writes N in decimal, or in the alternative form alt for
// the case whose N is altFor; its decoder reads both forms.
type fixtureValue struct {
	revision string
	form     string // a fmt verb for N
	altFor   int
	altForm  string
	reads    []string // extra prefixes Decode accepts
	factor   int      // Decode sets Double to N times factor
	empty    int      // the N encoded as zero bytes
	failFor  int      // the N whose Append fails
}

func (fixtureValue) Format() string     { return "dev.test.value" }
func (c fixtureValue) Revision() string { return c.revision }
func (c fixtureValue) Append(dst []byte, v *counted) ([]byte, error) {
	switch {
	case v.N == c.failFor && c.failFor != 0:
		return nil, errors.New("cannot encode")
	case v.N == c.empty && c.empty != 0:
		return dst, nil
	case v.N == c.altFor && c.altFor != 0:
		return fmt.Appendf(dst, c.altForm, v.N), nil
	}
	return fmt.Appendf(dst, c.form, v.N), nil
}

func (c fixtureValue) Decode(b []byte, v *counted) error {
	s := string(b)
	if s == "" {
		s = strconv.Itoa(c.empty)
	}
	for _, p := range append([]string{"#"}, c.reads...) {
		s = strings.TrimPrefix(s, p)
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return err
	}
	f := c.factor
	if f == 0 {
		f = 2
	}
	*v = counted{N: n, Double: n * f}
	return nil
}

func (fixtureValue) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("dev.test.value"))
}

var fixtureValues = map[string]counted{"one": {1, 2}, "two": {2, 4}}

func TestGoldenValuesFailsOnChangedMeaning(t *testing.T) {
	path := filepath.Join(t.TempDir(), "values.json")
	values := func(c fixtureValue) func(testing.TB) {
		return func(tb testing.TB) { bolttabletest.GoldenValues(tb, c, path, fixtureValues) }
	}
	base := fixtureValue{revision: "1", form: "%d"}
	t.Setenv("UPDATE_GOLDEN", "1")
	wantPass(t, "the first write", record(t, values(base)))
	written := readFile(t, path)
	t.Setenv("UPDATE_GOLDEN", "")
	wantPass(t, "a plain run", record(t, values(base)))

	hexed := fixtureValue{revision: "1", form: "#%d"}
	wantFail(t, "changed bytes", record(t, values(hexed)), `"one"`, "bytes", "new revision", regenerate)
	wrong := fixtureValue{revision: "1", form: "%d", factor: 3}
	wantFail(t, "a decoder that sets a derived member wrongly", record(t, values(wrong)), `"one"`, "decode")
	t.Setenv("UPDATE_GOLDEN", "1")
	wantFail(t, "a rewrite of changed bytes under the old revision", record(t, values(hexed)), "new revision")
	wantFail(t, "a rewrite with a wrong decoder under the old revision", record(t, values(wrong)), "new revision")
	if !bytes.Equal(readFile(t, path), written) {
		t.Error("a refused rewrite changed the file")
	}
	wantPass(t, "a rewrite under a new revision", record(t, values(fixtureValue{revision: "2", form: "#%d"})))
	if !strings.Contains(string(readFile(t, path)), `"bytes": "2331"`) {
		t.Errorf("the rewrite does not record the current encoding:\n%s", readFile(t, path))
	}
	t.Setenv("UPDATE_GOLDEN", "")
	wantPass(t, "a plain run after the rewrite", record(t, values(fixtureValue{revision: "2", form: "#%d"})))

	other := filepath.Join(t.TempDir(), "other.json")
	if err := os.WriteFile(other, bytes.Replace(readFile(t, path), []byte(`"kind": "values"`), []byte(`"kind": "keys"`), 1), 0o600); err != nil {
		t.Fatal(err)
	}
	wantFail(t, "a file of another kind", record(t, func(tb testing.TB) {
		bolttabletest.GoldenValues(tb, fixtureValue{revision: "2", form: "#%d"}, other, fixtureValues)
	}), `"keys"`, regenerate)
	wantFail(t, "an Append error", record(t, func(tb testing.TB) {
		bolttabletest.GoldenValues(tb, fixtureValue{revision: "2", form: "#%d", failFor: 2}, path, fixtureValues)
	}), `"two"`, "cannot encode")
}

func TestGoldenValuesFreezesEmittedForms(t *testing.T) {
	path := filepath.Join(t.TempDir(), "values.json")
	values := func(c fixtureValue) func(testing.TB) {
		return func(tb testing.TB) { bolttabletest.GoldenValues(tb, c, path, fixtureValues) }
	}
	t.Setenv("UPDATE_GOLDEN", "1")
	wantPass(t, "the first write", record(t, values(fixtureValue{revision: "1", form: "%d"})))
	written := readFile(t, path)

	newForm := fixtureValue{revision: "1", form: "%d", altFor: 2, altForm: "#%d"}
	wantFail(t, "a new form under the old revision", record(t, values(newForm)), `"two"`, "new revision")
	t.Setenv("UPDATE_GOLDEN", "")
	wantFail(t, "a plain run of a new form", record(t, values(newForm)), `"two"`)

	learned := fixtureValue{revision: "1", form: "%d", reads: []string{"v1:"}}
	wantPass(t, "a decoder that learned a form", record(t, values(learned)))
	t.Setenv("UPDATE_GOLDEN", "1")
	wantPass(t, "a rewrite with a decoder that learned a form", record(t, values(learned)))
	if !bytes.Equal(readFile(t, path), written) {
		t.Error("a decoder that learned a form changed the file")
	}
}

func TestGoldenValuesEqual(t *testing.T) {
	path := filepath.Join(t.TempDir(), "values.json")
	c := bolttable.JSON[time.Time](bolttable.JSONOptions{})
	cases := map[string]time.Time{"zoned": time.Date(2026, 12, 9, 10, 0, 0, 0, time.FixedZone("CET", 3600))}
	t.Setenv("UPDATE_GOLDEN", "1")
	wantPass(t, "the first write", record(t, func(tb testing.TB) {
		bolttabletest.GoldenValuesEqual(tb, c, path, cases, time.Time.Equal)
	}))
	t.Setenv("UPDATE_GOLDEN", "")
	wantFail(t, "reflect.DeepEqual over a zoned time", record(t, func(tb testing.TB) {
		bolttabletest.GoldenValues(tb, c, path, cases)
	}), `"zoned"`, "decode")
	wantPass(t, "a declared equality", record(t, func(tb testing.TB) {
		bolttabletest.GoldenValuesEqual(tb, c, path, cases, time.Time.Equal)
	}))
}

func TestGoldenFileOrderIsFixed(t *testing.T) {
	cases := map[string]string{}
	for i := range 40 {
		cases[fmt.Sprintf("case-%02d", i)] = strconv.Itoa(i * 7)
	}
	t.Setenv("UPDATE_GOLDEN", "1")
	var files [][]byte
	for range 2 {
		path := filepath.Join(t.TempDir(), "keys.json")
		wantPass(t, "a write", record(t, func(tb testing.TB) {
			bolttabletest.GoldenKeys(tb, fixtureKey{revision: "1"}, path, cases)
		}))
		files = append(files, readFile(t, path))
	}
	if !bytes.Equal(files[0], files[1]) {
		t.Error("two runs over one map wrote different files")
	}
	text := string(files[0])
	if !bytes.HasSuffix(files[0], []byte("}\n")) || !strings.Contains(text, "\n  \"version\": 1,\n") {
		t.Errorf("the file is not two-space indented JSON with a final newline:\n%s", text)
	}
	last := -1
	for i := range 40 {
		at := strings.Index(text, fmt.Sprintf(`"name": "case-%02d"`, i))
		if at <= last {
			t.Fatalf("case-%02d is out of name order", i)
		}
		last = at
	}
}

// emptyRevision is an app value codec whose Revision is empty.
type emptyRevision struct{ fixtureValue }

func (emptyRevision) Revision() string { return "" }

func TestGoldenEmptyFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "values.json")
	c := emptyRevision{fixtureValue{form: "%d", empty: 5}}
	cases := map[string]counted{"empty": {5, 10}, "one": {1, 2}}
	t.Setenv("UPDATE_GOLDEN", "1")
	wantPass(t, "the first write", record(t, func(tb testing.TB) { bolttabletest.GoldenValues(tb, c, path, cases) }))
	text := string(readFile(t, path))
	for _, want := range []string{`"revision": ""`, "\"name\": \"empty\",\n      \"bytes\": \"\"\n"} {
		if !strings.Contains(text, want) {
			t.Errorf("the file does not hold %q:\n%s", want, text)
		}
	}
	t.Setenv("UPDATE_GOLDEN", "")
	wantPass(t, "a plain run", record(t, func(tb testing.TB) { bolttabletest.GoldenValues(tb, c, path, cases) }))

	for _, bad := range []struct{ name, edit, want string }{
		{"an unknown member", `"version": 1,`, `"version": 1, "extra": 1,`},
		{"data after the object", "}\n", "}\n{}\n"},
		{"another version", `"version": 1`, `"version": 2`},
		{"bytes that are not hex", `"bytes": "31"`, `"bytes": "3g"`},
		{"upper-case hex", `"bytes": "31"`, `"bytes": "3A"`},
		{"a case name outside the rules", `"name": "one"`, `"name": "o n e"`},
	} {
		broken := filepath.Join(t.TempDir(), "broken.json")
		edited := strings.Replace(text, bad.edit, bad.want, 1)
		if edited == text {
			t.Fatalf("%s: the edit did not apply", bad.name)
		}
		if err := os.WriteFile(broken, []byte(edited), 0o600); err != nil {
			t.Fatal(err)
		}
		wantFail(t, bad.name, record(t, func(tb testing.TB) { bolttabletest.GoldenValues(tb, c, broken, cases) }), regenerate)
	}
}

func TestGoldenCaseNames(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.json")
	t.Setenv("UPDATE_GOLDEN", "1")
	for _, name := range []string{"", "a b", strings.Repeat("n", 65), "é"} {
		wantFail(t, "case name "+name, record(t, func(tb testing.TB) {
			bolttabletest.GoldenKeys(tb, fixtureKey{revision: "1"}, path, map[string]string{name: "k"})
		}), strconv.Quote(name))
	}
	wantPass(t, "a case name of 64 bytes", record(t, func(tb testing.TB) {
		bolttabletest.GoldenKeys(tb, fixtureKey{revision: "1"}, path, map[string]string{strings.Repeat("N", 64): "k", "a.b-c_9": "j"})
	}))
}

func TestGoldenCasesMustMatchTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.json")
	t.Setenv("UPDATE_GOLDEN", "1")
	wantPass(t, "the first write", record(t, func(tb testing.TB) {
		bolttabletest.GoldenKeys(tb, fixtureKey{revision: "1"}, path, fixtureKeys)
	}))
	t.Setenv("UPDATE_GOLDEN", "")
	wantFail(t, "an added case", record(t, func(tb testing.TB) {
		bolttabletest.GoldenKeys(tb, fixtureKey{revision: "1"}, path, map[string]string{"a": "alpha", "b": "beta", "c": "gamma"})
	}), `"c"`, regenerate)
	wantFail(t, "a removed case", record(t, func(tb testing.TB) {
		bolttabletest.GoldenKeys(tb, fixtureKey{revision: "1"}, path, map[string]string{"a": "alpha"})
	}), `"b"`, regenerate)
	t.Setenv("UPDATE_GOLDEN", "1")
	wantPass(t, "a rewrite adding a case under the revision", record(t, func(tb testing.TB) {
		bolttabletest.GoldenKeys(tb, fixtureKey{revision: "1"}, path, map[string]string{"a": "alpha", "b": "beta", "c": "gamma"})
	}))
	t.Setenv("UPDATE_GOLDEN", "")
	wantPass(t, "a plain run after it", record(t, func(tb testing.TB) {
		bolttabletest.GoldenKeys(tb, fixtureKey{revision: "1"}, path, map[string]string{"a": "alpha", "b": "beta", "c": "gamma"})
	}))
}
