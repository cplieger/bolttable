package bolttable_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// A name read from a file reaches an error only under the ID rules, so a
// damaged or planted file cannot put a path or a forged line in the text.
func TestManifestNamesOutsideIDRulesAreCorrupt(t *testing.T) {
	golden, _ := wantManifest(3, 4, 5)
	for _, c := range []struct{ name, from, to string }{
		{"a table ID", "app.c.pages", "app.c/pages"},
		{"an index name", "by_x", "by/x"},
		{"a counter name", "hits", "h\nts"},
	} {
		b := bytes.ReplaceAll(golden, []byte(c.from), []byte(c.to))
		wantCorruptManifest(t, c.name, "app.c", b)
	}
	for _, c := range []struct {
		name string
		b    []byte
	}{
		{"a manifest that does not split", []byte("btm2\x01\xff")},
		{"a manifest header this build does not know", append([]byte("btm9\x01"), golden[5:]...)},
	} {
		_, err := bolttable.ReencodeManifest("/srv/app\nforged", c.b)
		if err == nil || strings.Contains(err.Error(), "/srv") || strings.Contains(err.Error(), "\n") {
			t.Errorf("%s under a key outside the ID rules: %q, want an error naming [*]", c.name, err)
		}
		if ce, ok := errors.AsType[*bolttable.CorruptError](err); ok && ce.Namespace != "[*]" {
			t.Errorf("%s: Namespace = %q, want [*]", c.name, ce.Namespace)
		}
	}
}
