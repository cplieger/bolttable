package settingstore

import (
	"bytes"
	"context"
	"time"

	"github.com/cplieger/bolttable"
)

// The settings file's tables, declared once: a table is bound to the schema
// instance it was declared in, so every settings file opens with fileSchema.
var (
	fileSchema    = bolttable.NewSchema("settings")
	fileNamespace = bolttable.Must(fileSchema.Namespace("settings"))
	documentTable = bolttable.Must(bolttable.Define(fileNamespace, 1, "document", stringKey{}, rawValue{}, bolttable.TableOptions{}))
	auditTable    = bolttable.Must(bolttable.Define(fileNamespace, 2, "audit", bolttable.Uint64Key{}, bolttable.JSON[Entry](1), bolttable.TableOptions{Silent: true}))
)

// FileSchema is the schema of a product settings file: the document table
// and its audit table, nothing else. Open the settings file's Live with it.
func FileSchema() *bolttable.Schema { return fileSchema }

// Entry is one audit record of a write to the document. It names the paths
// a write changed, never a value.
type Entry struct {
	At         time.Time `json:"at"`
	Credential string    `json:"credential,omitempty"`
	// Op is "save", "import", "upgrade", "migration" or "defaults".
	Op       string   `json:"op"`
	Section  string   `json:"section,omitempty"`
	Paths    []string `json:"paths,omitempty"`
	Revision uint64   `json:"revision"`
	// From and To are the schema versions of an upgrade.
	From int `json:"from,omitempty"`
	To   int `json:"to,omitempty"`
}

// stringKey stores a string key as its bytes.
type stringKey struct{}

func (stringKey) Version() uint32                       { return 1 }
func (stringKey) AppendKey(dst []byte, k string) []byte { return append(dst, k...) }
func (stringKey) ParseKey(b []byte) (string, error)     { return string(b), nil }

// rawValue stores a []byte value as is.
type rawValue struct{}

func (rawValue) Version() uint32 { return 1 }
func (rawValue) Append(dst []byte, v *[]byte) ([]byte, error) {
	return append(dst, *v...), nil
}

func (rawValue) Decode(b []byte, v *[]byte) error {
	*v = bytes.Clone(b)
	return nil
}

// appendAudit writes e as the next entry of the settings file's audit
// table.
func appendAudit(_ context.Context, tx *bolttable.Tx, e Entry) error { //nolint:gocritic // hugeParam: the shape of the audit function an app passes
	id, err := auditTable.NextID(tx)
	if err != nil {
		return err
	}
	return auditTable.Put(tx, id, &e)
}
