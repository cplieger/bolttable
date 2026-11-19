package settingstore

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/cplieger/bolttable"
)

// documentKey is the one row of the document table.
const documentKey = "document"

// row is the stored document row: the schema version of the build that
// wrote it, the document's revision and each section's with its last write
// time, the restart marks by path with the components they name, and the
// document itself.
type row struct {
	Schema     *int                 `json:"schema"`
	Sections   map[string]uint64    `json:"sections"`
	Marks      map[string]string    `json:"marks"`
	Components map[string]Component `json:"components"`
	Changed    map[string]time.Time `json:"changed"`
	Document   jsontext.Value       `json:"document"`
	Revision   uint64               `json:"revision"`
}

// rowJSON reads a row strictly and writes it with its maps in key order, so
// an unchanged row encodes to the same bytes.
var rowJSON = json.JoinOptions(json.RejectUnknownMembers(true), json.Deterministic(true))

// formatError is a stored row this build cannot read as it stands.
func formatError(format string, a ...any) error {
	return fmt.Errorf("%w: %s", bolttable.ErrFormat, fmt.Sprintf(format, a...))
}

// decodeRow reads a stored row, refusing one with no schema or document.
func decodeRow(raw []byte) (*row, error) {
	var r row
	if err := json.Unmarshal(raw, &r, rowJSON); err != nil {
		return nil, fmt.Errorf("%w: the document row does not decode: %w", bolttable.ErrFormat, err)
	}
	switch {
	case r.Schema == nil:
		return nil, formatError("the document row has no schema")
	case r.Document == nil:
		return nil, formatError("the document row has no document")
	}
	if r.Marks == nil {
		r.Marks = map[string]string{}
	}
	if r.Components == nil {
		r.Components = map[string]Component{}
	}
	if err := checkComponents(&r); err != nil {
		return nil, err
	}
	return &r, nil
}

func encodeRow(r *row) ([]byte, error) { return json.Marshal(r, rowJSON) }

// decodeDocument reads the row's document at this build's schema: every
// section's revision present and no other, and the document strict.
func (s *Store[D]) decodeDocument(r *row) (D, error) {
	var doc D
	names := s.sectionNames()
	if got := slices.Sorted(maps.Keys(r.Sections)); !slices.Equal(got, names) {
		return doc, formatError("the stored sections %q are not the schema's %q", got, names)
	}
	if got := slices.Sorted(maps.Keys(r.Changed)); !slices.Equal(got, names) {
		return doc, formatError("the stored changed times %q are not the schema's sections %q", got, names)
	}
	if err := json.Unmarshal(r.Document, &doc, storedJSON); err != nil {
		return doc, fmt.Errorf("%w: the document does not decode: %w", bolttable.ErrFormat, err)
	}
	return doc, nil
}

// sectionNames answers the schema's section names, sorted.
func (s *Store[D]) sectionNames() []string {
	names := make([]string, 0, len(s.c.sections))
	for i := range s.c.sections {
		names = append(names, s.c.sections[i].name)
	}
	slices.Sort(names)
	return names
}
