// Package wirestand holds github.com/cplieger/go/httpwire's FieldError,
// Error, Quiet and Quiescer under their names, shared by settingstore and
// snapshot until the module requires a tagged httpwire, whose types
// replace these one for one.
package wirestand

import "context"

// FieldError names one refused part of a request: Path is the JSON path
// or the query key, Code the field code.
type FieldError struct {
	Path    string `json:"path"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Error is a refusal carrying its code and the refused fields.
type Error struct {
	Code    string
	Message string
	Fields  []FieldError
}

func (e *Error) Error() string {
	if e.Message == "" {
		return e.Code
	}
	return e.Code + ": " + e.Message
}

// Quiet is how far a Quiescer quiets.
type Quiet int

const (
	// QuietWrites holds writes while a file's replacement is staged.
	QuietWrites Quiet = iota + 1
	// QuietAll also holds every other request, for the swap itself.
	QuietAll
)

// Quiescer is quieted while a database file it reads is replaced. It
// returns from Quiesce(ctx, QuietAll) only once it will commit nothing
// derived from the old file after the reopen. resume is idempotent.
type Quiescer interface {
	Quiesce(ctx context.Context, q Quiet) (resume func(), err error)
}
