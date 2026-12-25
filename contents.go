package bolttable

import (
	"context"
	"encoding/json"
	"time"
)

// The types with JSON names, here, in copies and in settings, are answers of the
// apps: the first paragraph of their comments and the comments of their fields
// stand in each app's description, so they speak to whoever calls the app.

// StoreContents is what a store file or a copy of one holds.
//
// Look reads it. Schema is NewSchema's name, App the Options.App of the program
// that made the copy.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type StoreContents struct {
	Schema string          `json:"schema"`        // the kind of store, such as the app's name
	Copy   bool            `json:"copy"`          // a copy, not a store in use
	Made   time.Time       `json:"made,omitzero"` // when the copy was made
	App    string          `json:"app,omitempty"` // the version of the app that made the copy
	Tables []TableContents `json:"tables"`
}

// TableContents is one table of a store or a copy.
//
// Group is the namespace's ID. A start with Options.DropDamaged goes on without
// the damaged records and builds the BadLists anew.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type TableContents struct {
	ID      string `json:"id"`
	Group   string `json:"group"`   // the group of tables it belongs to
	Form    int    `json:"form"`    // the number of its records' form; an update raises it
	Records int    `json:"records"` // the damaged ones included
	Damaged int    `json:"damaged"` // those that are not what was stored
	// The lists and totals kept beside the records that are damaged; the records
	// themselves are whole.
	BadLists []string `json:"bad_lists,omitempty"`
	LeftOut  bool     `json:"left_out,omitempty"` // its records are not in the copy: they can be fetched again, or the app keeps them out
}

// Damaged is how many damaged records c counts.
func (c *StoreContents) Damaged() int {
	n := 0
	for i := range c.Tables {
		n += c.Tables[i].Damaged
	}
	return n
}

// Look reads the store file at path whole, every page, the checksum of every
// record and what every index names, and answers what is in it. It needs no
// schema and writes nothing. A file a running program has open answers
// ErrLocked.
func Look(ctx context.Context, path string) (StoreContents, error) { return look(ctx, path) }

// copyMark is the library bucket's record "copy": the file is a copy, which an
// open never serves as it is.
type copyMark struct {
	Made time.Time `json:"made"`
	App  string    `json:"app,omitempty"`
	Back bool      `json:"back,omitempty"` // put there by GoBack: the same file stands among the older ones
}

var copyKeyName = []byte("copy")

func (m copyMark) encode() []byte {
	b, _ := json.Marshal(m)
	return b
}

// restoreWait is how long a copy laid ready waits for the restart: one that
// is found later is not applied, only reported.
const restoreWait = 15 * time.Minute

// RestoreState is where a restore stands.
type RestoreState string

// The states of a restore.
const (
	RestoreWaiting RestoreState = "waiting" // laid ready; the next start applies it
	RestoreExpired RestoreState = "expired" // laid ready more than 15 minutes before a start, so not applied
	RestoreDone    RestoreState = "done"
	RestoreFailed  RestoreState = "failed" // the store is as it was, and problem says why
)

// RestoreInfo is the last restore of a store, or the one that waits.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type RestoreInfo struct {
	State   RestoreState `json:"state"`
	From    string       `json:"from"`              // the copy
	Placed  time.Time    `json:"placed"`            // when it was laid ready
	Ended   time.Time    `json:"ended,omitzero"`    // when it was done or failed
	Problem string       `json:"problem,omitempty"` // why it failed
	err     error        // why it failed, for Restore
}
