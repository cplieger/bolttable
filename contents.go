package bolttable

import (
	"context"
	"encoding/json"
	"time"
)

// StoreContents is what a store file or a copy of one holds, as Look finds it.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type StoreContents struct {
	Schema string          `json:"schema"`        // the kind of file, NewSchema's name
	Copy   bool            `json:"copy"`          // a copy, not a store in use
	Made   time.Time       `json:"made,omitzero"` // when the copy was made
	App    string          `json:"app,omitempty"` // the Options.App of the program that made it
	Tables []TableContents `json:"tables"`
}

// TableContents is one table of a StoreContents.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type TableContents struct {
	ID      string `json:"id"`
	Group   string `json:"group"` // the namespace's ID
	Form    int    `json:"form"`
	Records int    `json:"records"` // the damaged ones included
	Damaged int    `json:"damaged"` // those whose checksum fails
	// BadLists are the indexes that are out of order, or that name a record
	// that is not there, and the counters whose total is damaged. A start with Options.DropDamaged builds them anew.
	BadLists []string `json:"bad_lists,omitempty"`
	LeftOut  bool     `json:"left_out,omitempty"` // the copy leaves its records out
}

// Damaged is how many damaged records c counts.
func (c *StoreContents) Damaged() int {
	n := 0
	for i := range c.Tables {
		n += c.Tables[i].Damaged
	}
	return n
}

// Look reads the store file at path whole, every page, the checksum of
// every record and what every index names, and answers what is in it. It needs no schema and writes
// nothing. A file a running program has open answers ErrLocked.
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
	RestoreWaiting RestoreState = "waiting" // laid ready; the next open applies it
	RestoreExpired RestoreState = "expired" // laid ready more than 15 minutes before a start, so not applied
	RestoreDone    RestoreState = "done"
	RestoreFailed  RestoreState = "failed" // the store is as it was; Problem says why
)

// RestoreInfo is the last restore of a store, or the one that waits.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type RestoreInfo struct {
	State   RestoreState `json:"state"`
	From    string       `json:"from"`           // the copy
	Placed  time.Time    `json:"placed"`         // when it was laid ready
	Ended   time.Time    `json:"ended,omitzero"` // when it was done or failed
	Problem string       `json:"problem,omitempty"`
	err     error        // why it failed, for Restore
}
