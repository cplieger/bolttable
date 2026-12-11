package bolttable

import "time"

// Stamp returns the commit stamp of the physical transaction tx runs in.
func (tx *Tx) Stamp() (time.Time, error) { return time.Time{}, nil }

// StampHead returns the last commit stamp the file holds, as this
// transaction's snapshot sees it.
func (r *ReadTx) StampHead() (head time.Time, ok bool, err error) { return time.Time{}, false, nil }
