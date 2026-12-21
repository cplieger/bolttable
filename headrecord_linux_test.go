package bolttable_test

import (
	"path/filepath"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func TestHeadRecordContradictionRefused(t *testing.T) {
	for _, c := range []struct {
		name    string
		commits uint64
		edit    func(tx *bolttable.Tx) error
	}{
		{"a 15-byte head", 1, func(tx *bolttable.Tx) error { return bolttable.SetHeadBytes(tx, make([]byte, 15)) }},
		{"a lastmark above the head's revision", 2, func(tx *bolttable.Tx) error { return bolttable.SetHead(tx, 2, 3) }},
		{"a head at 2^63", 1, func(tx *bolttable.Tx) error { return bolttable.SetHead(tx, 1<<63, 0) }},
		{"a head lowered below the log's last entry", 9, func(tx *bolttable.Tx) error { return bolttable.SetHead(tx, 8, 0) }},
		{"a lastmark naming an app entry", 3, func(tx *bolttable.Tx) error { return bolttable.SetHead(tx, 3, 2) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			path, s, users := liveStore(t)
			db := openSchema(t, path, s)
			commitRows(t, db, users, c.commits)
			handEdit(t, db, c.edit)
			closeDB(t, db)
			before := snapshot(t, filepath.Dir(path))
			db, err := bolttable.Open(t.Context(), path, s, storeOptions())
			closeIfOpen(t, db)
			if !isCorrupt(err, bolttable.CorruptRecord) {
				t.Errorf("Open = %v, want a *CorruptError CorruptRecord", err)
			}
			ro, err := bolttable.OpenReadOnly(t.Context(), path, s, bolttable.ReadOptions{})
			if ro != nil {
				t.Error("OpenReadOnly answered a ReadDB")
				_ = ro.Close(closeContext(t))
			}
			if !isCorrupt(err, bolttable.CorruptRecord) {
				t.Errorf("OpenReadOnly = %v, want a *CorruptError CorruptRecord", err)
			}
			sameTree(t, filepath.Dir(path), before)
		})
	}
}
