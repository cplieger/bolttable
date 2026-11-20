package snapshot

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

// markerFormat is the format of the marker and the kept record.
const markerFormat = 1

// The operation a marker commits, and the kind of import it finishes.
const (
	opImport    = "import"
	opRevert    = "revert"
	opKeep      = "keep"
	opResolve   = "resolve"
	kindImport  = "import"
	kindRestore = "restore"
	kindReset   = "reset"
	kindResolve = "resolve"
)

// marker is the commit point's record: once it is durable the operation
// only rolls forward. The kept record is an import's marker.
type marker struct {
	Started time.Time `json:"started"`
	// Op is the operation the marker commits.
	Op string `json:"op"`
	// Kind is the import's kind, the kept generation's Op; a revert or a
	// keep names the kind of the generation it decides.
	Kind string `json:"kind"`
	ID   string `json:"id"`
	// Kept is the id of the kept generation a revert or a keep decides,
	// empty for an import.
	Kept  string       `json:"kept,omitempty"`
	Parts []string     `json:"parts"`
	Files []markerFile `json:"files"`
	// Format is markerFormat.
	Format int `json:"format"`
}

// markerFile is one file the operation replaces.
type markerFile struct {
	Part      string `json:"part"`
	Live      string `json:"live"`
	Staged    string `json:"staged"`
	PreImport string `json:"pre_import"`
	// LiveAbsent is true when no live file existed at staging, so the swap
	// sets nothing aside.
	LiveAbsent bool `json:"live_absent"`
}

// newOpID is an operation's id: 16 random bytes in lowercase hex.
func newOpID() string {
	var b [16]byte
	// crypto/rand.Read never returns an error (Go 1.24+).
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// kept is the kept generation m leaves: what it set aside.
func (m *marker) kept() *Kept {
	k := &Kept{Started: m.Started, Op: m.Kind, Parts: []string{}}
	for _, f := range m.Files {
		if !f.LiveAbsent {
			k.Parts = append(k.Parts, f.Part)
		}
	}
	return k
}
