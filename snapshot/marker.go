package snapshot

import (
	"crypto/rand"
	"encoding/hex"
	"slices"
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
	// Reset is the namespaces the staged file's open reset.
	Reset []string `json:"reset,omitempty"`
	// LiveAbsent is true when no live file existed at staging, so the swap
	// sets nothing aside.
	LiveAbsent bool `json:"live_absent"`
}

// outcome is the Outcome of m's operation once it finished.
func (m *marker) outcome() Outcome {
	o := Outcome{Op: m.Op, Committed: true, Started: m.Started, Parts: slices.Clone(m.Parts)}
	if m.Op == opImport {
		o.Reset = resetsOf(m.Files)
	}
	return o
}

// resetsOf is each file's reset namespaces by part; nil when none.
func resetsOf(files []markerFile) map[string][]string {
	var r map[string][]string
	for _, f := range files {
		if len(f.Reset) > 0 {
			if r == nil {
				r = map[string][]string{}
			}
			r[f.Part] = slices.Clone(f.Reset)
		}
	}
	return r
}

// sameMarkerFile reports whether f and g name the same file in the same state.
func sameMarkerFile(f, g *markerFile) bool {
	return f.Part == g.Part && f.Live == g.Live && f.Staged == g.Staged && f.PreImport == g.PreImport &&
		f.LiveAbsent == g.LiveAbsent && slices.Equal(f.Reset, g.Reset)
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
