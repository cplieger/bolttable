package snapshot

import (
	"encoding/json/v2"
	"fmt"
	"regexp"
	"slices"
	"time"
)

// stagedName is WorkFile("stage")'s base name form, the only name a
// marker may hand Install, so it never steers a rename outside the part's
// work/.
var stagedName = regexp.MustCompile(`^stage-[0-9a-f]{16}$`)

// marker is the install marker's record, the same bytes in both parts'
// private directories.
type marker struct {
	Started time.Time       `json:"started"`
	Files   map[Part]string `json:"files"`
	ID      string          `json:"id"`
	Op      Op              `json:"op"`
	Remove  []Part          `json:"remove"`
	Format  int             `json:"format"`
}

// decodeMarker decodes b strictly: one object of known members, none
// repeated, each within its rule; any other bytes answer an error matching
// ErrDamaged that names the broken rule and no byte of b. InstallMark
// bounds b at 4 KiB.
func decodeMarker(b []byte) (marker, error) {
	var m marker
	if err := json.Unmarshal(b, &m, json.RejectUnknownMembers(true)); err != nil {
		return marker{}, damaged("the record does not decode")
	}
	if err := m.check(); err != nil {
		return marker{}, err
	}
	return m, nil
}

func (m *marker) check() error {
	switch {
	case m.Format != 1:
		return damaged("format is not 1")
	case !isOpID(m.ID):
		return damaged("id is not 32 lowercase hex digits")
	case m.Op != OpRestore && m.Op != OpReset:
		return damaged("op is neither restore nor reset")
	case m.Started.IsZero():
		return damaged("started is missing")
	case m.Files == nil || m.Remove == nil:
		return damaged("files or remove is missing")
	}
	for part, name := range m.Files {
		if !slices.Contains(Parts(), part) {
			return damaged("files names an unknown part")
		}
		if !stagedName.MatchString(name) {
			return damaged("files names a file that is not a staged file")
		}
	}
	for i, part := range m.Remove {
		_, staged := m.Files[part]
		if !slices.Contains(Parts(), part) || slices.Contains(m.Remove[:i], part) || staged {
			return damaged("remove names an unknown part, one twice or one files names")
		}
	}
	return nil
}

// parts answers every part m installs or removes, in part order.
func (m *marker) parts() []Part {
	var out []Part
	for _, p := range Parts() {
		if _, staged := m.Files[p]; staged || slices.Contains(m.Remove, p) {
			out = append(out, p)
		}
	}
	return out
}

// isOpID reports whether id is 32 lowercase hex digits.
func isOpID(id string) bool {
	if len(id) != 32 {
		return false
	}
	for _, c := range []byte(id) {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// damaged answers an error matching ErrDamaged naming the broken rule.
func damaged(rule string) error { return fmt.Errorf("%w: %s", ErrDamaged, rule) }
