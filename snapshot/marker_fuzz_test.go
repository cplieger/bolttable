package snapshot

import (
	"errors"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// stageForm is WorkFile("stage")'s base name form (core 1.18), and
// idForm an operation ID's (section 7).
var (
	stageForm = regexp.MustCompile(`^stage-[0-9a-f]{16}$`)
	idForm    = regexp.MustCompile(`^[0-9a-f]{32}$`)
)

// markerSeeds are FuzzMarker's seeds: the first two decode, every other
// one breaks a rule.
var markerSeeds = []string{
	`{"format":1,"id":"0123456789abcdef0123456789abcdef","op":"restore","started":"2026-12-10T20:00:00Z","files":{"accounts":"stage-3f09a1c2b4d6e8f0","product":"stage-9e8d7c6b5a493827"},"remove":[]}`,
	`{"format":1,"id":"0123456789abcdef0123456789abcdef","op":"reset","started":"2026-12-10T20:00:00.123456789Z","files":{"accounts":"stage-abcdefabcdefabcd"},"remove":["product"]}`,
	`{"format":1,"id":"0123456789abcdef0123456789abcdef","op":"restore","started":"2026-12-10T20:00:00Z","files":{"accounts":"../product.db"},"remove":[]}`,
	`{"format":1,"id":"0123456789abcdef0123456789abcdef","op":"restore","started":"2026-12-10T20:00:00Z","files":{"accounts":"plain-3f09a1c2b4d6e8f0"},"remove":[]}`,
	`{"format":1,"id":"0123456789abcdef0123456789abcdef","op":"restore","started":"2026-12-10T20:00:00Z","files":{"accounts":"stage-1"},"remove":[]}`,
	`{"format":1,"id":"0123456789abcdef0123456789abcdef","op":"reset","started":"2026-12-10T20:00:00Z","files":{"product":"stage-3f09a1c2b4d6e8f0"},"remove":["product"]}`,
	`{"format":1,"id":"0123456789abcdef0123456789abcdef","op":"restore","started":"2026-12-10T20:00:00Z","files":{"accounts":"stage-3f09a1c2b4d6e8f0","accounts":"stage-9e8d7c6b5a493827"},"remove":[]}`,
	`{"format":2,"id":"0123456789abcdef0123456789abcdef","op":"restore","started":"2026-12-10T20:00:00Z","files":{},"remove":[]}`,
	`{"format":1,"id":"0123456789ABCDEF0123456789ABCDEF","op":"restore","started":"2026-12-10T20:00:00Z","files":{},"remove":[]}`,
	`{"format":1,"id":"0123456789abcdef0123456789abcdef","op":"check-archive","started":"2026-12-10T20:00:00Z","files":{},"remove":[]}`,
	`{"format":1,"id":"0123456789abcdef0123456789abcdef","op":"restore","started":"2026-12-10T20:00:00Z","files":{"data":"stage-3f09a1c2b4d6e8f0"},"remove":[]}`,
	`{"format":1,"id":"0123456789abcdef0123456789abcdef","op":"restore","started":"2026-12-10T20:00:00Z","files":{},"remove":[],"kept":true}`,
	`{"format":1} {"format":1}`,
	`null`,
	``,
	`{"format":1,"id":"` + strings.Repeat("a", 5000) + `"}`,
}

func TestDecodeMarkerSeeds(t *testing.T) {
	for i, seed := range markerSeeds {
		_, err := decodeMarker([]byte(seed))
		switch {
		case i < 2 && err != nil:
			t.Errorf("seed %d: %v, want it decoded", i, err)
		case i >= 2 && !errors.Is(err, ErrDamaged):
			t.Errorf("seed %d: %v, want ErrDamaged", i, err)
		}
	}
}

func FuzzMarker(f *testing.F) {
	for _, seed := range markerSeeds {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := decodeMarker(b)
		if err != nil {
			if !errors.Is(err, ErrDamaged) {
				t.Fatalf("refusal %v does not match ErrDamaged", err)
			}
			return
		}
		if m.Format != 1 || !idForm.MatchString(m.ID) || (m.Op != OpRestore && m.Op != OpReset) || m.Started.IsZero() {
			t.Fatalf("decoded %+v: format, id, op or started out of its rule", m)
		}
		for part, name := range m.Files {
			if !slices.Contains(Parts(), part) {
				t.Fatalf("decoded a file of part %q", part)
			}
			if !stageForm.MatchString(name) {
				t.Fatalf("decoded %s's file %q, not WorkFile(\"stage\")'s form", part, name)
			}
		}
		for i, part := range m.Remove {
			if !slices.Contains(Parts(), part) || slices.Contains(m.Remove[:i], part) {
				t.Fatalf("decoded remove %v: an unknown or repeated part", m.Remove)
			}
			if _, both := m.Files[part]; both {
				t.Fatalf("decoded remove %v naming a part files names", m.Remove)
			}
		}
	})
}
