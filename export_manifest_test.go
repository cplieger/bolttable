package bolttable

// Omitted entries in generations encode as generation zero.
func EncodeManifest(s *Schema, id string, generations map[string]uint64) []byte {
	for _, ns := range s.namespaces {
		if ns.id == id {
			b, _ := s.manifestOf(ns, generations).encode()
			return b
		}
	}
	panic("no namespace " + id)
}

// ReencodeManifest requires the stored namespace ID to match key.
func ReencodeManifest(key string, b []byte) ([]byte, error) {
	m, err := decodeManifest(nil, key, b)
	if err != nil {
		return nil, err
	}
	out, _ := m.encode()
	return out, nil
}

var CheckLayout = checkLayout

// ServedLayout is a snapshot of the layout before test overrides.
var ServedLayout = servedLayout
