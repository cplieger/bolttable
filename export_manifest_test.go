package bolttable

// EncodeManifest answers the manifest s stores for namespace id, each
// table at the generation generations names (zero when absent).
func EncodeManifest(s *Schema, id string, generations map[string]uint64) []byte {
	for _, ns := range s.namespaces {
		if ns.id == id {
			b, _ := s.manifestOf(ns, generations).encode()
			return b
		}
	}
	panic("no namespace " + id)
}

// ReencodeManifest decodes a stored manifest under key and encodes what it
// read.
func ReencodeManifest(key string, b []byte) ([]byte, error) {
	m, err := decodeManifest(nil, key, b)
	if err != nil {
		return nil, err
	}
	out, _ := m.encode()
	return out, nil
}

// CheckLayout is the check every open makes of the layout value it read.
var CheckLayout = checkLayout

// ServedLayout is the layout this build serves.
var ServedLayout = servedLayout
