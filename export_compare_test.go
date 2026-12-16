package bolttable

// AddSection answers the manifest b stored under key with a feature
// section name added, holding one entry per scope.
func AddSection(key string, b []byte, name string, scopes ...string) []byte {
	m, err := decodeManifest(nil, key, b)
	if err != nil {
		panic(err)
	}
	entries := make([]scopedEntry, 0, len(scopes))
	for _, s := range scopes {
		entries = append(entries, scopedEntry{scope: s, body: []byte("x")})
	}
	m.others = append(m.others, section{name: name, body: appendEntries(nil, entries)})
	out, _ := m.encode()
	return out
}

// SetDescriptorFormat answers the manifest b stored under key with table's
// descriptor format byte set to format.
func SetDescriptorFormat(key string, b []byte, table string, format byte) []byte {
	m, err := decodeManifest(nil, key, b)
	if err != nil {
		panic(err)
	}
	for i := range m.tables {
		if m.tables[i].id == table {
			m.tables[i].descFormat = format
		}
	}
	out, _ := m.encode()
	return out
}

// SetDescriptorBytes answers the manifest b stored under key with table's
// descriptor bytes replaced by desc.
func SetDescriptorBytes(key string, b []byte, table string, desc []byte) []byte {
	m, err := decodeManifest(nil, key, b)
	if err != nil {
		panic(err)
	}
	for i := range m.tables {
		if m.tables[i].id == table {
			m.tables[i].desc = desc
		}
	}
	out, _ := m.encode()
	return out
}
