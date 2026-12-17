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

// AddCascadeVariant answers the manifest b stored under key with a copy
// of its first cascade added under owner kind owner and, when backed is
// set, backed by the child's index by_n at revision a.
func AddCascadeVariant(key string, b []byte, owner byte, backed bool) []byte {
	m, err := decodeManifest(nil, key, b)
	if err != nil {
		panic(err)
	}
	r := byteReader{b: m.cascades[0]}
	name, parent, child := r.str(), r.str(), r.str()
	backing := r.bytes()
	r.byte1()
	revision := r.str()
	if backed {
		backing = appendString(appendString(appendString(nil, child), "by_n"), "a")
	}
	id := appendString(appendString(appendString(nil, name), parent), child)
	id = appendString(append(appendBytes(id, backing), owner), revision)
	m.cascades = unionRecords(m.cascades, [][]byte{id})
	out, _ := m.encode()
	return out
}
