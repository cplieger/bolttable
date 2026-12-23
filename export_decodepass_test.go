package bolttable

import (
	"reflect"

	"go.etcd.io/bbolt"
)

// FileFingerprint answers b's keyed fingerprint under the fingerprint key
// tx's file holds.
func FileFingerprint(tx *bbolt.Tx, b []byte) string {
	var k fingerprintKey
	copy(k[:], tx.Bucket(libraryBucket).Get(fpKeyName))
	return k.of(b)
}

func FingerprintUnder(key [32]byte, b []byte) string {
	k := fingerprintKey(key)
	return k.of(b)
}

// SetPassRowHook installs f for each row read by the decode pass and
// returns a function that restores the previous hook.
func SetPassRowHook(f func()) (restore func()) {
	was := passRowHook
	passRowHook = f
	return func() { passRowHook = was }
}

// DecodePassRow runs the decode pass's round trip over one row b of a
// table whose stored and declared value type is V, names keyed under the
// zero fingerprint key, and answers each finding's declaration, and
// whether b is damage the pass skips.
func DecodePassRow[V any](b []byte) (findings []string, damaged bool) {
	w, _ := walkJSON(reflect.TypeFor[V]())
	codec := JSON[V](JSONOptions{})
	p := newPassTable(w.members, w.built())
	p.decode = func(b []byte) (any, error) {
		v := new(V)
		return v, codec.Decode(b, v)
	}
	p.encode = func(v any) ([]byte, error) { return codec.Append(nil, v.(*V)) }
	var k fingerprintKey
	p.fp = k.of
	members, damaged := roundTripRow(p, b)
	for i := range members {
		findings = append(findings, memberText(keyedPath(members[i].name, k.of), members[i].revision, p.built, k.of))
	}
	return findings, damaged
}

// PassFingerprint answers name's fingerprint under DecodePassRow's key.
func PassFingerprint(name string) string {
	var k fingerprintKey
	return k.of([]byte(name))
}

// Accept d1 through newest, write newest, and set d1's superseded flag.
// Each restore call reinstates the same saved settings.
func SetDescriptorFormats(newest byte, superseded bool) (restore func()) {
	known, was := knownFormats, newestFormat
	knownFormats = map[byte]bool{}
	for f := descriptorD1; f <= newest; f++ {
		knownFormats[f] = false
	}
	knownFormats[descriptorD1] = superseded
	newestFormat = newest
	return func() { knownFormats, newestFormat = known, was }
}

// DescriptorFormatOf returns table's format byte from the manifest at
// key, or zero if the table is absent. It panics on a decoding error.
func DescriptorFormatOf(key string, b []byte, table string) byte {
	m, err := decodeManifest(nil, key, b)
	if err != nil {
		panic(err)
	}
	for _, e := range m.tables {
		if e.id == table {
			return e.descFormat
		}
	}
	return 0
}

// DescriptorBytesOf returns table's descriptor bytes from the manifest
// at key, or nil if the table is absent. It panics on a decoding error.
func DescriptorBytesOf(key string, b []byte, table string) []byte {
	m, err := decodeManifest(nil, key, b)
	if err != nil {
		panic(err)
	}
	for _, e := range m.tables {
		if e.id == table {
			return e.desc
		}
	}
	return nil
}
