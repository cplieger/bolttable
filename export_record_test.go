package bolttable

// SealRecord is value as the table of ID table stores it at key.
func SealRecord(table string, key, value []byte) []byte {
	return (&tableDef{id: table}).seal(key, value)
}

// UnsealRecord is SealRecord's inverse.
func UnsealRecord(table string, key, stored []byte) ([]byte, error) {
	return (&tableDef{id: table}).unseal(key, stored)
}
