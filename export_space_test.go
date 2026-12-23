package bolttable

// Read the snapshot's high-water mark in bytes to check Space directly.
func TxMark(r *ReadTx) int64 { return r.tx.Size() }
