package bolttable

// TxMark answers r's high-water mark, the engine's Tx.Size.
func TxMark(r *ReadTx) int64 { return r.tx.Size() }
