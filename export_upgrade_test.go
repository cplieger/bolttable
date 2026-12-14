package bolttable

import "go.etcd.io/bbolt"

// MoveBucket runs the commit point's move of name from the bucket at path
// from to the bucket at path to, both paths under the library bucket.
func MoveBucket(tx *bbolt.Tx, from, to [][]byte, name []byte) error {
	at := func(path [][]byte) *bbolt.Bucket {
		b := tx.Bucket(libraryBucket)
		for _, n := range path {
			b = b.Bucket(n)
		}
		return b
	}
	return moveBucket(at(from), at(to), name)
}

// SetCommitPointStatsHook makes f see the engine statistics of each
// commit point that commits, until restore.
func SetCommitPointStatsHook(f func(bbolt.TxStats)) (restore func()) {
	commitPointStatsHook = f
	return func() { commitPointStatsHook = nil }
}

// SetUpgradeCopyHook makes f run with the path of each open's copy just
// before it is published, until restore.
func SetUpgradeCopyHook(f func(name string)) (restore func()) {
	upgradeCopyHook = f
	return func() { upgradeCopyHook = nil }
}
