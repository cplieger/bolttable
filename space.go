package bolttable

import (
	"fmt"
	"os"
)

// Space is the data file's size, the bytes its pages hold and the bytes
// the engine can reuse, as one transaction sees them. InUseBytes +
// FreeBytes is the transaction's high-water mark, at most FileBytes; the
// rest is the tail the engine grows the file by ahead of use. A write
// measures the file as its snapshot found it, its own puts not counted
// until it commits; a read's counts can come from commits made after it
// began, clamped to its mark.
type Space struct {
	FileBytes    int64 // the data file's size, from Fstat of the open's locked descriptor
	InUseBytes   int64 // the transaction's high-water mark, less FreeBytes
	FreeBytes    int64 // free and pending pages times PageSize, at most the high-water mark
	PendingBytes int64 // the part of FreeBytes not yet reusable (pages a read still open may see, and the newest commit's), at most FreeBytes
	PageSize     int   // the open's page size
}

// dataFile is the data file an open locked, which Space measures and
// DiskFree reads the directory of.
type dataFile struct {
	f        *os.File
	path     string
	pageSize int // the page check's, or newPageSize for a new file: bbolt v1.5.1's Info() (db.go) loads mapped page zero outside any guard
}

// Space measures the data file in r's transaction: the size of the
// descriptor the open locked, the high-water mark of r's own meta page,
// and the engine's free and pending page counts as the open or the last
// write transaction to close, committed or rolled back, set them.
// FreeBytes less PendingBytes is the space reusable as sampled. It begins
// no transaction, takes no lock the writer holds and waits for nothing,
// so a write may call it on itself. After its transaction it answers
// ErrTxDone.
func (r *ReadTx) Space() (Space, error) {
	if !r.state.enter() {
		return Space{}, ErrTxDone
	}
	defer r.state.exit()
	fi, err := r.data.f.Stat()
	if err != nil {
		return Space{}, fmt.Errorf("bolttable: measure the data file: %w", free(err))
	}
	// DB.Stats copies under the engine's statistics mutex alone, which a
	// closing transaction holds only to store its counts.
	st := r.tx.DB().Stats()
	ps := int64(r.data.pageSize)
	mark := r.tx.Size()
	free := min(int64(st.FreePageN+st.PendingPageN)*ps, mark)
	return Space{
		FileBytes:    fi.Size(),
		InUseBytes:   mark - free,
		FreeBytes:    free,
		PendingBytes: min(int64(st.PendingPageN)*ps, free),
		PageSize:     r.data.pageSize,
	}, nil
}

// Space is tx.Read().Space(): the write's measure of the file it is
// writing, which ceiling's Grow reads inside the write it guards.
func (tx *Tx) Space() (Space, error) { return tx.read.Space() }
