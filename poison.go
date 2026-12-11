package bolttable

// red stub: replaced by the implementation commit.

var (
	refusalCheck     bool
	cursorHook       func()
	bucketWriteFault writeFault
)

type writeFault struct {
	err error
	n   int
}

// Err returns the transaction's fault.
func (tx *Tx) Err() error { return nil }

func (tx *Tx) mutate(do func() error) error { return do() }

func refused(err error) error { return err }
