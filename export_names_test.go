package bolttable

// Goexit is a PanicError's Value after runtime.Goexit.
var Goexit = goexit{}

// Seal ends s's declarations, as an open does.
func (s *Schema) Seal() error { return s.seal() }

// The names the tests know that are not part of the API.
var (
	ErrTxDone            = errTxDone
	ErrReentrant         = errReentrant
	ErrEmptyKey          = errEmptyKey
	ErrInternal          = errInternal
	ErrCloseFailed       = errCloseFailed
	ErrSequenceExhausted = errSequenceExhausted
	ErrCounterRange      = errCounterRange
	ErrReadFault         = errReadFault
	ErrFileRefused       = errFileRefused
)

const (
	CorruptRowValue      = corruptRowValue
	CorruptRowKey        = corruptRowKey
	CorruptIndexEntry    = corruptIndexEntry
	CorruptIndexRowKey   = corruptIndexRowKey
	CorruptIndexDangling = corruptIndexDangling
	CorruptIndexStale    = corruptIndexStale
	CorruptTotal         = corruptTotal
	CorruptMissing       = corruptMissing
	CorruptManifest      = corruptManifest
	CallbackIndex        = callbackIndex
	CallbackCounter      = callbackCounter
	CallbackPrefix       = callbackPrefix
	FileLock             = fileLock
	FilePrivateDir       = filePrivateDir
	FileData             = fileData
	FileSync             = fileSync
	FileCleanup          = fileCleanup
)
