package bolttable

// The names the tests know that are not part of the API.
var (
	ErrTxDone            = errTxDone
	ErrReentrant         = errReentrant
	ErrEmptyKey          = errEmptyKey
	ErrCallback          = errCallback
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
	CorruptRecord        = corruptRecord
	CorruptMissing       = corruptMissing
	CorruptManifest      = corruptManifest
	CorruptDerived       = corruptDerived
	CorruptPage          = corruptPage
	CallbackIndex        = callbackIndex
	CallbackCounter      = callbackCounter
	CallbackEnded        = callbackEnded
	CallbackRestored     = callbackRestored
	CallbackPrefix       = callbackPrefix
	FileLock             = fileLock
	FilePrivateDir       = filePrivateDir
	FileData             = fileData
	FileCopy             = fileCopy
	FileSync             = fileSync
	FileCleanup          = fileCleanup
	FileReplace          = fileReplace
)
