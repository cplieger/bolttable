// Package sealedfree projects an error of sealed, the key file library,
// onto what the store packages may answer, as internal/pathfree does,
// keeping sealed's sentinels.
package sealedfree

import (
	"github.com/cplieger/bolttable/v2/internal/pathfree"
	"github.com/cplieger/go/sealed/v2"
)

// Free is err projected by pathfree.Free with sealed's sentinels kept:
// the answer names no path, and errors.Is still matches each errno,
// sealed sentinel and sentinel pathfree keeps that err matched.
func Free(err error) error { return pathfree.Free(err, sentinels, nil) }

var sentinels = []error{
	sealed.ErrNoKey, sealed.ErrInvalid, sealed.ErrExpired, sealed.ErrTooLarge,
	sealed.ErrShortTTL, sealed.ErrLongTTL, sealed.ErrKeyExists, sealed.ErrKeyFileChanged,
	sealed.ErrNotDurable, sealed.ErrKeyFileInUse, sealed.ErrKeyFileFormat,
	sealed.ErrUnsafeKeyFile, sealed.ErrCopyMismatch, sealed.ErrMisuse, sealed.ErrUnopenable,
	sealed.ErrRotationUnknown, sealed.ErrRetireUnfinished, sealed.ErrResealIncomplete,
	sealed.ErrNoRotation, sealed.ErrRotationIncomplete, sealed.ErrRetireWait,
	sealed.ErrValuesPending,
}
