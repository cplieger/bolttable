//go:build !linux && !darwin

package snapshot

import "errors"

// statfsFree is not read on this platform, where recovery.status omits the
// free bytes.
func statfsFree(string) (uint64, error) { return 0, errors.ErrUnsupported }
