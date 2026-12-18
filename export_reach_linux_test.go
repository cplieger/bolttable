package bolttable

import "os"

// SetEnforceMode replaces the owner-only mode call of a new data file and
// a new install mark with f, until restore.
func SetEnforceMode(f func(*os.File, os.FileMode) (os.FileMode, error)) (restore func()) {
	prev := enforceMode
	enforceMode = f
	return func() { enforceMode = prev }
}
