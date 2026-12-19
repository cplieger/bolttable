package bolttable

import (
	"os"

	"github.com/cplieger/go/filesafe"
)

// GrantOf is health's data_reach_wide grant an open reports for reach.
func GrantOf(reach *filesafe.Reach) string { return grantOf(reach) }

// SetEnforceMode replaces the owner-only mode call of a new data file and
// a new install mark with f, until restore.
func SetEnforceMode(f func(*os.File, os.FileMode) (os.FileMode, error)) (restore func()) {
	prev := enforceMode
	enforceMode = f
	return func() { enforceMode = prev }
}
