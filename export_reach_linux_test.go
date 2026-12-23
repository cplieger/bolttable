package bolttable

import (
	"os"

	"github.com/cplieger/go/filesafe"
)

func GrantOf(reach *filesafe.Reach) string { return grantOf(reach) }

func SetReachOf(f func(*os.File) (*filesafe.Reach, error)) (restore func()) {
	prev := reachOf
	reachOf = f
	return func() { reachOf = prev }
}

func SetLeaseReach(f func(*filesafe.Lease) (*filesafe.Reach, error)) (restore func()) {
	prev := leaseReachOf
	leaseReachOf = f
	return func() { leaseReachOf = prev }
}

// SetEnforceMode replaces the owner-only mode call of a new data file and
// a new install mark with f, until restore.
func SetEnforceMode(f func(*os.File, os.FileMode) (os.FileMode, error)) (restore func()) {
	prev := enforceMode
	enforceMode = f
	return func() { enforceMode = prev }
}
