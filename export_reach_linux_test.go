package bolttable

import (
	"os"

	"github.com/cplieger/go/filesafe"
)

// GrantOf is health's data_reach_wide grant an open reports for reach.
func GrantOf(reach *filesafe.Reach) string { return grantOf(reach) }

// SetReachOf replaces the reach probe of an opened file with f, until
// restore.
func SetReachOf(f func(*os.File) (*filesafe.Reach, error)) (restore func()) {
	prev := reachOf
	reachOf = f
	return func() { reachOf = prev }
}

// SetLeaseReach replaces the reach probe of a held lease with f, until
// restore.
func SetLeaseReach(f func(*filesafe.Lease) (*filesafe.Reach, error)) (restore func()) {
	prev := leaseReachOf
	leaseReachOf = f
	return func() { leaseReachOf = prev }
}

// EnforceMode answers the owner-only mode call SetEnforceMode replaces.
func EnforceMode() func(*os.File, os.FileMode) (os.FileMode, error) { return enforceMode }

// SetEnforceMode replaces the owner-only mode call of a new data file and
// a new install mark with f, until restore.
func SetEnforceMode(f func(*os.File, os.FileMode) (os.FileMode, error)) (restore func()) {
	prev := enforceMode
	enforceMode = f
	return func() { enforceMode = prev }
}
