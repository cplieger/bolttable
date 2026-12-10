// Package storecmd is an app's store command, which the app's main mounts:
// each command is a thin call of one snapshot engine method, run with the
// app stopped under OpenOffline's leases.
//
// Status: the commands (restore, reset, check, check-archive, repair,
// rotate-key and export) are not yet built.
package storecmd

import "github.com/cplieger/bolttable/v2/snapshot"

// Config is what the commands run on.
type Config struct {
	// Offline is the engine's configuration.
	Offline snapshot.OfflineConfig
}
