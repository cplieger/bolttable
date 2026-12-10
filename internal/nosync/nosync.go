// Package nosync holds the switch that turns off the syncs of every engine
// open the core makes. The core assigns Set when it is initialised; only
// internal/crashload's red mode calls it.
package nosync

// Set is assigned by the core: while on is true, every engine open has
// bbolt's NoSync on, so the crash suite must find a lost acknowledged
// commit.
var Set func(on bool)
