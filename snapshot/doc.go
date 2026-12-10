// Package snapshot is the store half of an app's two store files, accounts
// and product: the offline engine storecmd runs with the app stopped
// (OpenOffline), which takes both parts' leases and the key file and
// finishes or abandons an interrupted install by its marker.
//
// Status: the exports, restores, resets, checks and the running app's half
// are not yet built.
package snapshot
