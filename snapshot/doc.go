// Package snapshot exports an app's parts (its settings file, its product
// file and its accounts file, each one whole bolttable file) as one tar
// archive whose manifest is MACed under the app's key, and imports them by
// replacing each chosen file whole: staged beside the live file, checked,
// committed by one marker, swapped through the file's bolttable.Live, and
// kept for one revert. A crash at any step leaves a state Recover finishes
// or discards at the next start; one it can do neither with starts the app
// blocked until Resolve.
package snapshot
