package bolttabletest

import "time"

// SetCrashWait sets how long Crash waits for the calls in flight and
// returns the restore of the shipped wait.
func SetCrashWait(d time.Duration) (restore func()) {
	old := crashWait
	crashWait = d
	return func() { crashWait = old }
}
