package bolttable

import (
	"os"
	"testing"
)

// HoldDataLock holds the data file's shared lock, as a Look does.
func HoldDataLock(t *testing.T, path string) (release func()) {
	t.Helper()
	f, err := os.Open(path)
	if err == nil {
		err = lockData(f, false)
	}
	if err != nil {
		t.Fatal(err)
	}
	return func() { _ = f.Close() }
}
