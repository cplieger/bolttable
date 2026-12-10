package bolttable

import (
	"errors"
	"log/slog"
	"os"

	"github.com/cplieger/go/filesafe"
)

// errNotDurable is a directory sync filesafe answered with no error and
// Durable false: it confirmed nothing, so it fails as a sync.
var errNotDurable = errors.New("the directory sync confirmed nothing")

// syncDir makes name's entries inside root durable, the module's one
// directory sync and the package's sync test seam. A failure is a
// *FileError with FileSync naming the directory.
var syncDir = func(root *os.Root, name string, l *slog.Logger) error {
	res, err := filesafe.SyncDirInRoot(root, name, filesafe.WithLogger(l))
	return syncAnswer(joinRoot(root, name), res.Durable, err)
}

// syncAnswer is the verdict on filesafe's answer for the directory dir.
func syncAnswer(dir string, durable bool, err error) error {
	if err == nil && !durable {
		err = errNotDurable
	}
	if err != nil {
		return &FileError{Path: dir, Check: FileSync, Err: err}
	}
	return nil
}
