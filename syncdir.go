package bolttable

import (
	"errors"
	"log/slog"
	"os"
	"sync/atomic"

	"github.com/cplieger/bolttable/v2/internal/seam"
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

// skipPublicationSyncs is the crash suite's red control, set only through
// internal/seam.
var skipPublicationSyncs atomic.Bool

func init() { seam.SetPublishFault = skipPublicationSyncs.Store }

// publicationSync syncs root's own entries for a publication: a new name,
// a replaced name or the private directory's creation. The red control
// skips it.
func publicationSync(root *os.Root, l *slog.Logger) error {
	if skipPublicationSyncs.Load() {
		return nil
	}
	return syncDir(root, ".", l)
}
