package bolttable

import (
	"errors"
	"log/slog"
	"sync/atomic"

	"github.com/cplieger/bolttable/v2/internal/seam"
	"github.com/cplieger/go/filesafe"
)

var errNotDurable = errors.New("the directory sync confirmed nothing")

// syncDir is replaceable so tests can inject directory sync failures.
var syncDir = func(dir dirRoot, l *slog.Logger) error {
	res, err := filesafe.SyncDirInRoot(dir.Root, ".", filesafe.WithLogger(l))
	return syncAnswer(dir.rel, res.Durable, err)
}

// Require Durable because filesafe v1.3.0-dev.16 can return a nil error
// for an unsupported sync.
// https://github.com/cplieger/go/blob/filesafe/v1.3.0-dev.16/filesafe/syncdir_windows.go
func syncAnswer(rel string, durable bool, err error) error {
	if err == nil && !durable {
		err = errNotDurable
	}
	if err != nil {
		return fileError(FileSync, rel, err)
	}
	return nil
}

// skipPublicationSyncs lets crash tests simulate publication without
// a directory sync.
var skipPublicationSyncs atomic.Bool

func init() { seam.SetPublishFault = skipPublicationSyncs.Store }

// Sync after link or rename because file sync alone can leave the name
// vulnerable to power loss (fsync(2)).
// skipPublicationSyncs exercises that case.
func publicationSync(dir dirRoot, l *slog.Logger) error {
	if skipPublicationSyncs.Load() {
		return nil
	}
	return syncDir(dir, l)
}
