package bolttable_test

import (
	"io/fs"
	"syscall"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	typedErrors = append(typedErrors,
		typedRow{
			name:  "SpaceError of a check",
			err:   &bolttable.SpaceError{Op: "install", Dir: "/secret-dir/.x.db.bolttable/work", Need: 16 << 20, Free: 4096},
			match: bolttable.ErrNoSpace, outcome: refused,
			parts:  []string{"install", "16777216", "4096"},
			absent: []string{"secret-dir"},
		},
		typedRow{
			name: "SpaceError of a write",
			err: &bolttable.SpaceError{
				Op: "install", Dir: "/secret-dir/work", Need: 2 << 20, Free: 0,
				Err: &fs.PathError{Op: "write", Path: "/secret-path/copy", Err: syscall.ENOSPC},
			},
			match: bolttable.ErrNoSpace, outcome: refused,
			parts:  []string{"install", "2097152", "free 0"},
			absent: []string{"secret-dir", "secret-path"},
		},
	)
}
