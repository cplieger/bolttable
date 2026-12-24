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
			err:   &bolttable.SpaceError{Op: "upgrade", Need: 16 << 20, Free: 4096},
			match: bolttable.ErrNoSpace, outcome: refused,
			parts: []string{"upgrade", "16777216", "4096"},
		},
		typedRow{
			name: "SpaceError of a write",
			err: &bolttable.SpaceError{
				Op: "upgrade", Need: 2 << 20, Free: 0,
				Err: &fs.PathError{Op: "write", Path: "/secret-path/copy", Err: syscall.ENOSPC},
			},
			match: bolttable.ErrNoSpace, outcome: refused,
			parts:  []string{"upgrade", "2097152", "free 0"},
			absent: []string{"secret-path"},
		},
	)
}
