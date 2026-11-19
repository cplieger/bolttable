//go:build !(linux || darwin || dragonfly || freebsd || netbsd || openbsd)

package bolttable

import "os"

func unlockBolt(*os.File) {}
