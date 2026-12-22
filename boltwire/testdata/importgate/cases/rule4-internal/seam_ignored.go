//go:build ignore

// Go refuses this import in a build, so it sits in a file ordinary builds
// leave out, which the rules' read of every source file still reads.
package boltwire

import _ "github.com/cplieger/bolttable/v2/internal/seam"
