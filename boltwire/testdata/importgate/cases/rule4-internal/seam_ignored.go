//go:build ignore

// Go refuses this import in a build, so a file ordinary builds leave out
// carries it, and only the rules' read of every source file sees it.
package boltwire

import _ "github.com/cplieger/bolttable/v2/internal/seam"
