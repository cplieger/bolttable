// Go refuses this import in a linux build, so a file no linux build selects
// carries it, and only the rules' read of every source file sees it.
package boltwire

import _ "github.com/cplieger/bolttable/v2/internal/seam"
