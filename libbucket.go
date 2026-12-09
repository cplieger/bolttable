package bolttable

import (
	"encoding/binary"
	"fmt"
	"strconv"
)

// servedLayout is the one value of the file-wide layout marker this build
// writes and serves; a tag that adds file-wide state no manifest guards
// serves a higher one.
const servedLayout uint32 = 2

// LayoutError is every open's answer for a file whose layout key is above
// the layout this build serves. errors.Is(err, ErrNewerBuild) holds; class
// newer.
type LayoutError struct {
	Stored uint32 // the file's layout
	Served uint32 // the highest layout this build serves
}

// Error names both layouts.
func (e *LayoutError) Error() string {
	return ErrNewerBuild.Error() + ": file layout " + strconv.FormatUint(uint64(e.Stored), 10) +
		", this build serves " + strconv.FormatUint(uint64(e.Served), 10)
}

// Is reports whether target is ErrNewerBuild.
func (*LayoutError) Is(target error) bool { return target == ErrNewerBuild }

// checkLayout judges the layout record an open read, ok false when the
// key is absent: ErrFormat for none or one below the build's, a
// *LayoutError above it, CorruptRecord for a value not 4 bytes wide.
func checkLayout(value []byte, ok bool) error {
	if !ok {
		return fmt.Errorf("%w: no layout record", ErrFormat)
	}
	if len(value) != 4 {
		return &CorruptError{Namespace: "bolttable", What: CorruptRecord}
	}
	switch stored := binary.BigEndian.Uint32(value); {
	case stored < servedLayout:
		return fmt.Errorf("%w: layout %d is earlier than this build's %d", ErrFormat, stored, servedLayout)
	case stored > servedLayout:
		return &LayoutError{Stored: stored, Served: servedLayout}
	}
	return nil
}
