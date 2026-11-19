package changefeed

import "slices"

// Bump announces that parts of an unlogged source changed: every view
// holding one of them moves its revision of the source by one, once per
// call, with no timer and no merge, and the reader re-reads the part's own
// row. A source that is not an unlogged source of the feed, or a part it
// does not declare, refuses the whole call, logged at ERROR.
func (f *Feed) Bump(source string, parts ...string) {
	s := f.byName[source]
	if s == nil || s.spec.logged {
		f.logger.Error("changefeed: Bump for a source that is not an unlogged source of the feed", "source", source)
		return
	}
	var touched uint64
	for _, p := range parts {
		i := slices.Index(s.names, p)
		if i < 0 {
			f.logger.Error("changefeed: Bump of a part its source does not declare", "source", source, "part", p)
			return
		}
		touched |= 1 << (s.first + i)
	}
	f.announce(s, touched, 0)
}
