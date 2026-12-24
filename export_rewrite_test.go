package bolttable

// SetHollowAt makes a store with n empty bytes, most of it, one to shrink.
func SetHollowAt(n int64) (restore func()) {
	was := hollowAt
	hollowAt = n
	return func() { hollowAt = was }
}
