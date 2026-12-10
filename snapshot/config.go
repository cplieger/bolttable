package snapshot

// Record is the published-export record's two tables in the accounts
// part: the exports this installation published, keyed by base name, and
// the no-executor loop's last attempt. Only snapshot reads or writes them.
type Record struct{}
