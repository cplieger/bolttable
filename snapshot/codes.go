package snapshot

import "errors"

// ErrDamaged reports a part that is quarantined, or offline a staged file,
// a copy, the install marker or a current file a trust reset needs that
// fails its check (code snapshot_damaged, exit 4).
var ErrDamaged = errors.New("snapshot: damaged")
