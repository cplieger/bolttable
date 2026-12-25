package snapshot

import "errors"

// Part names one of an app's two store files.
type Part string

// The two parts, in part order.
const (
	PartAccounts Part = "accounts" // access/store's file
	PartProduct  Part = "product"  // the product file, settingstore's document inside it
)

// Parts lists the two parts in part order: accounts, then product. Every
// walk over parts runs in it: the archive's entries, OpenOffline's
// leases, an install's copies, marker copies and renames, store check.
func Parts() []Part { return []Part{PartAccounts, PartProduct} }

// ErrUnknownPart reports a Part that is neither of the two.
var ErrUnknownPart = errors.New("snapshot: unknown part")
