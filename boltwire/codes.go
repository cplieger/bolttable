package boltwire

import (
	"errors"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/errcode"
	"github.com/cplieger/go/httpwire"
)

// The codes Owner answers that httpwire does not give.
const (
	codeCallback errcode.Code = "callback"
	codeConflict errcode.Code = "conflict"
	codeExists   errcode.Code = "exists"
	codeLocked   errcode.Code = "locked"
	codeNoSpace  errcode.Code = "no_space"
)

// classCode is the code of an outage class: the class's own string.
func classCode(c bolttable.Class) errcode.Code { return errcode.Code(c) }

// StoreUnavailable is store_unavailable's detail: which store a closed
// handle belongs to and why it does not serve. It holds no path or error
// text.
type StoreUnavailable struct {
	// Store is the open's Options.Name; empty for a ReadDB.
	Store string `json:"store"`
	// Outage is the closing failure's class, ClassUnreadable when it has
	// none; never empty.
	Outage bolttable.Class `json:"outage"`
}

// storeUnavailable answers an error matching ErrClosed with its
// StoreUnavailable detail, read from the *ClosedError it holds.
func storeUnavailable(err error, _ time.Time) *httpwire.Error {
	d := StoreUnavailable{Outage: bolttable.ClassUnreadable}
	if ce, ok := errors.AsType[*bolttable.ClosedError](err); ok {
		d.Store = ce.Store
		if ce.Class != "" {
			d.Outage = ce.Class
		}
	}
	return &httpwire.Error{Code: httpwire.CodeStoreUnavailable, Detail: d}
}
