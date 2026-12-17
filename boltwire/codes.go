package boltwire

import (
	"errors"
	"net/http"
	"reflect"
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

	codeUpgradePending errcode.Code = "upgrade_pending"
)

// CodeSpecs answers a fresh map of every code Owner answers that
// httpwire's built-ins do not give, plus store_unavailable, which it
// restates whole with StoreUnavailable as its detail. The app passes it
// once, through Adapter.
func CodeSpecs() map[errcode.Code]httpwire.Spec {
	// Each class code is a NoEffect 503: an attempt that met a classed
	// sentinel other than ErrCommitUnknown committed nothing.
	unserved := func(remediation string) httpwire.Spec {
		return httpwire.Spec{Status: http.StatusServiceUnavailable, NoEffect: true, Remediation: remediation}
	}
	return map[errcode.Code]httpwire.Spec{
		classCode(bolttable.ClassNewer):          unserved("A newer version of the app wrote the data file. Run that version, or restore a copy this version wrote."),
		classCode(bolttable.ClassUpgradeBlocked): unserved("The data file needs an upgrade step or a fix this version cannot apply. Check the server's log, then run a version that can."),
		classCode(bolttable.ClassDamaged):        unserved("The data file is damaged. Restore it from a backup, then retry."),
		classCode(bolttable.ClassFormat):         unserved("The data file is not one this version reads. Restore a copy this version wrote, then retry."),
		classCode(bolttable.ClassUnwritable):     unserved("The data file cannot be written. Check the server's log and fix the cause it names, such as disk space or the file's owner or mode, then retry; if writes stay refused, restart the server."),
		classCode(bolttable.ClassUnreadable):     unserved("The data file cannot be read. Check the server's log, then retry."),
		codeCallback:                             {Status: http.StatusInternalServerError, Remediation: "The request may have run: check its result before sending it again; if it fails again, report its request id."},
		codeConflict:                             {Status: http.StatusConflict, NoEffect: true, Remediation: "Another record already holds a value this one must keep unique. Change it, then resend."},
		codeExists:                               {Status: http.StatusConflict, NoEffect: true, Remediation: "The record already exists. Read it, or resend under another key."},
		codeLocked:                               {Status: http.StatusServiceUnavailable, NoEffect: true, Remediation: "Another holder has the data file or its lease. Wait for it to finish, then retry."},
		codeNoSpace:                              {Status: http.StatusInsufficientStorage, NoEffect: true, Remediation: "The data file's disk has too little free space for this request. Free space on it, then retry."},
		codeUpgradePending:                       {Status: http.StatusServiceUnavailable, NoEffect: true, Remediation: "The data file has an upgrade this server has not applied. Ask the server's operator to apply it, then retry."},
		httpwire.CodeStoreUnavailable: {
			Status: http.StatusServiceUnavailable, NoEffect: true, RetryAfter: 5 * time.Second,
			Remediation: "Wait for the server's data store to open, then retry.",
			Detail:      reflect.TypeFor[StoreUnavailable](),
		},
	}
}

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
		d.Store, d.Outage = ce.Store, ce.Class
	}
	return &httpwire.Error{Code: httpwire.CodeStoreUnavailable, Detail: d}
}
