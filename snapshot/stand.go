package snapshot

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/internal/wirestand"
)

// fieldError is one refused part of a request or of a staged file.
type fieldError = wirestand.FieldError

// quiet is how far a quiescer quiets.
type quiet = wirestand.Quiet

const (
	quietWrites = wirestand.QuietWrites
	quietAll    = wirestand.QuietAll
)

// keys MACs the manifest and verifies an archive's MAC under the app's key
// file. VerifyMAC answers current false for a MAC made under a previous key
// it still holds, and an error for an unknown key id, a differing tag or no
// key at all.
type keys interface {
	MAC(label string, msg []byte) (keyID string, tag []byte, err error)
	VerifyMAC(label string, msg []byte, keyID string, tag []byte) (current bool, err error)
}

// file is one part's live file and how a staged copy of it is checked.
type file struct {
	// live is the file's handle; nil in a process that opens nothing, where
	// a swap is a plain call of its rename.
	live   *bolttable.Live
	schema *bolttable.Schema
	// validate checks a staged file, answering warnings the person
	// confirms; an error refuses it. nil checks nothing. It and reset run
	// with the request's context, before the commit point, and may write
	// the staged file in their own transaction, which a refusal discards.
	validate func(ctx context.Context, db *bolttable.DB) ([]fieldError, error)
	// reset writes a reset's new file in place of validate; nil leaves the
	// empty file as the reset.
	reset func(ctx context.Context, db *bolttable.DB) error
	// inspect and resetPolicy are the part's open checks in a process with
	// no handle; with a handle, the handle's own are used and these stay
	// zero.
	inspect     func(*bolttable.ReadTx) error
	resetPolicy bolttable.ResetPolicy
	version     int
}

// The codes an operation refuses with.
const (
	codeBusy            = "snapshot_busy"
	codeKept            = "snapshot_kept"
	codeBlocked         = "snapshot_blocked"
	codeInvalid         = "snapshot_invalid"
	codeKeyMismatch     = "snapshot_key_mismatch"
	codeSchemaMismatch  = "snapshot_schema_mismatch"
	codePartMissing     = "snapshot_part_missing"
	codeConfirmRequired = "snapshot_confirm_required"
	codeUnfinished      = "snapshot_unfinished"
	codeNotKept         = "snapshot_not_kept"
	codeKeptMissing     = "snapshot_kept_missing"
)

// refusal is an operation's answer that changed nothing it was asked to,
// or, as snapshot_unfinished, one committed and not finished.
type refusal struct {
	// Detail holds the members a code names beside its fields: a kept
	// generation's time and parts, a blocked state, a failed step.
	Detail map[string]any
	Code   string
	Fields []fieldError
	// Retry is how long a client waits before trying again; 0 is not said.
	Retry time.Duration
}

func (r *refusal) Error() string {
	if len(r.Fields) == 0 {
		return "snapshot: " + r.Code
	}
	parts := make([]string, 0, len(r.Fields))
	for _, fe := range r.Fields {
		parts = append(parts, fe.Path+" "+fe.Code+" ("+fe.Message+")")
	}
	return "snapshot: " + r.Code + ": " + strings.Join(parts, ", ")
}

// ErrKeyMismatch is a part check's answer for a staged file made under
// another key file, such as an accounts file recording another key id. A
// validate or reset error wrapping it refuses as snapshot_key_mismatch,
// the code a manifest's MAC refuses with.
var ErrKeyMismatch = errors.New("snapshot: the file was made under another key file")

// fieldMissing is a field error's code for a part or file that is not
// there.
const fieldMissing = "missing"

// invalidRefusal is snapshot_invalid for the archive entry at path.
func invalidRefusal(path, why string) *refusal {
	return &refusal{Code: codeInvalid, Fields: []fieldError{{Path: path, Code: "invalid", Message: why}}}
}

// busyRetry is how long a client waits before retrying snapshot_busy.
const busyRetry = 5 * time.Second

// blockedRefusal is snapshot_blocked naming b's state alone: a refusal
// carries no server path, and a screen words the repair by the state.
func (s *Snapshot) blockedRefusal(b *Blocked) *refusal {
	return &refusal{Code: codeBlocked, Detail: map[string]any{"state": b.State}}
}
