package bolttable

import (
	"context"
	"fmt"
	"strings"

	"go.etcd.io/bbolt"
)

// Key names the key file the sealed fields of a store belong to, so that a
// store and a key that do not belong together are noticed when the store is
// opened, not when a field cannot be read.
type Key struct {
	// ID is the number of the key that seals new fields. It is written into
	// the store.
	ID string
	// Has reports whether the key file still holds the key id.
	Has func(id string) bool
}

var keyIDName = []byte("key")

// checkKey refuses a store whose sealed fields belong to a key Options.Key
// does not have. A store without a number has no sealed field yet, or none
// that says so.
func (op *opening) checkKey(tx *bbolt.Tx) error {
	id, err := libraryRecord(tx, keyIDName)
	if err != nil {
		return err
	}
	op.keyID = string(id)
	if k := op.opts.Key; k.Has != nil && op.keyID != "" && !k.Has(op.keyID) {
		return fmt.Errorf("%w: it belongs to key %s, which the key file does not hold", ErrWrongKey, op.keyID)
	}
	return nil
}

// Rewrite writes the store at path anew while no program has it open, with
// what fn changes in it, and then removes every older file of it that the
// library kept. Nothing of the old content is left on purpose: it is for a
// new key, where fn opens each sealed field with the old one and seals it with
// the new. Options.Key names the new one. nil means that the new file is on the
// disk and the old ones are gone. A failure, fn's included, leaves the store as
// it was, but for one of the last step: then the new file is in place and an
// older one could not be removed.
func Rewrite(ctx context.Context, path string, s *Schema, o Options, fn func(ctx context.Context, tx *Tx) error) error { //nolint:gocritic // hugeParam: Options by value, as Open takes it
	if fn == nil {
		return fmt.Errorf("%w: Rewrite with a nil function", ErrMisuse)
	}
	o.rewrite, o.DropDamaged = fn, false
	db, err := Open(ctx, path, s, o)
	if err != nil {
		return err
	}
	return db.Close(context.WithoutCancel(ctx))
}

// A store is written anew when more than half of it is empty, from this size
// of empty space on.
const hollowFrom = 64 << 20

// hollow reports whether most of the live file is empty pages, which a
// deletion of much leaves behind and bbolt never gives back.
func (op *opening) hollow(tx *bbolt.Tx) bool {
	st := op.engine.Stats()
	free := int64(st.FreePageN+st.PendingPageN) * int64(newPageSize)
	return free >= hollowAt && free*2 > tx.Size()
}

// hollowAt is hollowFrom; tests lower it.
var hollowAt int64 = hollowFrom

// afresh runs Rewrite's function in e, the second file, and puts a third one
// in the store's place, written from it: what the function replaced lies in
// free pages of e, which goes. Until then the store is untouched.
func (op *opening) afresh(p *plan, e *bbolt.DB) error {
	if err := op.runInSecond(e, op.opts.rewrite, callbackRewrite); err != nil {
		return err
	}
	op.keyID, op.opts.rewrite, op.marked, op.source = op.newKeyID(), nil, false, e
	defer func() { op.source = nil }()
	return op.replace(&plan{forms: p.forms, emptied: map[*Namespace]string{}})
}

// newKeyID is the number the second file gets: the present key's for a new
// key, or when the file had none; else its own, since its fields are still
// sealed with that one.
func (op *opening) newKeyID() string {
	if op.keyID == "" || op.opts.rewrite != nil {
		return op.opts.Key.ID
	}
	return op.keyID
}

// removeOld removes every older file of the store that the library kept: the
// files from before an update, a copy laid ready, records set aside.
func (op *opening) removeOld() error {
	entries, err := readDir(op.priv.copies.Root)
	if err != nil {
		return fileError(fileCleanup, op.priv.copies.path("."), err)
	}
	for _, e := range entries {
		if _, _, old := parseCopyName(e.Name()); old || strings.HasPrefix(e.Name(), "damaged-") {
			if err := op.priv.copies.Remove(e.Name()); err != nil {
				return fileError(fileCleanup, op.priv.copies.path(e.Name()), err)
			}
		}
	}
	if err := syncDir(op.priv.copies); err != nil {
		return err
	}
	if op.restore != nil && op.restore.State == RestoreWaiting {
		return op.priv.endRestore(nil)
	}
	return nil
}
