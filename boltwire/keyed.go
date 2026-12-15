package boltwire

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/errcode"
	"github.com/cplieger/go/httpwire"
)

// dueDeletes is how many due records one insert deletes, so expired
// records drain with no sweeper.
const dueDeletes = 16

// KeyedOptions configures the Keyed records store's declaration.
type KeyedOptions struct {
	// Prefix is the records table's subject byte, unique in the schema;
	// the app picks it, since its own tables hold others.
	Prefix byte
}

// Keyed is the Keyed records store's declaration in an app's schema: one
// table holding one record per (row, key), with an index by Expires.
type Keyed struct {
	records *bolttable.Table[[]byte, keptRecord]
	expires *bolttable.Index[[]byte, keptRecord]
}

// keptRecord is a kept answer as the records table stores it, keyed by its
// IdempotencyKey.Sum. Expires is in Unix milliseconds, since every Expires
// the binder hands a store is a whole millisecond.
type keptRecord struct {
	ContentType string   `json:"content_type,omitempty"`
	ETag        string   `json:"etag,omitempty"`
	Location    string   `json:"location,omitempty"`
	Code        string   `json:"code,omitempty"`
	RunID       string   `json:"run_id,omitempty"`
	Body        []byte   `json:"body,omitempty"`
	Expires     int64    `json:"expires"`
	RetryAfter  int64    `json:"retry_after,omitempty"` // nanoseconds
	Status      int      `json:"status"`
	Fingerprint [32]byte `json:"fingerprint"`
	Credential  [32]byte `json:"credential"`
}

// DeclareKeyed declares the Keyed records store in s: the durable
// namespace "boltwire" (ID "boltwire") holding the Silent table "keyed"
// (ID "boltwire.keyed") at o.Prefix, keyed by IdempotencyKey.Sum, with the
// non-unique index "expires" over each record's Expires. It answers the
// declaring call's error unchanged: bolttable.ErrMisuse for a second
// DeclareKeyed in one schema, a prefix already taken or a sealed schema.
func DeclareKeyed(s *bolttable.Schema, o KeyedOptions) (*Keyed, error) {
	ns, err := s.Namespace("boltwire", bolttable.NamespaceOptions{ID: "boltwire"})
	if err != nil {
		return nil, err
	}
	records, err := bolttable.DefineTable(ns, o.Prefix, "keyed", bolttable.BytesKey{},
		bolttable.JSON[keptRecord](bolttable.JSONOptions{Revision: "1"}),
		bolttable.TableOptions{ID: "boltwire.keyed", Silent: true})
	if err != nil {
		return nil, err
	}
	expires, err := bolttable.DefineIndex(records, "expires", bolttable.IndexOptions{Revision: "1"},
		func(_ []byte, r *keptRecord) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: expiresKey(r.Expires)}}, nil
		})
	if err != nil {
		return nil, err
	}
	return &Keyed{records: records, expires: expires}, nil
}

// expiresKey is the expires index key of a record expiring at ms, in Unix
// milliseconds, which sorts in time order.
func expiresKey(ms int64) []byte {
	return bolttable.Int64Key{}.AppendKey(nil, ms)
}

// Insert writes ans in tx as the record of the Keyed row whose handler tx
// runs in, keyed by httpwire.Idempotency(tx.Context()).Key, after deleting
// up to 16 records due at tx.Op().Now. A record that still stands under
// the key answers bolttable.ErrExists, a clean refusal, so the effect
// rolls back with the transaction. Outside a Keyed row's handler it
// answers bolttable.ErrMisuse, and with no Op bound bolttable.ErrNoOp.
// Its method value is the Keep function a package that runs a Keyed row's
// effect in its own write transaction takes.
func (k *Keyed) Insert(tx *bolttable.Tx, ans httpwire.KeptAnswer) error { //nolint:gocritic // hugeParam: KeptAnswer by value is the Keep signature
	call, ok := httpwire.Idempotency(tx.Context())
	if !ok {
		return fmt.Errorf("boltwire: Keyed.Insert outside a Keyed row's handler: %w", bolttable.ErrMisuse)
	}
	op, ok := tx.Op()
	if !ok {
		return fmt.Errorf("boltwire: Keyed.Insert: %w", bolttable.ErrNoOp)
	}
	return k.insert(tx, op.Now, call.Key.Sum(), &ans)
}

// insert deletes up to 16 records due at now, then writes ans at sum,
// replacing a due record there and refusing a standing one with
// bolttable.ErrExists.
func (k *Keyed) insert(tx *bolttable.Tx, now time.Time, sum [32]byte, ans *httpwire.KeptAnswer) error {
	var due [][]byte
	err := k.expires.Scan(tx.Read(), bolttable.Range{To: expiresKey(now.UnixMilli() + 1)},
		func(hit bolttable.IndexHit[[]byte]) (bool, error) {
			due = append(due, hit.RowKey)
			return len(due) < dueDeletes, nil
		})
	if err != nil {
		return err
	}
	for _, key := range due {
		if _, derr := k.records.Delete(tx, key); derr != nil {
			return derr
		}
	}
	rec, found, err := k.records.Get(tx.Read(), sum[:])
	if err != nil {
		return err
	}
	if found && !standing(&rec, now) {
		if _, err := k.records.Delete(tx, sum[:]); err != nil {
			return err
		}
	}
	return k.records.Insert(tx, sum[:], recordOf(ans))
}

// standing reports whether rec is before its Expires at now.
func standing(rec *keptRecord, now time.Time) bool {
	return now.Before(time.UnixMilli(rec.Expires))
}

func recordOf(a *httpwire.KeptAnswer) *keptRecord {
	return &keptRecord{
		ContentType: a.ContentType, ETag: a.ETag, Location: a.Location, Code: string(a.Code), RunID: a.RunID,
		Body: a.Body, Expires: a.Expires.UnixMilli(), RetryAfter: int64(a.RetryAfter), Status: a.Status,
		Fingerprint: a.Fingerprint, Credential: a.Credential,
	}
}

func (r *keptRecord) answer() httpwire.KeptAnswer {
	return httpwire.KeptAnswer{
		Expires: time.UnixMilli(r.Expires), ContentType: r.ContentType, ETag: r.ETag, Location: r.Location,
		Code: errcode.Code(r.Code), RunID: r.RunID, Body: r.Body, RetryAfter: time.Duration(r.RetryAfter),
		Status: r.Status, Fingerprint: r.Fingerprint, Credential: r.Credential,
	}
}

// Store answers a fresh httpwire.IdempotencyStore over the records live
// serves. Each Confirm binds op() first in its write transaction, as a
// package that opens its own write transaction binds the app's Op, and
// Load and Confirm judge each record's Expires by op().Now; a nil op is
// Op{Now: time.Now()}.
func (k *Keyed) Store(live *bolttable.Live, op func() bolttable.Op) *KeyedStore {
	if op == nil {
		op = func() bolttable.Op { return bolttable.Op{Now: time.Now()} }
	}
	return &KeyedStore{keyed: k, live: live, op: op}
}

// KeyedStore is the Keyed records store bound to one Live, the
// httpwire.IdempotencyStore an app passes in IdempotencyOptions.Store.
type KeyedStore struct {
	keyed *Keyed
	live  *bolttable.Live
	op    func() bolttable.Op
}

var _ httpwire.IdempotencyStore = (*KeyedStore)(nil)

// Load answers k's record before its Expires at op().Now, in one read
// transaction.
func (s *KeyedStore) Load(ctx context.Context, k httpwire.IdempotencyKey) (ans httpwire.KeptAnswer, found bool, err error) {
	now, sum := s.op().Now, k.Sum()
	err = s.live.View(ctx, func(r *bolttable.ReadTx) error {
		rec, ok, gerr := s.keyed.records.Get(r, sum[:])
		if gerr != nil || !ok || !standing(&rec, now) {
			return gerr
		}
		ans, found = rec.answer(), true
		return nil
	})
	if err != nil {
		return httpwire.KeptAnswer{}, false, err
	}
	return ans, found, nil
}

// Confirm reads k's record in one write transaction with op() bound first:
// a record before its Expires is answered; with none and insert set, it
// writes a as Insert does and answers it; else it answers not found.
func (s *KeyedStore) Confirm(ctx context.Context, k httpwire.IdempotencyKey, a httpwire.KeptAnswer, insert bool) (ans httpwire.KeptAnswer, found bool, err error) { //nolint:gocritic // hugeParam: KeptAnswer by value is the interface's signature
	sum := k.Sum()
	err = s.live.Update(ctx, func(tx *bolttable.Tx) error {
		ans, found = httpwire.KeptAnswer{}, false
		op := s.op()
		if serr := tx.SetOp(op); serr != nil {
			return serr
		}
		rec, ok, gerr := s.keyed.records.Get(tx.Read(), sum[:])
		switch {
		case gerr != nil:
			return gerr
		case ok && standing(&rec, op.Now):
			ans, found = rec.answer(), true
			return nil
		case !insert:
			return nil
		}
		if ierr := s.keyed.insert(tx, op.Now, sum, &a); ierr != nil {
			return ierr
		}
		ans, found = recordOf(&a).answer(), true
		ans.Body = bytes.Clone(a.Body)
		return nil
	})
	if err != nil {
		return httpwire.KeptAnswer{}, false, err
	}
	return ans, found, nil
}
