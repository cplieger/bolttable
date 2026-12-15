package boltwire

import (
	"github.com/cplieger/bolttable/v2"
)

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
