package settingstore

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"maps"
	"reflect"

	"github.com/cplieger/bolttable"
)

// readAnswer is the document as the read row answers it: every secret null
// in Document, with its state in Secrets ("set" or "unreadable"; an unset
// one is absent).
type readAnswer struct {
	Revisions      map[string]tag       `json:"revisions"`
	RestartPending map[string]string    `json:"restart_pending"`
	Secrets        map[string]string    `json:"secrets"`
	SetElsewhere   map[string]string    `json:"set_elsewhere"`
	Components     map[string]Component `json:"components"`
	// derived is a save's: the result of the first run that read its
	// commit, when that run committed within the save's wait. The run may
	// cover later saves too, so it answers for the newest document it
	// read, which includes this save. Nil when pending, and for a result
	// type of struct{}.
	derived       any
	Document      jsontext.Value `json:"document"`
	Revision      uint64         `json:"revision"`
	DerivePending bool           `json:"derive_pending"`
}

// read answers the document of the open file; a closed handle answers
// bolttable.ErrClosed.
func (s *Store[D]) read(ctx context.Context) (readAnswer, error) {
	var a readAnswer
	err := s.c.live.View(ctx, func(*bolttable.ReadTx) error {
		var err error
		a, err = s.answer(s.state.Load())
		return err
	})
	return a, err
}

// answer is the read of o.
func (s *Store[D]) answer(o *opened[D]) (readAnswer, error) {
	sn := &o.snap
	doc, err := json.Marshal(&sn.Document, wireJSON, json.Deterministic(true))
	if err != nil {
		return readAnswer{}, fmt.Errorf("encode the document: %w", err)
	}
	secrets := map[string]string{}
	eachSecret(reflect.ValueOf(&sn.Document).Elem(), "", func(path string, sec *Secret) {
		switch sec.state {
		case secretUnset:
		case secretUnreadable:
			secrets[path] = "unreadable"
		default:
			secrets[path] = "set"
		}
	})
	return readAnswer{
		Revision:       sn.Revision,
		Revisions:      maps.Clone(sn.tags),
		Document:       doc,
		SetElsewhere:   nonNil(maps.Clone(sn.SetElsewhere)),
		Components:     nonNil(maps.Clone(sn.Components)),
		RestartPending: nonNil(maps.Clone(sn.RestartPending)),
		Secrets:        secrets,
		DerivePending:  s.DerivePending(),
	}, nil
}

// nonNil answers m, or an empty map for nil, so the read writes {} for
// none.
func nonNil[K comparable, V any](m map[K]V) map[K]V {
	if m == nil {
		return map[K]V{}
	}
	return m
}
