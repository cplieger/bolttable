package settingstore

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"maps"
	"reflect"
	"slices"

	"github.com/cplieger/bolttable"
)

// readAnswer is the document as the read row answers it: every secret null
// in Document, with its state in Secrets ("set" or "unreadable"; an unset
// one is absent).
type readAnswer struct {
	Revisions      map[string]tag    `json:"revisions"`
	RestartPending map[string]string `json:"restart_pending"`
	Secrets        map[string]string `json:"secrets"`
	Document       jsontext.Value    `json:"document"`
	SetElsewhere   []string          `json:"set_elsewhere"`
	Revision       uint64            `json:"revision"`
	DerivePending  bool              `json:"derive_pending"`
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
	pending := maps.Clone(sn.RestartPending)
	if pending == nil {
		pending = map[string]string{}
	}
	return readAnswer{
		Revision:       sn.Revision,
		Revisions:      maps.Clone(sn.tags),
		Document:       doc,
		SetElsewhere:   slices.Clone(sn.SetElsewhere),
		RestartPending: pending,
		Secrets:        secrets,
		DerivePending:  s.DerivePending(),
	}, nil
}
