package settingstore

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
)

// Secret is a settings value sealed at rest: the store keeps its sealed text
// and the plaintext it opened at the handle's last open. Every encoder but
// the store's own writes it as null, so a document marshalled anywhere else
// never carries the plaintext. A Secret field's struct tag may name the
// sibling member holding the address it is sent to: `settings:"address=url"`.
type Secret struct {
	sealed string
	plain  string
	state  secretState
	// stale reports an open that answered current false: the value is
	// sealed again at the next save.
	stale bool
}

type secretState uint8

const (
	secretUnset secretState = iota
	// secretSealed is a stored value not yet opened.
	secretSealed
	// secretSet holds the plaintext its sealed text opened to, or one set
	// in the environment, which has no sealed text.
	secretSet
	secretUnreadable
	// secretEntered is a save's new plaintext, not yet sealed.
	secretEntered
)

// Value answers the plaintext; ok is false when the secret is unset or did
// not open under the store's sealer, so a service treats both as unset.
func (s Secret) Value() (value string, ok bool) {
	if s.state != secretSet {
		return "", false
	}
	return s.plain, true
}

// MarshalJSON writes null, whatever the secret holds.
func (Secret) MarshalJSON() ([]byte, error) { return []byte("null"), nil }

var errUnsealed = errors.New("settingstore: a secret reached the stored document unsealed")

// The three encodings of a Secret. In the stored row a set secret is its
// sealed text and an unset one null; on the wire every secret is null; in a
// save body a string is new plaintext and null is no value.
var (
	storedJSON = json.JoinOptions(
		json.WithMarshalers(json.MarshalToFunc(marshalStored)),
		json.WithUnmarshalers(json.UnmarshalFromFunc(unmarshalStored)),
		json.RejectUnknownMembers(true),
		json.Deterministic(true),
	)
	wireJSON = json.WithMarshalers(json.MarshalToFunc(func(e *jsontext.Encoder, _ Secret) error {
		return e.WriteToken(jsontext.Null)
	}))
	bodyJSON = json.JoinOptions(
		json.WithUnmarshalers(json.UnmarshalFromFunc(unmarshalBody)),
		json.RejectUnknownMembers(true),
	)
)

// marshalStored writes a sealed secret's text and an unset one as null; a
// plaintext with no sealed text is refused, so it never reaches the file.
func marshalStored(e *jsontext.Encoder, s Secret) error {
	switch {
	case s.sealed != "":
		return e.WriteToken(jsontext.String(s.sealed))
	case s.state == secretUnset:
		return e.WriteToken(jsontext.Null)
	}
	return errUnsealed
}

// unmarshalStored reads a sealed text, opened later, or null.
func unmarshalStored(d *jsontext.Decoder, s *Secret) error {
	text, null, err := secretToken(d)
	switch {
	case err != nil:
		return err
	case null:
		*s = Secret{}
	case text == "":
		return errors.New("settingstore: a stored secret is an empty string")
	default:
		*s = Secret{sealed: text, state: secretSealed}
	}
	return nil
}

// unmarshalBody reads a save's plaintext; null and an empty string are no
// value.
func unmarshalBody(d *jsontext.Decoder, s *Secret) error {
	text, null, err := secretToken(d)
	switch {
	case err != nil:
		return err
	case null || text == "":
		*s = Secret{}
	default:
		*s = Secret{plain: text, state: secretEntered}
	}
	return nil
}

func secretToken(d *jsontext.Decoder) (text string, null bool, err error) {
	switch d.PeekKind() {
	case 'n':
		_, err = d.ReadToken()
		return "", true, err
	case '"':
		tok, err := d.ReadToken()
		if err != nil {
			return "", false, err
		}
		return tok.String(), false, nil
	}
	if err := d.SkipValue(); err != nil {
		return "", false, err
	}
	return "", false, errors.New("settingstore: a secret is a string or null")
}
