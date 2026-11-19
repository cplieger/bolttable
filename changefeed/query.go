package changefeed

import (
	"errors"
	"slices"
	"strings"

	"github.com/cplieger/go/sse/v2/feedwire"
)

// Query is a catch-up's query: the view position the reader holds for one
// logged source, and the kinds it asks for. Each value has one spelling;
// Since is a decimal with no sign or leading zero.
type Query struct {
	Source SourceName `json:"source"`
	Epoch  Epoch      `json:"epoch"`
	// Kinds left out asks for every kind of Source the reader's view holds;
	// an empty value is refused.
	Kinds KindList `json:"kinds,omitempty"`
	Since uint64   `json:"since"`
}

// request is q as the catch-up reads it.
func (q *Query) request() *catchUpRequest {
	return &catchUpRequest{source: string(q.Source), epoch: string(q.Epoch), since: q.Since, kinds: q.Kinds}
}

var (
	errSourceName = errors.New("changefeed: not a source name")
	errEpoch      = errors.New("changefeed: not 32 lowercase hex digits")
	errKindList   = errors.New("changefeed: not a comma list of at most 64 distinct kind names")
)

// SourceName is a source name: a lowercase letter, then at most 31
// lowercase letters, digits or underscores.
type SourceName string

// UnmarshalText sets n from text, refusing any other spelling.
func (n *SourceName) UnmarshalText(text []byte) error {
	if !feedwire.ValidSource(string(text)) {
		return errSourceName
	}
	*n = SourceName(text)
	return nil
}

// MarshalText answers n as it was parsed.
func (n SourceName) MarshalText() ([]byte, error) { return []byte(n), nil }

// MaxBytes is the longest source name.
func (SourceName) MaxBytes() int { return 32 }

// Refusal is the field code of a refused source name, past MaxBytes too.
func (SourceName) Refusal() string { return codeMalformed }

// Epoch is a source's wire epoch: 32 lowercase hex digits.
type Epoch string

// UnmarshalText sets e from text, refusing any other spelling.
func (e *Epoch) UnmarshalText(text []byte) error {
	if !feedwire.ValidEpoch(string(text)) {
		return errEpoch
	}
	*e = Epoch(text)
	return nil
}

// MarshalText answers e as it was parsed.
func (e Epoch) MarshalText() ([]byte, error) { return []byte(e), nil }

// MaxBytes is an epoch's length.
func (Epoch) MaxBytes() int { return 32 }

// Refusal is the field code of a refused epoch, past MaxBytes too.
func (Epoch) Refusal() string { return codeMalformed }

// KindList is a comma list of distinct kind names, at most 64, in the order
// given: no empty, repeated or ungrammatical kind and no space.
type KindList []string

// UnmarshalText sets l from text, refusing any other spelling.
func (l *KindList) UnmarshalText(text []byte) error {
	kinds := strings.Split(string(text), ",")
	if len(kinds) > maxKinds {
		return errKindList
	}
	for i, k := range kinds {
		if !feedwire.ValidKind(k) || slices.Contains(kinds[:i], k) {
			return errKindList
		}
	}
	*l = kinds
	return nil
}

// MarshalText answers l joined by commas.
func (l KindList) MarshalText() ([]byte, error) { return []byte(strings.Join(l, ",")), nil }

// MaxBytes is the longest list: 64 kinds of 32 bytes and their commas.
func (KindList) MaxBytes() int { return maxKinds*33 - 1 }

// Refusal is the field code of a refused kind list, past MaxBytes too.
func (KindList) Refusal() string { return codeMalformed }
