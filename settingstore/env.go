package settingstore

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"

	"github.com/cplieger/go/masked"
)

// envValue is one set variable's value, decoded into its member's type.
type envValue struct {
	value reflect.Value
	index []int
}

// envJSON decodes a JSON environment value: a secret inside it is the text
// as written, and a member the type does not know is refused.
var envJSON = json.JoinOptions(
	json.WithUnmarshalers(json.UnmarshalFromFunc(func(d *jsontext.Decoder, s *Secret) error {
		text, null, err := secretToken(d)
		switch {
		case err != nil:
			return err
		case null:
			*s = Secret{}
		default:
			*s = Secret{plain: masked.NewSecret(text), state: secretSet}
		}
		return nil
	})),
	json.RejectUnknownMembers(true),
)

// readEnv decodes the value of each variable c.env names that is set, an
// empty one included, answering the values and their paths, sorted. A value
// that does not decode is refused, naming its variable and never its text.
func (c *engineConfig[D]) readEnv(sh *shape) ([]envValue, []string, error) {
	lookup := c.lookup
	if lookup == nil {
		lookup = os.LookupEnv
	}
	var values []envValue
	var paths []string
	var errs []error
	for _, path := range slices.Sorted(maps.Keys(c.env)) {
		name := c.env[path]
		text, ok := lookup(name)
		if !ok {
			continue
		}
		m := sh.members[path]
		v := reflect.New(m.typ).Elem()
		if err := decodeEnv(v, text); err != nil {
			errs = append(errs, fmt.Errorf("settingstore %s: the environment variable %s, set for %s, does not decode as %s", c.name, name, path, m.typ))
			continue
		}
		values = append(values, envValue{value: v, index: m.index})
		paths = append(paths, path)
	}
	return values, paths, errors.Join(errs...)
}

// decodeEnv sets v from an environment value: a string or a Secret takes
// the text as the operator wrote it, and any other type decodes it as
// JSON. A secret from the environment is never sealed or stored.
func decodeEnv(v reflect.Value, text string) error {
	v = settable(v)
	switch {
	case v.Type() == secretType:
		v.Set(reflect.ValueOf(Secret{plain: masked.NewSecret(text), state: secretSet}))
	case v.Kind() == reflect.String:
		v.SetString(text)
	default:
		return json.Unmarshal([]byte(text), v.Addr().Interface(), envJSON)
	}
	return nil
}

// applyEnv sets each environment value into doc.
func (s *Store[D]) applyEnv(doc *D) {
	root := reflect.ValueOf(doc).Elem()
	for _, e := range s.env {
		fieldAt(root, e.index).Set(cloneValue(e.value))
	}
}
