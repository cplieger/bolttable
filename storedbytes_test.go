package bolttable_test

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
)

type storedBytesCase struct {
	name string
	run  func(t *testing.T, marker string, logger *slog.Logger) error
}

// Register new producers from their test files' init functions. Use the
// supplied logger and return the errors seen by the caller.
var storedBytesCases []storedBytesCase

// These fields can carry caller-owned causes or a repair subject.
// The test checks rendered errors and logs independently.
var causeFields = map[string]bool{
	"CallbackError.Err": true, "PanicError.Value": true, "CorruptError.Subject": true,
}

// tokenMarker passes the ID grammar so redaction tests distinguish a
// valid stored ID from a declaration of that ID.
const (
	marker      = "Mk7markerQ9"
	tokenMarker = "tok_mk7markerq9"
)

func markerForms(m string) []string {
	b := []byte(m)
	return []string{
		m, hex.EncodeToString(b), strings.ToUpper(hex.EncodeToString(b)),
		base64.StdEncoding.EncodeToString(b), base64.RawStdEncoding.EncodeToString(b),
		base64.URLEncoding.EncodeToString(b), base64.RawURLEncoding.EncodeToString(b),
	}
}

func TestErrorsCarryNoStoredBytes(t *testing.T) {
	for _, m := range []string{marker, tokenMarker} {
		for _, c := range storedBytesCases {
			t.Run(m+"/"+c.name, func(t *testing.T) {
				rec, logger := newRecorder()
				err := c.run(t, m, logger)
				var texts []string
				if err != nil {
					texts = append(texts, "Error() "+err.Error())
					texts = append(texts, exportedTexts(err)...)
				}
				for _, r := range rec.all() {
					texts = append(texts, "msg "+r.Message)
					for k, v := range attrs(r) {
						texts = append(texts, "attr "+k+" "+v.String())
					}
				}
				for _, text := range texts {
					for _, form := range markerForms(m) {
						if strings.Contains(text, form) {
							t.Errorf("%s holds the marker as %q", text, form)
						}
					}
				}
			})
		}
	}
}

func exportedTexts(err error) []string {
	var out []string
	seen := map[error]bool{}
	var walk func(error)
	walk = func(e error) {
		if e == nil || seen[e] {
			return
		}
		seen[e] = true
		v := reflect.ValueOf(e)
		for v.Kind() == reflect.Pointer && !v.IsNil() {
			v = v.Elem()
		}
		if v.Kind() == reflect.Struct {
			for i := range v.NumField() {
				f := v.Type().Field(i)
				if !f.IsExported() || causeFields[v.Type().Name()+"."+f.Name] {
					continue
				}
				out = stringsIn(v.Field(i), v.Type().Name()+"."+f.Name, out)
			}
		}
		switch u := e.(type) {
		case interface{ Unwrap() []error }:
			for _, x := range u.Unwrap() {
				walk(x)
			}
		default:
			walk(errors.Unwrap(e))
		}
	}
	walk(err)
	return out
}

func stringsIn(v reflect.Value, at string, out []string) []string {
	switch v.Kind() {
	case reflect.String:
		return append(out, at+" "+v.String())
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			return stringsIn(v.Elem(), at, out)
		}
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			b := make([]byte, v.Len())
			for i := range b {
				b[i] = byte(v.Index(i).Uint())
			}
			return append(out, at+" "+string(b))
		}
		for i := range v.Len() {
			out = stringsIn(v.Index(i), fmt.Sprintf("%s[%d]", at, i), out)
		}
	case reflect.Map:
		for it := v.MapRange(); it.Next(); {
			out = stringsIn(it.Value(), at+"[]", stringsIn(it.Key(), at+" key", out))
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if f := v.Type().Field(i); f.IsExported() {
				out = stringsIn(v.Field(i), at+"."+f.Name, out)
			}
		}
	default:
	}
	return out
}
