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

// storedBytesCase is one arm of TestErrorsCarryNoStoredBytes: run drives a
// producer over stored bytes, a key or a cause holding marker, logging
// through logger, and answers the error the caller would get (nil for
// none). A unit that adds a producer appends its arm from its own test
// file's init function.
type storedBytesCase struct {
	name string
	run  func(t *testing.T, marker string, logger *slog.Logger) error
}

var storedBytesCases []storedBytesCase

// causeFields are the named cause fields that may hold stored bytes.
var causeFields = map[string]bool{
	"CallbackError.Err": true, "PanicError.Value": true, "PanicError.Stack": true, "CorruptError.Subject": true,
}

const marker = "Mk7markerQ9"

// markerForms is the marker raw, in hex and in base64.
func markerForms() []string {
	b := []byte(marker)
	return []string{
		marker, hex.EncodeToString(b), strings.ToUpper(hex.EncodeToString(b)),
		base64.StdEncoding.EncodeToString(b), base64.RawStdEncoding.EncodeToString(b),
		base64.URLEncoding.EncodeToString(b), base64.RawURLEncoding.EncodeToString(b),
	}
}

func TestErrorsCarryNoStoredBytes(t *testing.T) {
	for _, c := range storedBytesCases {
		t.Run(c.name, func(t *testing.T) {
			rec, logger := newRecorder()
			err := c.run(t, marker, logger)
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
				for _, form := range markerForms() {
					if strings.Contains(text, form) {
						t.Errorf("%s holds the marker as %q", text, form)
					}
				}
			}
		})
	}
}

// exportedTexts answers every exported field of each error in err's chain,
// outside the named cause fields, rendered with %v.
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
				out = append(out, v.Type().Name()+"."+f.Name+" "+reflectText(v.Field(i)))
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

func reflectText(v reflect.Value) string {
	if !v.CanInterface() {
		return ""
	}
	return fmt.Sprintf("%v", v.Interface())
}
