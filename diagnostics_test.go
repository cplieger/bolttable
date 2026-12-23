package bolttable_test

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// Keep the raw, hex, standard base64, and unpadded URL-safe base64 forms
// of this marker out of error messages and log attributes.
const storedMarker = "stored-row-marker"

// diagnosticsCase lets the redaction test check rendered text separately
// from any assertions on the underlying errors.
type diagnosticsCase struct {
	name string
	run  func(*testing.T) (answers []error, logged []string)
}

const panicSite = "app.extract extract.go:12"

func markedPanic() *bolttable.PanicError {
	return &bolttable.PanicError{
		Value: "row " + storedMarker,
		Trace: panicSite + "\napp.run run.go:30",
	}
}

// Register cases in init so the shared redaction test sees them in any test order.
var diagnosticsCases = []diagnosticsCase{
	{"returned error", func(t *testing.T) ([]error, []string) {
		appErr := errors.New("app")
		err := &bolttable.CallbackError{
			Kind: bolttable.CallbackIndex, Name: "app.users.by_email", Key: fingerprint,
			Err: fmt.Errorf("old row %s: %w", storedMarker, appErr),
		}
		if !errors.Is(err, appErr) {
			t.Error("the CallbackError does not reach the function's own error")
		}
		return []error{err}, nil
	}},
	{"panic", func(t *testing.T) ([]error, []string) {
		pe := markedPanic()
		if got, want := pe.Error(), "panic at "+panicSite; got != want {
			t.Errorf("PanicError.Error() = %q, want %q", got, want)
		}
		return []error{pe, &bolttable.PanicError{Value: storedMarker}}, nil
	}},
	{"returned panic", func(t *testing.T) ([]error, []string) {
		pe := markedPanic()
		err := &bolttable.CallbackError{Kind: bolttable.CallbackOpen, Name: "app.reload", Err: pe}
		if got, ok := errors.AsType[*bolttable.PanicError](err); !ok || got.Value != pe.Value {
			t.Error("the CallbackError does not reach the panic's value")
		}
		return []error{err}, nil
	}},
}

func TestCallbackDiagnosticsCarryNoValues(t *testing.T) {
	forms := []string{
		storedMarker,
		hex.EncodeToString([]byte(storedMarker)),
		base64.StdEncoding.EncodeToString([]byte(storedMarker)),
		base64.RawURLEncoding.EncodeToString([]byte(storedMarker)),
	}
	holds := func(text string) bool {
		for _, f := range forms {
			if strings.Contains(text, f) {
				return true
			}
		}
		return false
	}
	for _, c := range diagnosticsCases {
		t.Run(c.name, func(t *testing.T) {
			answers, logged := c.run(t)
			for _, err := range answers {
				if msg := err.Error(); holds(msg) {
					t.Errorf("%q holds the stored value", msg)
				}
			}
			for _, v := range logged {
				if holds(v) {
					t.Errorf("a log attribute %q holds the stored value", v)
				}
			}
		})
	}
}
