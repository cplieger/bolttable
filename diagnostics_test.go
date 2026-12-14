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

// storedMarker is the value the diagnostics arms place in rows, errors and
// panic values; no library-built text may hold it in any encoding.
const storedMarker = "stored-row-marker"

// diagnosticsCase is one arm of TestCallbackDiagnosticsCarryNoValues. run
// drives the case over data holding storedMarker and returns every error the
// calls answered and every attribute value a captured log record carried,
// as text; it asserts itself that errors.As still reaches the causes.
type diagnosticsCase struct {
	name string
	run  func(*testing.T) (answers []error, logged []string)
}

const panicSite = "app.extract /src/app/extract.go:12"

// markedPanic is a recovered panic whose value and stack quote a row.
func markedPanic() *bolttable.PanicError {
	return &bolttable.PanicError{
		Value: "row " + storedMarker,
		Stack: []byte("app.extract(" + storedMarker + ")"),
		Trace: panicSite + "\napp.run /src/app/run.go:30",
	}
}

// diagnosticsCases is every arm. A unit that produces a diagnostic appends
// its arms from its own test file's init function.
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
