package bolttable

import (
	"strings"
	"testing"
)

func TestCallbackErrorNamesOnlyTheRecoveredPanic(t *testing.T) {
	const site = "app.extract /src/app/extract.go:12"
	returned := &PanicError{Trace: "app.other /src/app/other.go:40"}
	e := &CallbackError{Kind: CallbackIndex, Name: "app.users.by_email", Err: returned, recovered: "panic at " + site}
	msg := e.Error()
	if !strings.Contains(msg, "panic at "+site) {
		t.Errorf("%q does not name the recovered panic's site", msg)
	}
	if strings.Contains(msg, "app.other") {
		t.Errorf("%q formats the panic held in Err", msg)
	}
}
