package bolttable_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	eventRows["bolttable.pin.leaked"] = bolttable.LogEventRow{Level: slog.LevelWarn, Fields: []string{"label", "age"}}
	entryPoints = append(entryPoints, entryPoint{"NewLive", func(t *testing.T, path string) error {
		l, err := bolttable.NewLive(t.Context(), path, storeSchema(t), storeOptions())
		if l != nil {
			t.Error("the call answered a Live")
			_ = l.Close(closeContext(t))
		}
		return err
	}})
	drain := &bolttable.DrainError{
		Op:      "reopen",
		Holders: []bolttable.Holder{{Kind: bolttable.HolderPin, Label: "export", Started: time.Unix(1, 0)}},
		Err:     context.DeadlineExceeded,
	}
	typedErrors = append(typedErrors, typedRow{
		name: "DrainError", err: drain, match: context.DeadlineExceeded, outcome: refused,
		parts: []string{"reopen", "pin", "export", context.DeadlineExceeded.Error()},
	})
}

func TestOpenCauseString(t *testing.T) {
	for c, want := range map[bolttable.OpenCause]string{bolttable.OpenStart: "start", bolttable.OpenReopen: "reopen"} {
		if got := c.String(); got != want {
			t.Errorf("%d.String() = %q, want %q", int(c), got, want)
		}
	}
}

func TestDrainErrorUnwrapsItsContextError(t *testing.T) {
	err := error(&bolttable.DrainError{Op: "close", Err: context.Canceled})
	if !errors.Is(err, context.Canceled) || errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("%v, want it to match context.Canceled and not ErrClosed", err)
	}
	if !strings.Contains(err.Error(), "close") {
		t.Errorf("%q, want it to name the operation", err.Error())
	}
}
