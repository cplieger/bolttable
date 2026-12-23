package bolttable_test

import (
	"errors"
	"testing"

	bolterrors "go.etcd.io/bbolt/errors"
)

// run must return the caller-visible failure after reaching an engine
// error, or the chain check can pass without exercising error conversion.
type noEngineErrorCase struct {
	name string
	run  func(t *testing.T) error
}

var noEngineErrorCases []noEngineErrorCase

func TestNoEngineErrorInAnyChain(t *testing.T) {
	for _, c := range noEngineErrorCases {
		t.Run(c.name, func(t *testing.T) {
			err := c.run(t)
			if err == nil {
				t.Fatal("the path answered nil")
			}
			for _, s := range engineSentinels {
				if errors.Is(err, s) {
					t.Errorf("%v matches the engine's %v", err, s)
				}
			}
		})
	}
}

// engineSentinels is every sentinel of go.etcd.io/bbolt/errors.
var engineSentinels = []error{
	bolterrors.ErrDatabaseNotOpen, bolterrors.ErrInvalid, bolterrors.ErrInvalidMapping,
	bolterrors.ErrVersionMismatch, bolterrors.ErrChecksum, bolterrors.ErrTimeout,
	bolterrors.ErrTxNotWritable, bolterrors.ErrTxClosed, bolterrors.ErrDatabaseReadOnly,
	bolterrors.ErrFreePagesNotLoaded, bolterrors.ErrBucketNotFound, bolterrors.ErrBucketExists,
	bolterrors.ErrBucketNameRequired, bolterrors.ErrKeyRequired, bolterrors.ErrKeyTooLarge,
	bolterrors.ErrValueTooLarge, bolterrors.ErrMaxSizeReached, bolterrors.ErrIncompatibleValue,
	bolterrors.ErrSameBuckets, bolterrors.ErrDifferentDB,
}
