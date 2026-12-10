package bolttable

import (
	"log/slog"
	"os"

	"go.etcd.io/bbolt"
)

// CopiedOptionFields are the slice, map and pointer-to-struct fields of
// Options that Options.accepted deep-copies.
var CopiedOptionFields []string

// SetOpenStepHook makes the open step named by f's argument answer f's
// error until restore is called.
func SetOpenStepHook(f func(step string) error) (restore func()) {
	prev := openStepHook
	openStepHook = f
	return func() { openStepHook = prev }
}

// SetEngineOptionsRecorder calls f with the options of every engine open.
func SetEngineOptionsRecorder(f func(bbolt.Options)) (restore func()) {
	prev := engineOptionsHook
	engineOptionsHook = f
	return func() { engineOptionsHook = prev }
}

// SetEngineOpen replaces the engine's open.
func SetEngineOpen(f func(path string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error)) (restore func()) {
	prev := engineOpen
	engineOpen = f
	return func() { engineOpen = prev }
}

// SetEngineClose replaces the engine's close; f gets the real close.
func SetEngineClose(f func(closeEngine func() error) error) (restore func()) {
	prev := engineClose
	engineClose = f
	return func() { engineClose = prev }
}

// SetCloseDescriptor calls f with each descriptor the library closes
// itself, then closes it.
func SetCloseDescriptor(f func(*os.File)) (restore func()) {
	prev := closeDescriptor
	closeDescriptor = func(file *os.File) {
		f(file)
		prev(file)
	}
	return func() { closeDescriptor = prev }
}

// SetDescriptorHook calls f with each data-file descriptor the open
// validates ("validated") and hands to the engine ("handed").
func SetDescriptorHook(f func(event string, file *os.File)) (restore func()) {
	prev := descriptorHook
	descriptorHook = f
	return func() { descriptorHook = prev }
}

// SetServedLayout makes the build serve layout until restore is called.
func SetServedLayout(layout uint32) (restore func()) {
	prev := servedLayout
	servedLayout = layout
	return func() { servedLayout = prev }
}

// SetBucketFault makes every bucket a birth creates answer err.
func SetBucketFault(err error) (restore func()) {
	prev := errBucketFault
	errBucketFault = err
	return func() { errBucketFault = prev }
}

// SetDefaultLogger makes l the logger of an open whose Options.Logger is
// nil.
func SetDefaultLogger(l *slog.Logger) (restore func()) {
	prev := defaultLogger
	defaultLogger = func() *slog.Logger { return l }
	return func() { defaultLogger = prev }
}
