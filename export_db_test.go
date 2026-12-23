package bolttable

import (
	"os"

	"go.etcd.io/bbolt"
)

// CopiedOptionFields lists reference-valued Options fields the copy
// test treats as covered by the options copier.
var CopiedOptionFields []string

// SetOpenStepHook calls f at open checkpoints until restored. A
// returned error stops the open.
func SetOpenStepHook(f func(step string) error) (restore func()) {
	prev := openStepHook
	openStepHook = f
	return func() { openStepHook = prev }
}

// SetEngineOptionsRecorder calls f with the options before each engine
// open until restored.
func SetEngineOptionsRecorder(f func(bbolt.Options)) (restore func()) {
	prev := engineOptionsHook
	engineOptionsHook = f
	return func() { engineOptionsHook = prev }
}

// A replacement must follow startEngine's descriptor ownership contract.
func SetEngineOpen(f func(path string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error)) (restore func()) {
	prev := engineOpen
	engineOpen = f
	return func() { engineOpen = prev }
}

// SetEngineClose lets f replace the result of the real engine close
// until restored.
func SetEngineClose(f func(err error) error) (restore func()) {
	prev := engineCloseHook
	engineCloseHook = f
	return func() { engineCloseHook = prev }
}

// SetCloseDescriptor calls f before the existing descriptor closer
// until restored.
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

// SetServedLayout sets the layout used to create and validate stores
// until restored.
func SetServedLayout(layout uint32) (restore func()) {
	prev := servedLayout
	servedLayout = layout
	return func() { servedLayout = prev }
}

// Inject err through createBucket in birth or upgrade. The library
// bucket bypasses this hook.
func SetBucketFault(err error) (restore func()) {
	prev := errBucketFault
	errBucketFault = err
	return func() { errBucketFault = prev }
}
