package bolttable

import (
	"os"

	"go.etcd.io/bbolt"
)

// SetOpenStepHook makes the open step named by f's argument answer f's
// error until restore is called.
func SetOpenStepHook(f func(step string) error) (restore func()) { return swap(&openStepHook, f) }

// SetEngineOptionsRecorder calls f with the options of every engine open.
func SetEngineOptionsRecorder(f func(bbolt.Options)) (restore func()) {
	return swap(&engineOptionsHook, f)
}

// SetEngineOpen replaces the engine's open.
func SetEngineOpen(f func(path string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error)) (restore func()) {
	return swap(&engineOpen, f)
}

// SetEngineClose replaces the engine's close; f gets the real close.
func SetEngineClose(f func(closeEngine func() error) error) (restore func()) {
	return swap(&engineClose, f)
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
	return swap(&descriptorHook, f)
}

// CheckLayout is the check every open makes of the layout value it read.
var CheckLayout = checkLayout

// ServedLayout is the layout this build serves.
var ServedLayout = servedLayout

// SetServedLayout makes the build serve layout until restore is called.
func SetServedLayout(layout uint32) (restore func()) { return swap(&servedLayout, layout) }

// SetBucketFault makes every bucket a birth creates answer err.
func SetBucketFault(err error) (restore func()) { return swap(&errBucketFault, err) }
