// Package seam holds the setters through which bolttabletest reaches the
// core's unexported test faults. The core assigns each one when it is
// initialised; nothing else assigns them.
package seam

// SetPublishFault is assigned by the core: while skip is true, every
// directory sync of a publication is a no-op, the crash suite's red
// control, which must then find a lost name.
var SetPublishFault func(skip bool)
