package snapshot

import "time"

// ArchiveInfo is what an export's manifest says of itself.
type ArchiveInfo struct {
	Created         time.Time     // the capture instant: when both parts' reads began
	ID              string        // the export's ID, 32 lowercase hex digits
	App, AppVersion string        // the producing app and build (OfflineConfig's)
	Producer        string        // the producing installation (OfflineConfig.Producer)
	Parts           []ArchivePart // every part the export holds, in part order
}

// ArchivePart is one part an export holds.
type ArchivePart struct {
	Part Part
	// Namespaces names, sorted, every namespace the part's file stores, by
	// ID, as its manifest declares them, LeftOut's included.
	Namespaces []string
	// LeftOut names, sorted, each clearable namespace of the part the
	// export left out: it restores empty, with a pending reset-journal
	// entry per table. Every other namespace was carried whole.
	LeftOut []string
	Bytes   int64
}
