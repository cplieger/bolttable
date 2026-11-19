package changefeed

// Head is a catch-up answer's position, embedded in the app's answer type
// beside its Upserts and Removed. Full means the reader re-reads every
// collection of the source it holds; Upserts, Removed and Signals are then
// empty, and Epoch is the one the view now serves.
type Head struct {
	Source  string   `json:"source"`
	Epoch   string   `json:"epoch"`
	Signals []string `json:"signals,omitempty"`
	Rev     uint64   `json:"rev"`
	Full    bool     `json:"full"`
}
