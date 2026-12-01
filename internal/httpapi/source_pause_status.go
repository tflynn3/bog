package httpapi

// FileFollowError reports where collection paused for a configured file.
// CommittedOffsetBytes is the saved LF boundary.
type FileFollowError struct {
	Project              string `json:"project,omitempty"`
	Path                 string `json:"path"`
	Reason               string `json:"reason"`
	CommittedOffsetBytes int64  `json:"committed_offset_bytes"`
}
