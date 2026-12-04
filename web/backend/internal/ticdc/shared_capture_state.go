// Copyright 2026 TenSafe, Inc.

package ticdc

const (
	sharedModeShared      = "shared"
	sharedModeIndependent = "independent"
)

// SharedCaptureStatus is how the Views of a task are captured.
type SharedCaptureStatus struct {
	// Mode is shared, independent, or empty for a task that has not started
	// capturing since it was created or fully synchronized again.
	Mode       string `json:"mode,omitempty"`
	Generation string `json:"generation,omitempty"`
	Stream     string `json:"stream,omitempty"`
	// Reason tells why an independent task does not share the capture.
	Reason string `json:"reason,omitempty"`
	// Kind is what shares the capture: the Views of a log task (view) or
	// the tables of a fusion task (table).
	Kind string `json:"kind,omitempty"`
	// Tables are the base tables of the Views, or the tables, OWNER.TABLE.
	Tables []string `json:"tables,omitempty"`
	// AvoidGeneration is the generation a full resynchronization left: the
	// task does not join it again.
	AvoidGeneration string `json:"avoid_generation,omitempty"`
	UpdatedAt       string `json:"updated_at,omitempty"`
}

// sharedStreamRef is what an applier of kind needs to consume a stream.
type sharedStreamRef struct {
	kind, stream, redisAddress, stateDir, admissionDir string
	// primary tells a stream an online primary captures with its dictionary.
	primary bool
}

func resetSharedCapture(status *SharedCaptureStatus) *SharedCaptureStatus {
	reset := &SharedCaptureStatus{}
	if status != nil {
		reset.AvoidGeneration = status.AvoidGeneration
		if status.Mode == sharedModeShared {
			reset.AvoidGeneration = status.Generation
		}
	}
	return reset
}

// sharedGenerationMember reports whether a new generation of the source key
// captures the tables of t too. Tasks already capturing count: one fully
// synchronized again later then joins it instead of starting another.
