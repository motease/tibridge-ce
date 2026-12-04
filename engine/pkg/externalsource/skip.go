// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package externalsource

import "fmt"

// SkipAhead stops a pipeline whose targets hold every change the capture
// would still read before Checkpoint, as when each View of a View pipeline
// read its source whole later than the capture is: the pipeline starts again
// at Checkpoint instead of reading those changes to drop them.
type SkipAhead struct {
	Checkpoint Checkpoint
	// Reason tells why the targets hold the changes.
	Reason string
}

func (s *SkipAhead) Error() string {
	return fmt.Sprintf("the capture skips ahead to %s: %s", s.Checkpoint.Position, s.Reason)
}

// Restart stops a pipeline that saved its checkpoint to start it again
// there, as after a skip ahead: Supervise starts it again as no failure, so
// that the restart counts neither against ErrorStuckDuration nor as a fault.
type Restart struct {
	// Reason tells why the pipeline starts again.
	Reason string
}

func (r *Restart) Error() string {
	return "the pipeline starts again where it saved its checkpoint: " + r.Reason
}
