package shim

import (
	"regexp"
	"strconv"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
)

// workIDPart is what a Run UID and a node ID may consist of. It has no '_',
// which separates the parts of a work ID, so two different works never
// share one.
var workIDPart = regexp.MustCompile(`^[A-Za-z0-9-]+$`)

// workID is <run UID>_<node ID>, or "" when the shim was not told both (its
// operator is older than names.EnvRunUID).
func (s *shim) workID() string {
	if !workIDPart.MatchString(s.o.RunUID) || !workIDPart.MatchString(s.o.NodeID) {
		return ""
	}
	return s.o.RunUID + "_" + s.o.NodeID
}

// nodeWorkID is the work ID of the process of a node that is not parallel,
// whose every attempt reads the same input from its beginning. A checkpoint
// node has none: an attempt's input may begin at a checkpoint, so the same
// name would stand for different records.
func (s *shim) nodeWorkID() string {
	switch s.mode {
	case stream.ModeReplay, stream.ModeAtomic:
		return s.workID()
	}
	return ""
}

// batchWorkID is the work ID of the process of the batch that begins at
// input offset start (process: batch). A cut never changes once a batch was
// handed out, so start alone names the batch's records.
func (s *shim) batchWorkID(start uint64) string {
	id := s.workID()
	if id == "" {
		return ""
	}
	return id + "_b" + strconv.FormatUint(start, 10)
}

// withWorkID is env with the work ID id, unless it is "".
func withWorkID(env []string, id string) []string {
	if id == "" {
		return env
	}
	return append(env, names.EnvWorkID+"="+id)
}
