// Package coordapi is the coordinator's HTTP API for the operator: it reports
// the state of a run the coordinator holds and tells it a run is over. The
// same state is also served to the console as a run's progress
// (NewProgressHandler).
package coordapi

import (
	"context"

	"runnel.stream/runnel/internal/coord"
)

// RunStatus is the coordinator's view of a run: every node that has
// connected, keyed by node ID. Each port carries its stream's trim point
// (coord.PortStatus.Trimmed; 0 from a coordinator that predates trimming,
// whose streams are never trimmed).
//
// NodeMetrics are the program metrics of the nodes that reported any, by
// node and name (coord.NodeStatus.Metrics): counters summed over each
// node's attempts and replicas, gauges their last value. Absent from a
// coordinator that predates them.
//
// Waiting is set only when the coordinator does not hold the run because
// its memory budget has no room for it (coord.Server.RunWaiting): found is
// then false. It travels in the body of the 404, which a caller that
// predates it does not read.
type RunStatus struct {
	Nodes       map[string]coord.NodeStatus   `json:"nodes"`
	NodeMetrics map[string]map[string]float64 `json:"nodeMetrics,omitempty"`
	Waiting     string                        `json:"waitingForRoom,omitempty"`
}

// runStatusOf is the RunStatus of nodes as Backend.RunStatus returns them.
func runStatusOf(nodes map[string]coord.NodeStatus) RunStatus {
	st := RunStatus{Nodes: nodes}
	for id, n := range nodes {
		if len(n.Metrics) == 0 {
			continue
		}
		if st.NodeMetrics == nil {
			st.NodeMetrics = map[string]map[string]float64{}
		}
		st.NodeMetrics[id] = n.Metrics
	}
	return st
}

// Backend is what the API serves; *coord.Server implements it.
type Backend interface {
	// RunStatus returns every node of a run held in memory; false when the
	// run is not held.
	RunStatus(namespace, runUID string) (map[string]coord.NodeStatus, bool)
	// RunWaiting says why a run that is not held waits to be loaded; ""
	// when it does not wait.
	RunWaiting(namespace, runUID string) string
	// Release drops the run from memory and then, when e is not nil,
	// records that the run has ended and when its data is due (see
	// coord.Server.Release). Idempotent. It returns ctx's error if ctx
	// ends before the run is gone; an error wrapping coord.ErrInvalid
	// refuses e.
	Release(ctx context.Context, namespace, runUID string, e *coord.Ended) error
	// ReplicaFailed charges a counted failure of the pod (slot, attempt) of
	// a parallel node to the batch it held, if any; with start, the pod
	// failed before its worker was ready, and what it holds is released
	// without a charge. See coord.Server.ReplicaFailed for its errors.
	ReplicaFailed(ctx context.Context, namespace, runUID, node string, slot, attempt, exitCode int, message string, start bool) (charged bool, err error)
}

// ReplicaFailure is the body of POST .../nodes/{node}/replica-failures: a
// replica pod that is gone and whose failure counts.
type ReplicaFailure struct {
	Slot     int    `json:"slot"`
	Attempt  int    `json:"attempt"`
	ExitCode int    `json:"exitCode"`
	Message  string `json:"message"`
	// Omitted when false, so that the report of an older operator means
	// what it meant (exit 93).
	Start bool `json:"start,omitempty"` // the pod failed before its worker was ready: release what it holds, charge nothing
}

// ReplicaFailed is the answer to a ReplicaFailure: whether the failure was
// charged to a batch.
type ReplicaFailed struct {
	Charged bool `json:"charged"`
}

var _ Backend = (*coord.Server)(nil)
