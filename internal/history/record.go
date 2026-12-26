// Package history holds what Runnel keeps of every Run in the bucket: the
// run record (schema v1), log lines, resource samples, credential mint
// audits and cost points, the keys they are written under, and the builder of a run record
// from a Run. Only the coordinator writes them; the operator, the shim and
// the broker send them to it.
package history

import (
	"encoding/json"
	"time"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/cost"
	"runnel.stream/runnel/internal/history/rec"
)

// SchemaVersion is the V of every record this package builds.
const SchemaVersion = 1

// Phases of a run record.
const (
	PhasePending   = "pending"
	PhaseRunning   = "running"
	PhaseSucceeded = "succeeded"
	PhaseFailed    = "failed"
	PhaseCancelled = "cancelled"
)

// Failure classes of a run record, derived at the end.
const (
	FailureOOM     = "oom"
	FailureTimeout = "timeout"
	FailureError   = "error"
	FailureCascade = "cascade"
	FailureStart   = "start"
)

// Record is one run record. A full record carries PipelineSpec, Resolved
// and Params; a slim one (heartbeats, phase changes) leaves them out. The
// current state of a run is its record with the greatest RecordedAt; its
// heavy fields come from its newest full record.
type Record struct {
	V                  int                     `json:"v"`
	UID                string                  `json:"uid"`
	Name               string                  `json:"name"`
	Namespace          string                  `json:"namespace"`
	Project            string                  `json:"project,omitempty"`
	Environment        string                  `json:"environment,omitempty"`
	Pipeline           string                  `json:"pipeline"`
	PipelineGeneration int64                   `json:"pipelineGeneration,omitempty"`
	Phase              string                  `json:"phase"`
	Message            string                  `json:"message,omitempty"`
	Summary            string                  `json:"summary,omitempty"`
	Params             json.RawMessage         `json:"params,omitempty"`
	Labels             map[string]string       `json:"labels,omitempty"`
	PipelineSpec       *v1alpha1.PipelineSpec  `json:"pipelineSpec,omitempty"`
	Resolved           []v1alpha1.ResolvedNode `json:"resolved,omitempty"`
	StartedBy          StartedBy               `json:"startedBy"`
	// RerunOf and StartNode are reserved for reruns.
	RerunOf      string       `json:"rerunOf,omitempty"`
	StartNode    string       `json:"startNode,omitempty"`
	CreatedAt    *time.Time   `json:"createdAt,omitempty"`
	StartedAt    *time.Time   `json:"startedAt,omitempty"`
	EndedAt      *time.Time   `json:"endedAt,omitempty"`
	RecordedAt   time.Time    `json:"recordedAt"`
	FailureClass string       `json:"failureClass,omitempty"`
	FailedNode   string       `json:"failedNode,omitempty"`
	Nodes        []NodeRecord `json:"nodes,omitempty"`
	// Final is set on the record written at the end.
	Final bool `json:"final"`
	// Full is set on a record that carries PipelineSpec, Resolved and
	// Params.
	Full bool `json:"full"`
}

// StartedBy is what started a run: Via is one of names.StartedVia*; Queue
// and Item for a queue run, ParentRun for a run started by another,
// Schedule for a cron run.
type StartedBy struct {
	Via       string `json:"via"`
	Queue     string `json:"queue,omitempty"`
	Item      string `json:"item,omitempty"`
	ParentRun string `json:"parentRun,omitempty"`
	// Schedule is the Schedule that started a cron run (names.LabelSchedule).
	Schedule string `json:"schedule,omitempty"`
}

// NodeRecord is one node of a run record.
type NodeRecord struct {
	ID          string                `json:"id"`
	Phase       string                `json:"phase"`
	Attempt     int32                 `json:"attempt"`
	Restarts    int32                 `json:"restarts"`
	LastFailure *v1alpha1.NodeFailure `json:"lastFailure,omitempty"`
	InputBytes  *int64                `json:"inputBytes,omitempty"`
	LagBytes    *int64                `json:"lagBytes,omitempty"`
	Ports       []PortRecord          `json:"ports,omitempty"`
	Batches     *v1alpha1.BatchCounts `json:"batches,omitempty"`
	Replicas    *int32                `json:"replicas,omitempty"`
	// Metrics are the node's program metrics: counters summed over its
	// attempts and replicas, gauges their last value.
	Metrics   map[string]float64 `json:"metrics,omitempty"`
	StartedAt *time.Time         `json:"startedAt,omitempty"`
	EndedAt   *time.Time         `json:"endedAt,omitempty"`
	// Message is what the node of a Run that has not ended says now, masked
	// as the run's Message is: for the views of a live Run. It is not part
	// of the stored record.
	Message string `json:"-"`
}

// PortRecord is an output port of a node: its length and whether it is
// sealed.
type PortRecord struct {
	Name   string `json:"name"`
	Bytes  int64  `json:"bytes"`
	Sealed bool   `json:"sealed,omitempty"`
}

// LogLine is one log line of a node attempt (package rec, so that the
// shim's wire frames can carry it).
type LogLine = rec.LogLine

// Sample is one resource reading of a node attempt (package rec).
type Sample = rec.Sample

// GPU is one GPU's reading in a Sample (package rec).
type GPU = rec.GPU

// MaxGPUs is the most GPUs of one Sample.
const MaxGPUs = rec.MaxGPUs

// CostPoint is one minute of one cost line on one machine (package cost,
// which the operator's meter builds them with).
type CostPoint = cost.Point

// Mint is the broker's audit of one credential mint.
type Mint struct {
	TS         time.Time  `json:"ts"`
	Namespace  string     `json:"namespace"`
	Run        string     `json:"run"`
	Node       string     `json:"node"`
	Credential string     `json:"credential"`
	Kind       string     `json:"kind"`
	Expiry     *time.Time `json:"expiry,omitempty"`
	Outcome    string     `json:"outcome"`
}
