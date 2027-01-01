// Package coord is the coordinator: it accepts shim connections, appends each
// node output port's bytes to a durable stream log and serves them
// downstream.
package coord

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/trace"

	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// ErrUnavailable marks an Authenticator or Topology error as temporary: the
// answer cannot be checked right now. The session then answers
// ERROR{store}, which the shim retries, instead of ERROR{auth}.
var ErrUnavailable = errors.New("coord: unavailable")

// Identity is who an authenticated connection speaks for. It is the only
// source of the namespace, run and node a session acts on.
type Identity struct {
	Namespace, RunUID, Node string
	Attempt                 int
	// Slot is the replica slot; -1 when the pod has no replica label.
	// Ignored for a node that is not parallel.
	Slot int
	// RunEnded is set by an Authenticator that read the Run for this HELLO
	// and found it in a terminal phase: the HELLO is refused for good,
	// before the run is loaded or anything is written.
	RunEnded bool
}

// Authenticator maps a HELLO token to an Identity. An error wrapping
// ErrUnavailable is temporary; any other error rejects the token.
type Authenticator interface {
	Authenticate(ctx context.Context, token string) (Identity, error)
}

// EdgeRef names the output port a node reads.
type EdgeRef struct {
	Node, Port string
	LagLimit   *uint64 // nil → Config.DefaultLagLimit; 0 = unlimited
}

// NodeSpec describes one node of a run.
type NodeSpec struct {
	ID      string
	Mode    stream.Mode
	Outputs []string // port names in declared order; IDs are 1..n
	Input   *EdgeRef // nil for extractors
	// Parallel is set for a parallel node, whose Mode is then empty.
	Parallel *ParallelSpec
}

// ParallelSpec is how a parallel node takes batches of its input.
type ParallelSpec struct {
	MaxReplicas  int
	BatchBytes   uint64
	Process      string        // batch|worker
	BatchTimeout time.Duration // 0: batches have no time limit
	MaxFailures  int           // stored failure records of one batch at which the node stops leasing; 0: no limit
}

// RunTopology is the DAG of one run.
type RunTopology struct {
	Namespace, RunUID string
	// Run is the Run's name and Pipeline its pipeline's
	// (spec.pipelineRef.name): label values of the run's metrics.
	Run, Pipeline string
	Nodes         []NodeSpec
	// TrimConsumed is the frozen pipeline spec's retention.trimConsumed.
	TrimConsumed bool
	// RecordBytes is how much of the start of every output port a trim
	// keeps (retention.recordBytes, resolved: the API's default applied):
	// a segment, or a parallel node's batch output, that starts below it
	// is never deleted by a trim. 0 keeps nothing (and is what a run that
	// does not trim carries).
	RecordBytes uint64
	// Ended: the run is in a terminal phase. A HELLO that would load it is
	// refused for good.
	Ended bool
}

// Topology looks up a run's DAG. An error wrapping ErrUnavailable is
// temporary.
type Topology interface {
	Get(ctx context.Context, namespace, runUID string) (RunTopology, error)
}

// Ownership tells which coordinator replica owns a run. It is called with
// the namespace and run UID of an authenticated identity, sometimes while
// the Server holds its own lock, so it must not call back into the Server.
type Ownership interface {
	// Owner returns the shim address of the run's owner and whether that is
	// this process; ok is false while the membership is not known yet.
	Owner(namespace, runUID string) (shimAddr string, self, ok bool)
}

// RunInfo is what the retention sweeps learn of a Run by its UID: whether
// a Run of that UID exists, whether it is in a terminal phase, and its
// status.retention.deleteAfter (zero when not recorded).
type RunInfo struct {
	Exists, Terminal bool
	DeleteAfter      time.Time
	// AfterEndSet: the Run's frozen pipeline spec sets retention.afterEnd,
	// so its data is due at DeleteAfter; without it the data is kept.
	AfterEndSet bool
}

// Runs looks Runs up by UID for the retention sweeps.
type Runs interface {
	// ByUID answers from a complete view or fails: an error marks nothing and deletes nothing.
	ByUID(ctx context.Context, namespace, runUID string) (RunInfo, error)
	// ConfirmAbsent asks the source of truth itself, never a cache,
	// whether no Run of that UID exists (in kube mode: an uncached, paged
	// list of the namespace's Runs from the API server). It is called only
	// before the data of a run whose Run ByUID showed absent is deleted.
	// An error deletes nothing.
	ConfirmAbsent(ctx context.Context, namespace, runUID string) (absent bool, err error)
}

// Config configures a Server. Zero fields take defaults in New.
type Config struct {
	Store    objstore.Store
	Prefix   string
	Auth     Authenticator
	Topology Topology
	// Ownership decides which runs this process serves: a HELLO for a run
	// another replica owns is answered REDIRECT, and Reassign evicts the
	// runs that have moved away. Nil: this process owns every run.
	Ownership Ownership
	// Segment tunes the Logs; its Now is also the server's clock. Its Cache
	// is replaced by Cache.
	Segment stream.Options
	// Cache is the process's cache of segments, parts and release records,
	// shared by every run and by the read API; nil: a private cache of the
	// server's that keeps nothing (concurrent reads of one object still
	// share one fetch).
	Cache *segcache.Cache
	// DefaultLagLimit is the lag limit of edges without their own. Zero
	// selects the default 1 << 30 (1 GiB); there is no unlimited setting
	// here: unlimited is expressed per edge with EdgeRef.LagLimit = &0.
	DefaultLagLimit uint64
	// ProducerWindow is how many bytes a producer may be ahead of Durable();
	// default 16 << 20.
	ProducerWindow uint64
	// RunBudget is the memory the runs held at once may reserve, in bytes
	// (RunBudget computes it from a memory limit); a run that does not fit
	// waits (budget.go). 0: no budget.
	RunBudget int64
	// MaxPendingConns caps connections that have not authenticated yet;
	// default 256. Connections beyond it are closed at once.
	MaxPendingConns int
	// Sleep waits between retries of checkpoint writes, input reads and a
	// parallel node's store writes, and for a parallel node's timers (batch
	// age, lease grace, part age), which re-read the clock after each wait;
	// nil waits on a timer. A wait stops early when it is no longer needed,
	// whether or not Sleep has returned.
	Sleep func(time.Duration)
	// IdleEvict evicts a run from memory, as Evict does, once it has had
	// no live session for this long; zero never does. The run is loaded
	// again from the store when a shim connects. It frees runs that end
	// without the operator evicting them, such as deleted ones.
	IdleEvict time.Duration
	// BatchAge is how long the oldest released input byte beyond a parallel
	// node's last cut may wait before a batch shorter than batchBytes is cut
	// for it; default 1 s.
	BatchAge time.Duration
	// BatchLeaseGrace is how long a lease outlives the session that held it,
	// for the replica to reconnect and claim it; default 30 s.
	BatchLeaseGrace time.Duration
	// BatchRefresh is how long a parallel node may commit nothing in this
	// process, while it is not done, before its batches are read from the
	// store again (batch.Refresh), to learn what another coordinator that
	// also held the run did; default 15 s, negative: never.
	BatchRefresh time.Duration
	// StoreBound is what a HELLO may wait on the store in total, while it
	// holds its node's HELLO lock, before it answers ERROR{store}; default
	// 60 s. A smaller bound of a single call still applies.
	StoreBound time.Duration
	// TrimInterval is how often a run's janitor looks for old checkpoints
	// of the checkpoint-mode nodes that stored one since its last look,
	// and, for a run with TrimConsumed, trims the consumed input of its
	// trimmable streams (janitor.trimPass).
	// Zero selects the default, 1 minute; negative: never (a flag that
	// promises "0: never" maps its 0 to a negative value, as
	// --batch-refresh does).
	TrimInterval time.Duration
	// CanTrim reports whether every member of the coordinator membership
	// announces the capability names.CapTrim now (false for an empty
	// membership, and, in the coordinator command with --kube, for a view
	// whose last successful list is a Lease duration old). Old checkpoints are deleted only once it has said so
	// without interruption for TrimSettle (see trimGate): a coordinator of
	// the previous version starts attempts without recording them. Nil:
	// always (a Server built directly, as in tests).
	CanTrim func() bool
	// TrimChanged, when set, returns a channel closed at the next change
	// of what CanTrim reads (member.View.Changed), so that every change is
	// observed, not only those a pass happens to see.
	TrimChanged func() <-chan struct{}
	// TrimSettle is how long CanTrim must have held without interruption;
	// zero selects DefaultTrimSettle of a 15 s Lease and StoreBound (the
	// coordinator command passes DefaultTrimSettle of its own Lease
	// duration); negative: no wait.
	TrimSettle time.Duration
	// Runs is what the retention sweeps ask about Runs; nil: no sweep
	// runs (a Server built directly, as in tests).
	Runs Runs
	// RetentionSweep is how often the fast sweep deletes the objects of
	// the runs that are due (Server.sweepDue); zero selects the default,
	// 10 minutes; negative: never (the flag's 0 maps to a negative value,
	// as --batch-refresh does).
	RetentionSweep time.Duration
	// RetentionAdopt is how often the slow sweep gives the run directories
	// nobody reported an ended object (Server.sweepAdopt), and how long a
	// Run must have been absent, on consecutive passes, before its
	// directory is adopted; zero selects the default, 24 hours; negative:
	// never.
	RetentionAdopt time.Duration
	// RetentionDefault is how long after the slow sweep found it an
	// adopted run is due when nothing records a time for it: a terminal
	// Run whose spec sets afterEnd and that records no deleteAfter. Zero
	// selects the default, 168 hours.
	RetentionDefault time.Duration
	// OwnsNamespace reports whether this process sweeps namespace: the
	// membership's rendezvous hash on the namespace name (false for an
	// empty membership). Nil: every namespace.
	OwnsNamespace func(namespace string) bool
	// Logf logs what an operator should know but nobody is told otherwise,
	// such as a failed deletion of a losing execution's parts; nil
	// discards.
	Logf func(format string, args ...any)
	// Metrics records the process metrics; nil records nothing. New makes
	// its gauges read the Server and chains its segment timing onto
	// Segment.SegmentWritten. The store's calls are recorded only where the
	// caller wraps Store with objstore.Observed(Store, Metrics).
	Metrics *Metrics
	// History writes the run history's log and sample chunks the shims
	// send; nil: a history.Writer of Store and Prefix.
	History *history.Writer
	// Tracer exports a span per session (trace.go) under its attempt's
	// span in its run's trace; nil exports none. It is a tracer of
	// telemetry.Setup, whose provider takes the span ids tracing.Emit
	// gives.
	Tracer trace.Tracer

	// idleSweep overrides how often idle runs are looked for (default
	// idleSweepInterval(IdleEvict)); idleNow is the clock of idle time
	// (default Segment.Now). Settable by tests in this package.
	idleSweep time.Duration
	idleNow   func() time.Time
	// retentionManual turns the retention sweeps' timers off: the test
	// calls the passes. Settable by tests in this package.
	retentionManual bool
	// trimNow is the clock of the trim gate's settle period (default
	// Segment.Now). Settable by tests in this package.
	trimNow func() time.Time

	// historyMergeEvery overrides how often attempts open that long have
	// their logs merged (default defaultHistoryMergeEvery);
	// historyBackoff the first wait between tries of a history write
	// (default defaultHistoryBackoff). Settable by tests in this package.
	historyMergeEvery time.Duration
	historyBackoff    time.Duration
	// historyMergeHook, if set, runs at the start of each merge of an
	// attempt's logs; tests use it to make merges slow.
	historyMergeHook func(ctx context.Context)

	// Timeouts, settable by tests in this package.
	helloTimeout time.Duration // first frame must arrive within; default 10 s
	writeTimeout time.Duration // a peer must drain a frame within; default 30 s
	// watchHook, if set, runs in a watcher between reading Durable and
	// computing the window; tests use it to force interleavings.
	watchHook func(attempt int)
	// writerHook, if set, runs in a session's writer between draining the
	// ordered frames and taking the pending controls; tests use it to widen
	// that moment.
	writerHook func()
	// batchHook, if set, runs at points of a parallel node's commit:
	// "commit" (parts durable, before the marker), "committed" (marker
	// exists) and "released" (port's release record written; port is its
	// index, -1 otherwise), and in replicaLoop before a lease is started
	// ("start"). Tests use it to fail the store or hold a goroutine there.
	batchHook func(event string, port int)
	// trimNoProducerBound drops the producer's bound from the trim point
	// (trimUpTo): prevention switched off, so that a test can watch
	// detection fire. Settable by tests in this package; never otherwise.
	trimNoProducerBound bool
	// supersedeHook, if set, runs in refreshAfterSupersede between the
	// flush and the refresh of a log; tests use it to let the superseded
	// session's own flush run there.
	supersedeHook func()
}

const (
	defaultLagLimit        = 1 << 30
	defaultProducerWindow  = 16 << 20
	defaultMaxPendingConns = 256
	defaultHelloTimeout    = 10 * time.Second
	defaultWriteTimeout    = 30 * time.Second
	defaultBatchAge        = time.Second
	defaultBatchLeaseGrace = 30 * time.Second
	defaultBatchRefresh    = 15 * time.Second
	defaultStoreBound      = 60 * time.Second
	defaultTrimInterval    = time.Minute
	defaultRetentionSweep  = 10 * time.Minute
	defaultRetentionAdopt  = 24 * time.Hour
	defaultRetentionAfter  = 168 * time.Hour
	// maxHelloBytes caps the first frame, read before authentication.
	maxHelloBytes = 64 << 10
)

func (c Config) withDefaults() Config {
	if c.DefaultLagLimit == 0 {
		c.DefaultLagLimit = defaultLagLimit
	}
	if c.ProducerWindow == 0 {
		c.ProducerWindow = defaultProducerWindow
	}
	if c.MaxPendingConns <= 0 {
		c.MaxPendingConns = defaultMaxPendingConns
	}
	if c.Segment.Now == nil {
		c.Segment.Now = time.Now
	}
	if c.Cache == nil {
		c.Cache = segcache.New(0, nil)
	}
	c.Segment.Cache = c.Cache
	if c.idleSweep <= 0 {
		c.idleSweep = idleSweepInterval(c.IdleEvict)
	}
	if c.idleNow == nil {
		c.idleNow = c.Segment.Now
	}
	if c.helloTimeout <= 0 {
		c.helloTimeout = defaultHelloTimeout
	}
	if c.writeTimeout <= 0 {
		c.writeTimeout = defaultWriteTimeout
	}
	if c.BatchAge <= 0 {
		c.BatchAge = defaultBatchAge
	}
	if c.BatchLeaseGrace <= 0 {
		c.BatchLeaseGrace = defaultBatchLeaseGrace
	}
	if c.BatchRefresh == 0 {
		c.BatchRefresh = defaultBatchRefresh
	}
	if c.StoreBound <= 0 {
		c.StoreBound = defaultStoreBound
	}
	if c.TrimInterval == 0 {
		c.TrimInterval = defaultTrimInterval
	}
	if c.RetentionSweep == 0 {
		c.RetentionSweep = defaultRetentionSweep
	}
	if c.RetentionAdopt == 0 {
		c.RetentionAdopt = defaultRetentionAdopt
	}
	if c.RetentionDefault <= 0 {
		c.RetentionDefault = defaultRetentionAfter
	}
	switch {
	case c.TrimSettle == 0:
		c.TrimSettle = DefaultTrimSettle(settleLeaseDuration, c.StoreBound)
	case c.TrimSettle < 0:
		c.TrimSettle = 0
	}
	if c.trimNow == nil {
		c.trimNow = c.Segment.Now
	}
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
	if m := c.Metrics; m != nil {
		next := c.Segment.SegmentWritten
		c.Segment.SegmentWritten = func(d time.Duration) {
			m.segmentWritten(d)
			if next != nil {
				next(d)
			}
		}
	}
	return c
}

// NodeStatus is the coordinator's view of a node's newest attempt.
type NodeStatus struct {
	Attempt   int  `json:"attempt"`
	Connected bool `json:"connected"`
	// Done: the newest attempt ended cleanly, every output port is sealed
	// and, for a node with an input, the attempt sent its input EOS.
	Done      bool           `json:"done"`
	LastError *wire.ErrorMsg `json:"lastError"`
	Ports     []PortStatus   `json:"ports"`
	// InputPosition is the input offset below which the newest attempt has
	// confirmed consumption.
	InputPosition uint64 `json:"inputPosition"`
	// InputError is the newest error reading the input for delivery; empty
	// once a read succeeds.
	InputError string `json:"inputError"`
	// LastCheckpoint is when this process last stored a checkpoint of the
	// node; zero if it has stored none.
	LastCheckpoint time.Time `json:"lastCheckpoint,omitzero"`
	// Parallel is set for a parallel node.
	Parallel *ParallelStatus `json:"parallel,omitempty"`
	// Metrics are the node's program metrics (program.go): counters summed
	// over its attempts and replicas, gauges their last value; nil when
	// none. Server.RunStatus fills them; coordapi carries them in
	// RunStatus.NodeMetrics, not here.
	Metrics map[string]float64 `json:"-"`
}

// ParallelStatus is the batch state of a parallel node.
type ParallelStatus struct {
	Backlog              uint64        `json:"backlog"` // released input no committed batch covers
	Committed            int64         `json:"committed"`
	Running              int64         `json:"running"`
	OldestRunningSeconds int64         `json:"oldestRunningSeconds"`
	Worst                *BatchFailure `json:"worst,omitempty"`     // the batch with the most failures
	Exhausted            *BatchFailure `json:"exhausted,omitempty"` // the batch that reached MaxFailures
	Busy                 []int         `json:"busy"`                // slots that hold a batch
	Connected            []int         `json:"connected"`           // slots with a live session
}

// BatchFailure is a batch of a parallel node and its failures: the one with
// the most (Worst), or the one that reached MaxFailures (Exhausted).
type BatchFailure struct {
	InputOffset uint64 `json:"inputOffset"`
	Failures    int    `json:"failures"`
	Message     string `json:"message"`
}

// PortStatus is one output port's stream state.
type PortStatus struct {
	Name     string `json:"name"`
	Durable  uint64 `json:"durable"`
	Released uint64 `json:"released"`
	Sealed   bool   `json:"sealed"`
	// Trimmed is the stream's trim point: where it now begins, its bytes
	// below deleted once consumed (0: untrimmed).
	Trimmed uint64 `json:"trimmed"`
}

// ValidIdentity reports whether the coordinator accepts id from an
// Authenticator: every name safe (SafeName), an attempt from 1 and a slot
// from -1. A HELLO whose identity is not valid is refused for good
// ("invalid identity").
func ValidIdentity(id Identity) bool {
	return SafeName(id.Namespace) && SafeName(id.RunUID) && SafeName(id.Node) && id.Attempt >= 1 && id.Slot >= -1
}
