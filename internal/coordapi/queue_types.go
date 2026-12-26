package coordapi

import (
	"errors"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
)

// QueueRecorder is told what the dispatch routes see; *coord.Metrics
// implements it.
type QueueRecorder interface {
	// QueueAttempt counts an attempt of an item of queue that ended with o.
	QueueAttempt(namespace, queue string, o queue.Outcome)
	// QueueStarted records d, the time from an item's push to its first
	// start; callers pass a non-negative d (a clock skew is clamped to 0).
	QueueStarted(namespace, queue string, d time.Duration)
	// QueueItems makes the items gauge of queue report s.
	QueueItems(namespace, queue string, s queue.Stats)
}

// LeaseRequest is the body of POST .../lease: start up to Limit (1..100)
// due items, never more than MaxConcurrent (0..1000) in flight, of the
// Queue whose UID is UID.
type LeaseRequest struct {
	UID           string `json:"uid"`
	MaxConcurrent int    `json:"maxConcurrent"`
	Limit         int    `json:"limit"`
}

// LeaseAnswer is the answer to a LeaseRequest: the attempts started, and
// how many are in flight after them.
type LeaseAnswer struct {
	Leased  []queue.Attempt `json:"leased"`
	Running int             `json:"running"`
}

// FinishRequest is the body of POST .../finish: how attempt Attempt of
// item ID, in its life Life, of the Queue whose UID is UID ended, and what
// follows (see queue.Finish). RetryAfter and Keep are Go duration strings ("40s"),
// empty for zero; neither may be negative.
type FinishRequest struct {
	UID        string        `json:"uid"`
	ID         string        `json:"id"`
	Life       string        `json:"life"` // queue.Attempt.Life of the attempt; required
	Attempt    int           `json:"attempt"`
	Outcome    queue.Outcome `json:"outcome"`
	Message    string        `json:"message,omitempty"`
	RetryAfter string        `json:"retryAfter,omitempty"`
	Final      bool          `json:"final,omitempty"`
	Keep       string        `json:"keep,omitempty"`
}

// RunningAnswer is one page of the attempts in flight; Next, when not
// empty, is the after of the next page.
type RunningAnswer struct {
	Attempts []queue.Attempt `json:"attempts"`
	Next     string          `json:"next"`
}

// The calls of a QueueClient, as an Observer names them.
const (
	CallQueueLease   = "queue_lease"
	CallQueueFinish  = "queue_finish"
	CallQueueRunning = "queue_running"
	CallQueueStats   = "queue_stats"
)

// ErrQueueChanged is the answer (412) to a dispatch call whose uid is not
// the UID of the Queue the coordinator sees under that name: the Queue was
// deleted and made again, or the caller's view is stale.
var ErrQueueChanged = errors.New("coordapi: the queue's uid is not the one the coordinator sees") // 412

// The limits of a dispatch request.
const (
	maxDispatchBody     = 1 << 20 // a request body
	maxLeaseConcurrent  = 1000    // LeaseRequest.MaxConcurrent
	maxLeaseLimit       = 100     // LeaseRequest.Limit
	runningPageSize     = 100     // the attempts of one RunningAnswer
	maxDispatchNameSize = 63      // a namespace or queue: a DNS label
)

// errorBody is the JSON body of a dispatch route's error answer; Reason
// tells apart the 404s the client must tell apart.
type errorBody struct {
	Error  string `json:"error"`
	Reason string `json:"reason,omitempty"`
}

// The reasons of a 404.
const (
	reasonNoQueue = "no_queue"
	reasonNoItem  = "no_item"
)

// queuePath is the route of a queue's dispatch calls; client and server
// both build it here. The client passes path-escaped values, the server
// pattern wildcards.
func queuePath(namespace, name string) string {
	return names.DispatchAPIPrefix + "/namespaces/" + namespace + "/queues/" + name
}
