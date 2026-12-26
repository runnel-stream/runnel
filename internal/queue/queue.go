// Package queue holds what a queue of work items is, independent of where
// it is kept: an item, the events of its history, the object-store key
// layout, the pure rules of an item's life, and Storage, the one interface
// between the queue's logic and its storage.
//
// An item's history is the truth: its state is what its last event says.
// The index entries (ready/, running/, done/, failed/, dropped/) are hints
// that let a reader find the few items needing attention without listing
// them all; StateOf names the entry an item's history calls for.
package queue

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// State is where an item is in its life.
type State string

const (
	StateWaiting  State = "waiting"  // never started, or requeued
	StateRetrying State = "retrying" // an attempt failed; another follows at a time
	StateRunning  State = "running"  // an attempt is in flight
	StateDone     State = "done"     // a run succeeded
	StateFailed   State = "failed"   // set aside
	StateDropped  State = "dropped"  // removed by a person
	// StateExpired is an item whose record a sweep is deleting: its last
	// event is expired. It names no index entry, nothing acts on it, and
	// the storage reports it as no item.
	StateExpired State = "expired"
)

// Outcome is how an attempt ended.
type Outcome string

const (
	OutcomeSucceeded   Outcome = "succeeded"
	OutcomeFailed      Outcome = "failed"
	OutcomeStartFailed Outcome = "start_failed" // the run failed before any pod was created
	OutcomeCancelled   Outcome = "cancelled"    // a person cancelled the run
	OutcomeDeleted     Outcome = "deleted"      // a person deleted the run
	OutcomeTimeout     Outcome = "timeout"      // the run exceeded the queue's itemTimeout
)

// The kinds of an Event.
const (
	EventStarted  = "started"
	EventEnded    = "ended"
	EventRequeued = "requeued"
	EventDropped  = "dropped"
	// EventExpired is written by the sweep that deletes a final item whose
	// time has come, as the conditional create of the next sequence
	// number: of a sweep and a requeue or drop of that item, exactly one
	// writes that number. Nothing follows it.
	EventExpired = "expired"
)

const (
	MaxParamsBytes  = 64 << 10 // an item's params
	MaxKeyBytes     = 512      // an item's key
	MaxMessageBytes = 1024     // the message of an ended attempt
	MaxPushItems    = 1000     // items in one push
)

// The errors of Storage.
var (
	ErrNoItem     = errors.New("queue: no such item")
	ErrWrongState = errors.New("queue: the item is not in a state that allows this")
	ErrConflict   = errors.New("queue: the item changed meanwhile")
	ErrBusy       = errors.New("queue: busy, try again later")
)

// Item is an item as pushed. It never changes after its creation.
type Item struct {
	ID string `json:"id"`
	// Life names this life of the item: the push that created items/<id>
	// chose it at random. A life never returns: after the item is
	// deleted, a push of its key creates another.
	Life     string          `json:"life"`
	Key      string          `json:"key,omitempty"`
	Params   json.RawMessage `json:"params"`
	PushedAt time.Time       `json:"pushedAt"`
}

// Event is one object of an item's history.
type Event struct {
	Seq         int        `json:"-"`
	Kind        string     `json:"kind"` // EventStarted, EventEnded, EventRequeued, EventDropped, EventExpired
	At          time.Time  `json:"at"`
	Attempt     int        `json:"attempt,omitempty"` // started, ended
	Try         int        `json:"try,omitempty"`
	Run         string     `json:"run,omitempty"`
	Outcome     Outcome    `json:"outcome,omitempty"` // ended
	Message     string     `json:"message,omitempty"`
	RetryAt     *time.Time `json:"retryAt,omitempty"`     // ended, when a retry follows
	DeleteAfter *time.Time `json:"deleteAfter,omitempty"` // a final ended, dropped
}

// View is an item with its history and what follows from it.
type View struct {
	Item    Item    `json:"item"`
	State   State   `json:"state"`
	Attempt int     `json:"attempt,omitempty"` // the latest attempt, 0 before the first
	Try     int     `json:"try,omitempty"`     // attempts since the last requeue
	Run     string  `json:"run,omitempty"`     // the latest attempt's run
	Message string  `json:"message,omitempty"` // the latest ended attempt's message
	Events  []Event `json:"events,omitempty"`
}

// Ref names a queue in the store: its namespace and the UID of its Queue.
type Ref struct {
	Namespace, UID string
	// Name is the Queue's name; used only to name Runs — keys use the UID.
	Name string
}

// PushItem is one item of a push.
type PushItem struct {
	// Key names the item: the same key, the same item (ItemID). An empty
	// key means no key: the item gets a RandomID, never ItemID("").
	Key    string          `json:"key,omitempty"`
	Params json.RawMessage `json:"params"`
}

// PushResult answers one item of a push.
type PushResult struct {
	ID     string `json:"id"`
	Result string `json:"result"` // "created", "exists", "busy", "error"
	State  State  `json:"state,omitempty"`
	Error  string `json:"error,omitempty"`
}

// Attempt is an attempt in flight: what its run needs.
type Attempt struct {
	ID string `json:"id"`
	// Life is the life of the item the attempt belongs to; Finish carries
	// it back.
	Life      string          `json:"life,omitempty"`
	Attempt   int             `json:"attempt"`
	Try       int             `json:"try"`
	Run       string          `json:"run"`
	Params    json.RawMessage `json:"params"`
	PushedAt  time.Time       `json:"pushedAt"`
	StartedAt time.Time       `json:"startedAt"`
}

// Finish records how an attempt ended and what follows. Final with an
// outcome other than succeeded sets the item aside; otherwise a retry
// follows RetryAfter from now. Keep is how long a final item is remembered.
// It carries no JSON tags: whoever sends it over the wire does so in a
// request type of its own.
type Finish struct {
	ID string
	// Life is the life of the item the attempt belongs to (Attempt.Life).
	// An attempt of another life than the item's is not this item's any
	// more: ErrConflict. It is required: an empty or malformed life is an
	// error before anything is read or written.
	Life       string
	Attempt    int
	Outcome    Outcome
	Message    string
	RetryAfter time.Duration
	Final      bool
	Keep       time.Duration
}

// Stats counts a queue's items by state.
type Stats struct {
	Waiting       int64     `json:"waiting"`
	Retrying      int64     `json:"retrying"`
	Running       int64     `json:"running"`
	Done          int64     `json:"done"`
	Failed        int64     `json:"failed"`
	Dropped       int64     `json:"dropped"`
	OldestWaiting time.Time `json:"oldestWaiting,omitzero"`
}

// Storage is the one interface between the queue's logic and its storage.
type Storage interface {
	// Push creates the items whose keys are new and reports the state of
	// those that exist.
	Push(ctx context.Context, q Ref, items []PushItem) ([]PushResult, error)
	// Lease starts up to limit due items, never more than maxConcurrent in
	// flight, and reports how many are in flight after it.
	Lease(ctx context.Context, q Ref, maxConcurrent, limit int) (leased []Attempt, running int, err error)
	// Extend keeps a claim alive; the built-in storage does nothing.
	Extend(ctx context.Context, q Ref, a Attempt) error
	Finish(ctx context.Context, q Ref, f Finish) error
	Stats(ctx context.Context, q Ref) (Stats, error)
	Get(ctx context.Context, q Ref, id string) (View, error) // ErrNoItem
	List(ctx context.Context, q Ref, st State, after string, limit int) (page []View, next string, err error)
	Running(ctx context.Context, q Ref, after string, limit int) (page []Attempt, next string, err error)
	// Requeue queues a failed or dropped item again, with a fresh
	// allowance of tries. A repeat whose wish is already met (the item's
	// last event is a requeue) answers nil; any other repeat is judged
	// against the item's state at that moment, like a first call (after
	// the item ran and failed again, it requeues it again). Errors: ErrNoItem,
	// ErrWrongState, ErrConflict (lost two races in a row; the caller may
	// repeat).
	Requeue(ctx context.Context, q Ref, id string) error
	// Drop removes an item that is not running; its record is kept for
	// keep, which must be positive. A repeat whose wish is already met
	// (the item is dropped) answers nil, and its keep is ignored; any
	// other repeat is judged against the item's state at that moment, like
	// a first call (after the item was requeued and finished, it drops it
	// again). Errors: ErrNoItem, ErrWrongState (running),
	// ErrConflict (lost two races in a row; the caller may repeat).
	Drop(ctx context.Context, q Ref, id string, keep time.Duration) error
}
