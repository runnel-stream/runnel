package queueapi

import (
	"encoding/json"
	"time"

	"runnel.stream/runnel/internal/queue"
)

// Recorder counts what the queue API does; *coord.Metrics implements it.
type Recorder interface {
	// QueuePush counts n items of one push answered result.
	QueuePush(namespace, queue, result string, n int)
	// QueueRefused counts a request refused because no slot was free.
	QueueRefused(namespace, queue string)
}

// Options are the limits and hooks of NewHandler.
type Options struct {
	// MaxInFlight and MaxInFlightNamespace cap the requests doing store
	// work at once in one handler, in all and for one namespace; zero
	// means 32 and 8. A push reads its body while it holds its slot, and
	// holds about three copies of it at most (the body, the items' params,
	// the encoder's buffers), so pushes take at most about MaxInFlight ×
	// 3 × 8 MiB of memory: some 768 MiB with the defaults.
	MaxInFlight, MaxInFlightNamespace int
	// Logf reports server errors with their causes; nil is silent.
	Logf func(string, ...any)
	// Recorder counts pushes and refusals; nil counts nothing.
	Recorder Recorder
}

// ItemView is an item as the API shows it: in a listing without its
// history, alone with it.
type ItemView struct {
	ID       string          `json:"id"`
	Key      string          `json:"key,omitempty"`
	Params   json.RawMessage `json:"params"`
	State    queue.State     `json:"state"`
	PushedAt time.Time       `json:"pushedAt"`
	Attempt  int             `json:"attempt,omitempty"`
	Try      int             `json:"try,omitempty"`
	Run      string          `json:"run,omitempty"`
	Message  string          `json:"message,omitempty"`
	History  []queue.Event   `json:"history,omitempty"`
}

// viewOf is v as the API shows it, with its history when history is set.
func viewOf(v queue.View, history bool) ItemView {
	iv := ItemView{ID: v.Item.ID, Key: v.Item.Key, Params: v.Item.Params, State: v.State, PushedAt: v.Item.PushedAt,
		Attempt: v.Attempt, Try: v.Try, Run: v.Run, Message: v.Message}
	if history {
		iv.History = v.Events
	}
	return iv
}

// listAnswer is the answer of GET /items.
type listAnswer struct {
	Items []ItemView `json:"items"`
	Next  string     `json:"next"`
}

// errorBody is the body of every error answer. Reason tells a client the
// errors it must tell apart: a missing queue from a missing item, a wrong
// state from a conflict.
type errorBody struct {
	Error  string `json:"error"`
	Reason string `json:"reason,omitempty"`
}

// The reasons of an errorBody.
const (
	reasonNoQueue    = "no_queue"
	reasonNoItem     = "no_item"
	reasonWrongState = "wrong_state"
	reasonConflict   = "conflict"
)

// pushLine is one line of a push's body; unknown fields are refused.
type pushLine struct {
	Key    *string         `json:"key"`
	Params json.RawMessage `json:"params"`
}

// pushWire is a PushItem as the client sends it: no params, no member.
type pushWire struct {
	Key    string          `json:"key,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
}

// Limits of a request.
const (
	maxPushBytes = 8 << 20 // the body of a push
	defaultLimit = 100     // items of a listing page
	maxLimit     = 1000
	maxAfter     = 1024 // bytes of a listing's after token
)
