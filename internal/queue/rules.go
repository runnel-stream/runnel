package queue

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const idBytes = 16

// ItemID is the id of the item pushed with key: the first 16 bytes of the
// key's SHA-256 in lower-case hex, so the same key always names the same
// item.
func ItemID(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:idBytes])
}

// RandomID is the id of an item pushed without a key.
func RandomID() string {
	var b [idBytes]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("queue: no randomness: %v", err))
	}
	return hex.EncodeToString(b[:])
}

// lifeBytes is the size of a life in bytes.
const lifeBytes = 8

// RandomLife names a new life of an item: 8 random bytes in lower-case
// hex.
func RandomLife() string {
	var b [lifeBytes]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("queue: no randomness: %v", err))
	}
	return hex.EncodeToString(b[:])
}

// ValidLife reports whether s has the form of a life: 16 lower-case hex
// characters.
func ValidLife(s string) bool { return isHex(s, 2*lifeBytes) }

// ValidID reports whether s has the form of an item id: 32 lower-case hex
// characters.
func ValidID(s string) bool { return isHex(s, 2*idBytes) }

func isHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// RunName names the Run of an attempt: <queue>-<id>-<attempt>. A queue's
// name is a DNS label, so the name is a DNS subdomain, and naming a Run of
// one attempt twice is impossible.
func RunName(queue, id string, attempt int) string {
	return queue + "-" + id + "-" + strconv.Itoa(attempt)
}

// StateOf is the state an item's history puts it in, and the index entry
// that state calls for, relative to the queue's Root. The entry carries
// the item's life; the events are those of that life. An entry name belongs
// to exactly one event of the item's history (or to the push, seq 0): ready
// and final entries carry the Seq of the event StateOf decides by, a
// running entry the Attempt of the latest started event. A name that is
// once wrong is never right again.
//
// An expired item (its last event is EventExpired) is StateExpired with no
// entry (""): its record is being deleted, and every entry it has is
// stale.
//
// It assumes events sorted by Seq, with Seq filled (from the event's key),
// which is the caller's duty, and that an
// ended event belongs to the latest started one, which the conditional
// create of the next sequence number guarantees. Events of an unknown kind
// are ignored.
func StateOf(item Item, events []Event) (st State, entry string) {
	st, entry = StateWaiting, readyEntry(item.PushedAt, false, item.ID, item.Life, 0)
	for _, e := range events {
		switch e.Kind {
		case EventStarted:
			st, entry = StateRunning, runningEntry(item.ID, item.Life, e.Attempt)
		case EventEnded:
			if e.RetryAt != nil {
				st, entry = StateRetrying, readyEntry(*e.RetryAt, true, item.ID, item.Life, e.Seq)
				continue
			}
			st = StateFailed
			if e.Outcome == OutcomeSucceeded {
				st = StateDone
			}
			entry = finalEntry(st, deleteAfter(e), item.ID, item.Life, e.Seq)
		case EventRequeued:
			st, entry = StateWaiting, readyEntry(e.At, false, item.ID, item.Life, e.Seq)
		case EventDropped:
			st, entry = StateDropped, finalEntry(StateDropped, deleteAfter(e), item.ID, item.Life, e.Seq)
		case EventExpired:
			st, entry = StateExpired, ""
		}
	}
	return st, entry
}

// deleteAfter is when the record of a final event may be deleted; an event
// that does not say is never deleted, lest the item be swept at once and
// its key run again.
func deleteAfter(e Event) time.Time {
	if e.DeleteAfter != nil {
		return *e.DeleteAfter
	}
	return never
}

// ViewOf is an item with its history: its state, its latest attempt and
// run, the attempts since its last requeue, and its latest message. It
// assumes what StateOf assumes.
func ViewOf(item Item, events []Event) View {
	v := View{Item: item, Events: events}
	v.State, _ = StateOf(item, events)
	for _, e := range events {
		switch e.Kind {
		case EventStarted:
			v.Attempt, v.Run = e.Attempt, e.Run
			v.Try++
		case EventEnded:
			v.Message = e.Message
		case EventRequeued:
			v.Try = 0
		}
	}
	return v
}

// Backoff is the wait before the retry that follows failed try: min after
// the first, doubled per further try, at most max.
func Backoff(min, max time.Duration, try int) time.Duration {
	if min <= 0 {
		return 0
	}
	if min >= max {
		return max
	}
	d := min
	for i := 1; i < try; i++ {
		if d > max/2 {
			return max
		}
		d *= 2
	}
	return d
}

// Follows says what follows an attempt that ended with o, the try-th since
// the item was pushed or requeued: a final state, done or failed, or a
// retry. Only a failure of the work, or a timeout, is retried, and only
// while tries remain.
func Follows(o Outcome, try, maxAttempts int) (final bool, st State) {
	switch o {
	case OutcomeSucceeded:
		return true, StateDone
	case OutcomeFailed, OutcomeTimeout:
		if try < maxAttempts {
			return false, StateRetrying
		}
	}
	return true, StateFailed
}

// Truncate makes msg valid UTF-8 of at most MaxMessageBytes, cut on a rune
// boundary.
func Truncate(msg string) string {
	msg = strings.ToValidUTF8(msg, string(utf8.RuneError))
	if len(msg) <= MaxMessageBytes {
		return msg
	}
	i := MaxMessageBytes
	for i > 0 && !utf8.RuneStart(msg[i]) {
		i--
	}
	return msg[:i]
}

// ValidatePush checks an item before it is pushed: a key of at most
// MaxKeyBytes of valid UTF-8, and params that are one JSON object of at
// most MaxParamsBytes whose members have distinct names. The params become
// a Run's spec.params, and decoders disagree on a repeated name; only the
// top level is checked.
func ValidatePush(key string, params []byte) error {
	if len(key) > MaxKeyBytes {
		return fmt.Errorf("queue: key of %d bytes, at most %d allowed", len(key), MaxKeyBytes)
	}
	if !utf8.ValidString(key) {
		return fmt.Errorf("queue: key is not valid UTF-8")
	}
	if len(params) > MaxParamsBytes {
		return fmt.Errorf("queue: params of %d bytes, at most %d allowed", len(params), MaxParamsBytes)
	}
	if !json.Valid(params) {
		return fmt.Errorf("queue: params are not valid JSON")
	}
	if t := bytes.TrimLeft(params, " \t\r\n"); len(t) == 0 || t[0] != '{' {
		return fmt.Errorf("queue: params are not a JSON object")
	}
	if name, ok := repeatedMember(params); ok {
		return fmt.Errorf("queue: params repeat the member %q", name)
	}
	return nil
}

// repeatedMember finds a member name that the top-level object of params,
// valid JSON, repeats.
func repeatedMember(params []byte) (string, bool) {
	dec := json.NewDecoder(bytes.NewReader(params))
	if _, err := dec.Token(); err != nil { // {
		return "", false
	}
	seen := map[string]bool{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return "", false
		}
		name, _ := tok.(string)
		if seen[name] {
			return name, true
		}
		seen[name] = true
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return "", false
		}
	}
	return "", false
}
