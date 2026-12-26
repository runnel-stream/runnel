// Package notify builds the webhook deliveries of a Notifier: the Slack and
// JSON bodies, their signature and headers, which outcomes are retried and
// after how long, and (egress.go) the only client allowed to send them.
// It holds no state and reads no clock: callers pass the times.
package notify

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/types"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
)

// Format is the body posted.
type Format string

const (
	FormatSlack Format = "slack"
	FormatJSON  Format = "json"
)

// Event is what a delivery reports: a Run that failed or succeeded, or a
// test the console asked for.
type Event string

const (
	EventFailed    Event = "failed"
	EventSucceeded Event = "succeeded"
	EventTest      Event = "test"
)

const (
	// Version is the JSON body's version field.
	Version = 1
	// MaxMessageRunes caps a run or node message in a body.
	MaxMessageRunes = 2000
	// MaxFailedNodes caps a body's failedNodes; the rest are counted in
	// moreFailedNodes.
	MaxFailedNodes = 20
	// MaxTries is how many times a delivery is tried before giving up.
	MaxTries = 5
	// TryTimeout bounds one try, connect to last byte.
	TryTimeout = 10 * time.Second
)

// Waits are the waits between tries: Waits[i] follows failed try i+1.
var Waits = [MaxTries - 1]time.Duration{10 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute}

// RunInfo is the run part of a JSON body. Times are RFC 3339 in UTC.
type RunInfo struct {
	Name       string `json:"name"`
	UID        string `json:"uid"`
	Pipeline   string `json:"pipeline"`
	Phase      string `json:"phase"`
	Message    string `json:"message"`
	StartedAt  string `json:"startedAt"`
	FinishedAt string `json:"finishedAt"`
	StartedVia string `json:"startedVia"`
	Schedule   string `json:"schedule,omitempty"`
	Queue      string `json:"queue,omitempty"`
	Item       string `json:"item,omitempty"`
}

// FailedNode is a node that ended Failed.
type FailedNode struct {
	ID      string `json:"id"`
	Message string `json:"message"`
}

// Payload is what one delivery says; Body renders it in a Format.
type Payload struct {
	Version     int          `json:"version"`
	Event       Event        `json:"event"`
	Project     string       `json:"project"`
	Environment string       `json:"environment"`
	Run         *RunInfo     `json:"run,omitempty"`
	FailedNodes []FailedNode `json:"failedNodes"` // never null
	// MoreFailedNodes counts the failed nodes past MaxFailedNodes.
	MoreFailedNodes int `json:"moreFailedNodes,omitempty"`
	// Notifier names the Notifier, for the Slack test text only.
	Notifier string `json:"-"`
}

func rfc3339(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// PayloadOf is the payload reporting run as ev. ended is the time the
// caller first saw the Run ended, used when it has no completionTime;
// startedAt falls back to the creation time when it has no startTime.
func PayloadOf(run *v1alpha1.Run, project, environment string, ev Event, ended time.Time) Payload {
	sb := history.StartedByOf(run)
	started := run.CreationTimestamp.Time
	if run.Status.StartTime != nil {
		started = run.Status.StartTime.Time
	}
	finished := ended
	if run.Status.CompletionTime != nil {
		finished = run.Status.CompletionTime.Time
	}
	failed, more := []FailedNode{}, 0
	for _, n := range run.Status.Nodes {
		switch {
		case n.Phase != v1alpha1.NodeFailed:
		case len(failed) == MaxFailedNodes:
			more++
		default:
			failed = append(failed, FailedNode{ID: n.ID, Message: Cut(n.Message, MaxMessageRunes)})
		}
	}
	return Payload{
		Version:     Version,
		Event:       ev,
		Project:     project,
		Environment: environment,
		Run: &RunInfo{
			Name:       run.Name,
			UID:        string(run.UID),
			Pipeline:   run.Spec.PipelineRef.Name,
			Phase:      string(run.Status.Phase),
			Message:    Cut(run.Status.Message, MaxMessageRunes),
			StartedAt:  rfc3339(started),
			FinishedAt: rfc3339(finished),
			StartedVia: sb.Via,
			Schedule:   sb.Schedule,
			Queue:      sb.Queue,
			Item:       sb.Item,
		},
		FailedNodes:     failed,
		MoreFailedNodes: more,
	}
}

// TestPayload is the payload of a test delivery: no run.
func TestPayload(project, environment, notifier string) Payload {
	return Payload{
		Version:     Version,
		Event:       EventTest,
		Project:     project,
		Environment: environment,
		FailedNodes: []FailedNode{},
		Notifier:    notifier,
	}
}

// Body renders p: Runnel's JSON body, or Slack's {"text": ...}. HTML
// characters are not escaped as <: the Slack text carries its own
// &lt; entities, which must reach Slack as written.
func Body(f Format, p Payload) ([]byte, error) {
	var v any
	switch f {
	case FormatJSON:
		if p.FailedNodes == nil {
			p.FailedNodes = []FailedNode{}
		}
		v = p
	case FormatSlack:
		v = struct {
			Text string `json:"text"`
		}{SlackText(p)}
	default:
		return nil, fmt.Errorf("unknown format %q", f)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

var slackEscaper = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

// slackPlain makes s one plain Slack line: control characters (newlines
// and tabs included), line and paragraph separators and format characters
// (bidi overrides, zero-width) become spaces, and &, <, > become entities, so no
// text from a run can mention a channel or make a link.
func slackPlain(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.In(r, unicode.Zl, unicode.Zp, unicode.Cf) {
			return ' '
		}
		return r
	}, s)
	return slackEscaper.Replace(s)
}

// SlackText is the one line a Slack delivery posts.
func SlackText(p Payload) string {
	if p.Event == EventTest || p.Run == nil {
		return slackPlain(fmt.Sprintf("Runnel test delivery from %s/%s (notifier %s)", p.Project, p.Environment, p.Notifier))
	}
	r := p.Run
	head := fmt.Sprintf("Run %s of %s in %s/%s %s", r.Name, r.Pipeline, p.Project, p.Environment, p.Event)
	if p.Event != EventFailed {
		return slackPlain(head)
	}
	return slackPlain(head+": ") + slackPlain(Cut(r.Message, MaxMessageRunes))
}

// Cut returns s as valid UTF-8 of at most n runes.
func Cut(s string, n int) string {
	s = strings.ToValidUTF8(s, string(utf8.RuneError))
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	i := 0
	for j := range s {
		if i == n {
			return s[:j]
		}
		i++
	}
	return s
}

// Sign is the X-Runnel-Signature of body: "sha256=" and the lower-case
// hex HMAC-SHA256 of body under key.
func Sign(key, body []byte) string {
	mac := hmac.New(sha256.New, key)
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// Headers are the headers of a delivery; X-Runnel-Signature only when key
// is set.
func Headers(ev Event, deliveryID string, key, body []byte) http.Header {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	h.Set("User-Agent", "runnel-notifier/1")
	h.Set("X-Runnel-Event", string(ev))
	h.Set("X-Runnel-Delivery", deliveryID)
	if len(key) > 0 {
		h.Set("X-Runnel-Signature", Sign(key, body))
	}
	return h
}

// DeliveryID is the X-Runnel-Delivery of a Run's delivery to a Notifier:
// the first 32 hex characters of SHA-256 of "<run uid>/<notifier uid>",
// the same on every try, so a receiver can drop repeats.
func DeliveryID(runUID, notifierUID types.UID) string {
	sum := sha256.Sum256([]byte(string(runUID) + "/" + string(notifierUID)))
	return hex.EncodeToString(sum[:16])
}

// TestDeliveryID is the X-Runnel-Delivery of a test delivery.
func TestDeliveryID(token string) string { return "test-" + token }

// Outcome is what follows a try.
type Outcome int

const (
	Delivered Outcome = iota
	Retry
	GiveUp
)

func (o Outcome) String() string {
	switch o {
	case Delivered:
		return "Delivered"
	case Retry:
		return "Retry"
	case GiveUp:
		return "GiveUp"
	}
	return fmt.Sprintf("Outcome(%d)", int(o))
}

// Permanent is an error no retry can fix: a refused address, a bad URL.
type Permanent interface{ Permanent() bool }

// Classify says what follows a try that ended with status or err. An
// error is retried unless it is Permanent; a 2xx is delivered; 408, 425,
// 429 and 5xx are retried; any other status (3xx included: redirects are
// not followed) gives up.
func Classify(status int, err error) Outcome {
	if err != nil {
		var p Permanent
		if errors.As(err, &p) && p.Permanent() {
			return GiveUp
		}
		return Retry
	}
	switch {
	case status >= 200 && status < 300:
		return Delivered
	case status == http.StatusRequestTimeout, status == http.StatusTooEarly,
		status == http.StatusTooManyRequests, status >= 500 && status < 600:
		return Retry
	}
	return GiveUp
}

// NextWait is the wait before the next try after tries failed tries, and
// false once MaxTries have failed. Fewer than one failed try waits 0.
func NextWait(tries int) (time.Duration, bool) {
	switch {
	case tries < 1:
		return 0, true
	case tries >= MaxTries:
		return 0, false
	}
	return Waits[tries-1], true
}
