package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
	"unicode/utf8"

	"runnel.stream/runnel/rills/internal/rill"
)

const (
	pullMessages = 1000 // the most of one pull
	// The most of one request that names ack IDs. Pub/Sub takes 512 KiB.
	ackIDs   = 1000
	ackBytes = 256 << 10
)

// message is a message as the REST API writes it, in both directions.
type message struct {
	Data        string            `json:"data,omitempty"` // base64
	Attributes  map[string]string `json:"attributes,omitempty"`
	MessageID   string            `json:"messageId,omitempty"`
	PublishTime string            `json:"publishTime,omitempty"`
	OrderingKey string            `json:"orderingKey,omitempty"`
}

type received struct {
	AckID           string  `json:"ackId"`
	Message         message `json:"message"`
	DeliveryAttempt int     `json:"deliveryAttempt"`
}

// row is the row of a message.
type row struct {
	Data            any               `json:"data"`
	MessageID       string            `json:"messageId"`
	Attributes      map[string]string `json:"attributes"`
	PublishTime     string            `json:"publishTime"`
	OrderingKey     *string           `json:"orderingKey"`
	DeliveryAttempt *int              `json:"deliveryAttempt"`
}

// row is the row of r. Its errors quote nothing of the message's content.
func (c *config) row(r *received) (*row, error) {
	data, err := base64.StdEncoding.DecodeString(r.Message.Data)
	if err != nil {
		return nil, errors.New("Pub/Sub's answer has data that is not base64")
	}
	out := &row{MessageID: r.Message.MessageID, Attributes: r.Message.Attributes, PublishTime: r.Message.PublishTime}
	if out.Attributes == nil {
		out.Attributes = map[string]string{}
	}
	if k := r.Message.OrderingKey; k != "" {
		out.OrderingKey = &k
	}
	if n := r.DeliveryAttempt; n != 0 {
		out.DeliveryAttempt = &n
	}
	switch {
	case c.Format == formatBase64:
		out.Data = r.Message.Data
	case !utf8.Valid(data):
		return nil, errors.New("the data is not UTF-8 text: set format: base64")
	case c.Format == formatText:
		out.Data = string(data)
	case len(data) == 0: // null
	case !json.Valid(data):
		return nil, errors.New("the data is not valid JSON: set format to text or base64 if the topic holds other data")
	default:
		out.Data = json.RawMessage(data)
	}
	return out, nil
}

// puller holds the messages of the node: of each only its ID and the ID to
// acknowledge it with.
type puller struct {
	*job
	w *bufio.Writer

	mu   sync.Mutex
	acks []string
	at   map[string]int // message ID to its place in acks

	warned sync.Once
}

func (j *job) pull(ctx context.Context, stdout io.Writer) error {
	p := &puller{job: j, w: bufio.NewWriterSize(&output{ctx: ctx, w: stdout}, 64<<10), at: map[string]int{}}
	j.sofar = "; no message was acknowledged"
	why, err := p.read(ctx)
	if err == nil && ctx.Err() != nil {
		err = context.Cause(ctx) // before the first ack: the rows do not count
	}
	if err != nil {
		p.release(p.acks)
		if j.stop.Err() != nil || errors.Is(err, errTimeout) {
			return err // said by the caller
		}
		return fmt.Errorf("%w%s", err, j.sofar)
	}
	if err := p.acknowledge(); err != nil {
		return err
	}
	j.log("pulled %d messages of %s, %s", len(p.acks), j.cfg.resource, why)
	return nil
}

// read writes a row per message, and flushes them. Meanwhile it keeps the
// messages from being delivered again. Its result says why it stopped.
func (p *puller) read(parent context.Context) (why string, err error) {
	ctx, fail := context.WithCancelCause(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for pause(ctx, p.limits.renew) {
			p.mu.Lock()
			ids := append([]string(nil), p.acks...)
			p.mu.Unlock()
			if err := p.extend(ctx, ids); err != nil {
				fail(err)
				return
			}
		}
	}()
	defer func() {
		// The keeper's error comes first: it is why the rest failed.
		if ctx.Err() != nil && parent.Err() == nil {
			err = context.Cause(ctx)
		}
		fail(nil)
		<-done
	}()
	if why, err = p.messages(ctx); err != nil {
		return "", err
	}
	if err := p.w.Flush(); err != nil {
		return "", p.writing(ctx, err)
	}
	return why, nil
}

func (p *puller) writing(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return fmt.Errorf("writing: %w", err)
}

func (p *puller) messages(ctx context.Context) (why string, err error) {
	// rctx ends when maxSeconds is over too.
	rctx := ctx
	if p.cfg.MaxSeconds > 0 {
		var cancel context.CancelFunc
		rctx, cancel = context.WithTimeout(ctx, time.Duration(p.cfg.MaxSeconds)*time.Second)
		defer cancel()
	}
	empty := 0
	for {
		want := min(pullMessages, p.cfg.MaxMessages-len(p.acks))
		if want == 0 {
			return "up to maxMessages", nil
		}
		// The pull may take its time: pass on what is there.
		if err := p.w.Flush(); err != nil {
			return "", p.writing(ctx, err)
		}
		var got struct {
			ReceivedMessages []received `json:"receivedMessages"`
		}
		// Without returnImmediately, which is deprecated and may answer
		// "none" while there are some: the server waits for a message, and
		// this side ends the waiting.
		err := p.client.call(rctx, p.cfg.path("pull"), map[string]any{"maxMessages": want}, &got, p.limits.pull, true)
		var ce *callError
		switch failed := errors.As(err, &ce); {
		case ctx.Err() != nil:
			return "", context.Cause(ctx)
		case failed && ce.quiet:
			// It waited for a message, and none came.
		case rctx.Err() != nil && len(p.acks) == 0 && failed:
			return "", fmt.Errorf("pulling, until maxSeconds was over: %w", err)
		case rctx.Err() != nil && !p.client.reached.Load():
			return "", errors.New("no connection to Pub/Sub was made before maxSeconds was over")
		case rctx.Err() != nil && err != nil:
			return "until maxSeconds was over", nil
		case err != nil:
			return "", fmt.Errorf("pulling: %w", err)
		}
		fresh, err := p.take(ctx, got.ReceivedMessages)
		if err != nil {
			return "", err
		}
		empty++
		if fresh > 0 {
			empty = 0
		}
		switch {
		case rctx.Err() != nil:
			return "until maxSeconds was over", nil
		case empty >= p.cfg.EmptyPulls:
			return "until no more came", nil
		}
	}
}

// take writes the rows of an answer; fresh is how many it had that this node
// did not have before.
func (p *puller) take(ctx context.Context, got []received) (fresh int, err error) {
	if len(got) == 0 {
		return 0, nil
	}
	ids := make([]string, len(got))
	rows := make([]*received, 0, len(got))
	p.mu.Lock()
	for i := range got {
		r := &got[i]
		ids[i] = r.AckID
		if at, ok := p.at[r.Message.MessageID]; ok {
			// Delivered again: the row is written already, and the newest
			// ack ID is the one that counts.
			p.acks[at] = r.AckID
			continue
		}
		p.at[r.Message.MessageID] = len(p.acks)
		p.acks = append(p.acks, r.AckID)
		rows = append(rows, r)
	}
	p.mu.Unlock()
	// The subscription's own deadline may be as short as 10 s.
	if err := p.extend(ctx, ids); err != nil {
		return 0, err
	}
	for _, r := range rows {
		out, err := p.cfg.row(r)
		if err != nil {
			return 0, fmt.Errorf("message %s: %w", r.Message.MessageID, err)
		}
		b, err := rill.Marshal(out)
		if err != nil {
			return 0, fmt.Errorf("message %s: its row cannot be written as JSON", r.Message.MessageID)
		}
		if _, err := p.w.Write(append(b, '\n')); err != nil {
			return 0, p.writing(ctx, err)
		}
	}
	return len(rows), nil
}

// extend keeps the messages for limits.lease from now. It fails only where
// it will not do better later; else the messages may come twice, which the
// log says once.
func (p *puller) extend(ctx context.Context, ids []string) error {
	err := p.deadline(ctx, ids, max(1, int(p.limits.lease/time.Second)))
	var ce *callError
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return context.Cause(ctx)
	case !errors.As(err, &ce), ce.status == http.StatusUnauthorized, ce.status == http.StatusForbidden, ce.status == http.StatusNotFound:
		return fmt.Errorf("keeping the messages from being delivered again: %w", err)
	}
	p.warned.Do(func() {
		p.log("WARNING: the time to acknowledge the messages could not be extended, so some may be delivered again: %v", err)
	})
	return nil
}

// deadline sets how long, from now, the messages are kept from being
// delivered again. It tries every chunk and gives the first error.
func (p *puller) deadline(ctx context.Context, ids []string, seconds int) error {
	var first error
	for _, some := range chunks(ids) {
		err := p.client.call(ctx, p.cfg.path("modifyAckDeadline"), map[string]any{"ackIds": some, "ackDeadlineSeconds": seconds},
			&struct{}{}, p.limits.request, false)
		if err != nil && first == nil {
			first = err
		}
		var ce *callError
		if err != nil && (!errors.As(err, &ce) || ce.status != http.StatusBadRequest) {
			break // it would fail for the others too
		}
	}
	return first
}

// release gives messages back, to be delivered again at once, also when the
// node was stopped.
func (p *puller) release(ids []string) {
	if len(ids) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(p.stop), p.limits.release)
	defer cancel()
	if err := p.deadline(ctx, ids, 0); err != nil {
		p.log("the %d messages could not all be given back: Pub/Sub delivers them again within %v", len(ids), p.limits.lease)
		return
	}
	p.log("gave %d messages back to %s, to be delivered again", len(ids), p.cfg.resource)
}

// acknowledge acknowledges all messages. The output of a node that fails is
// thrown away. So once a message may be acknowledged, the node fails no more:
// what is left is delivered again, which loses nothing.
//
// It goes on when timeoutMs is over, and ends when the node is stopped, whose
// output does not count.
func (p *puller) acknowledge() error {
	done, some := 0, false // some: messages may be acknowledged
	var trouble error
	all := chunks(p.acks)
	for i, ids := range all {
		var err error
		if err = context.Cause(p.stop); err == nil {
			err = p.client.call(p.stop, p.cfg.path("acknowledge"), map[string]any{"ackIds": ids}, &struct{}{}, p.limits.request, false)
		}
		if err == nil {
			done, some = done+len(ids), true
			continue
		}
		if p.stop.Err() != nil {
			var rest []string
			for _, ids := range all[i:] {
				rest = append(rest, ids...)
			}
			p.release(rest)
			if some {
				p.log("WARNING: stopped after %d of %d messages were acknowledged: those do not come again", done, len(p.acks))
			}
			return err
		}
		var ce *callError
		failed := errors.As(err, &ce)
		// With exactly-once delivery this is the answer when some of the IDs
		// are too old; the others are acknowledged.
		partly := failed && ce.status == http.StatusBadRequest
		if !some && !partly && (!failed || !ce.maybe) {
			p.release(p.acks)
			return fmt.Errorf("acknowledging, after all rows were written: %w; no message was acknowledged", err)
		}
		some = true
		if trouble == nil {
			trouble = err
		}
		if !partly {
			break
		}
	}
	if trouble != nil {
		p.log("WARNING: only %d of %d messages are known to be acknowledged. Their rows are all passed on, and the others may be delivered again: %v", done, len(p.acks), trouble)
	}
	return nil
}

// chunks divides ack IDs into what one request takes.
func chunks(ids []string) [][]string {
	var out [][]string
	from, size := 0, 0
	for i, id := range ids {
		if i > from && (i-from == ackIDs || size+len(id)+3 > ackBytes) {
			out = append(out, ids[from:i])
			from, size = i, 0
		}
		size += len(id) + 3 // quotes and a comma
	}
	if from < len(ids) {
		out = append(out, ids[from:])
	}
	return out
}
