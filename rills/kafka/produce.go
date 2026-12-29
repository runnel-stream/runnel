package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"runnel.stream/runnel/rills/internal/rill"
)

// produce sends each input row as a message, and ends once the brokers have
// acknowledged all of them.
func (r *runner) produce(parent context.Context, stdin io.Reader) error {
	cfg := r.cfg
	ctx, fail := context.WithCancelCause(parent)
	defer fail(nil)
	var headers []kgo.RecordHeader
	for _, k := range slices.Sorted(maps.Keys(cfg.Headers)) {
		headers = append(headers, kgo.RecordHeader{Key: k, Value: []byte(cfg.Headers[k])})
	}

	var acked, last atomic.Int64 // last: when the brokers last did something
	last.Store(time.Now().UnixNano())
	go r.watch(ctx, &last, fail)

	lines, sent := 0, int64(0)
	err := rill.Lines(ctx, &input{ctx: ctx, r: stdin}, func() error { return nil }, func(line []byte) error {
		lines++
		line = bytes.TrimSuffix(bytes.TrimSuffix(line, []byte("\n")), []byte("\r"))
		if len(bytes.TrimSpace(line)) == 0 {
			return nil
		}
		key, value, err := cfg.message(line)
		if err != nil {
			return fmt.Errorf("line %d: %w", lines, err)
		}
		if r.client.BufferedProduceRecords() == 0 {
			last.Store(time.Now().UnixNano())
		}
		n := lines
		sent++
		// It waits while too much is not acknowledged yet.
		r.client.Produce(ctx, &kgo.Record{Topic: cfg.Topic, Key: key, Value: value, Headers: headers}, func(_ *kgo.Record, err error) {
			last.Store(time.Now().UnixNano())
			if err != nil {
				// The first failure is the one that counts.
				fail(fmt.Errorf("line %d: the message was not taken: %w", n, r.refused(err)))
				return
			}
			acked.Add(1)
		})
		return nil
	})
	if err == nil && ctx.Err() == nil {
		err = r.client.Flush(ctx)
	}
	if ctx.Err() != nil {
		err = context.Cause(ctx) // also where Lines ended without an error
	}
	if err == nil && acked.Load() != sent {
		err = errors.New("not every message was acknowledged")
	}
	if err != nil {
		r.sofar = fmt.Sprintf("; %d messages were acknowledged before, and a node started again sends them again", acked.Load())
		if errors.Is(err, errTimeout) {
			return err // sofar is added there
		}
		if parent.Err() != nil {
			// A refused broker ends the node with its own error, which
			// says how far it came; only a stop from outside is "stopped".
			var refused *refusedError
			if !errors.As(context.Cause(parent), &refused) {
				r.log("stopped: %d messages were acknowledged", acked.Load())
			}
			return err
		}
		return fmt.Errorf("%w%s", err, r.sofar)
	}
	r.log("sent %d messages to %s", sent, cfg.Topic)
	return nil
}

// refused is err, for which a message was not taken, in plain words.
func (r *runner) refused(err error) error {
	text := explain(err)
	switch {
	case !errors.Is(err, kerr.MessageTooLarge):
		return text
	case r.topicBatch:
		return fmt.Errorf("%w (with its key and headers it may have about %d bytes: the lower of the topic's max.message.bytes and the rill's limit, about 1 MB)", text, r.batch.Load())
	}
	return fmt.Errorf("%w (this message may be larger than the rill's limit, about 1 MB; or the batch of messages it was sent in, of up to 1 MB, is larger than the topic's max.message.bytes, which the rill could not read: allow the user DescribeConfigs on the topic, and it makes its batches smaller)", text)
}

// watch fails the node when messages wait and the brokers acknowledge none
// for too long: the client itself tries for ever.
func (r *runner) watch(ctx context.Context, last *atomic.Int64, fail context.CancelCauseFunc) {
	for pause(ctx, r.stall/20) {
		if r.client.BufferedProduceRecords() > 0 && time.Since(time.Unix(0, last.Load())) > r.stall {
			fail(fmt.Errorf("the brokers acknowledged no message for %v: is the partitions' leader down, or are there fewer in-sync replicas than min.insync.replicas?", r.stall))
			return
		}
	}
}

// message is the key and the value of a row. Its errors go on after the
// line's number and quote nothing of the row.
func (c *config) message(line []byte) (key, value []byte, err error) {
	if c.KeyField == "" && c.ValueField == "" {
		return nil, bytes.Clone(line), nil
	}
	if !utf8.Valid(line) {
		return nil, nil, errors.New("the row is not valid UTF-8")
	}
	var row map[string]json.RawMessage
	if err := json.Unmarshal(line, &row); err != nil || row == nil {
		return nil, nil, errors.New("the row is not a JSON object, which keyField and valueField need")
	}
	if c.KeyField != "" {
		if key, err = bytesOf(row, "keyField", c.KeyField); err != nil {
			return nil, nil, err
		}
	}
	if c.ValueField == "" {
		return key, bytes.Clone(line), nil
	}
	value, err = bytesOf(row, "valueField", c.ValueField)
	return key, value, err
}

// bytesOf is a field of a row as a message holds it: a string's text, nil
// for null, and the JSON of anything else.
func bytesOf(row map[string]json.RawMessage, option, name string) ([]byte, error) {
	raw, ok := row[name]
	switch {
	case !ok:
		return nil, fmt.Errorf("the row has no field %q (%s)", name, option)
	case string(raw) == "null":
		return nil, nil
	case raw[0] == '"':
		if loneSurrogate(raw) {
			return nil, fmt.Errorf("the field %q (%s) has a \\u escape that is half a character", name, option)
		}
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil, fmt.Errorf("the field %q (%s) cannot be read", name, option)
		}
		return []byte(s), nil
	}
	var b bytes.Buffer
	if err := json.Compact(&b, raw); err != nil {
		return nil, fmt.Errorf("the field %q (%s) cannot be read", name, option)
	}
	return b.Bytes(), nil
}

// loneSurrogate tells whether the JSON string raw has an escape such as
// \ud800 without its other half, which Go would read as U+FFFD: two
// different keys could become one.
func loneSurrogate(raw []byte) bool {
	unit := func(at int) (uint64, bool) { // the escape at raw[at:]
		if at+6 > len(raw) || raw[at] != '\\' || raw[at+1] != 'u' {
			return 0, false
		}
		n, err := strconv.ParseUint(string(raw[at+2:at+6]), 16, 16)
		return n, err == nil
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		n, ok := unit(i)
		switch {
		case !ok:
			i++ // the character after the backslash
		case n >= 0xdc00 && n <= 0xdfff:
			return true
		case n >= 0xd800 && n <= 0xdbff:
			if low, ok := unit(i + 6); !ok || low < 0xdc00 || low > 0xdfff {
				return true
			}
			i += 11
		default:
			i += 5
		}
	}
	return false
}
