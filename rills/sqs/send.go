package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"runnel.stream/runnel/rills/internal/rill"
)

// maxBytes is the most a message, and all of one request together, may
// have, attributes included (see SendMessageBatch of the SDK).
const maxBytes = 1 << 20

// outgoing is a message to send.
type outgoing struct {
	line  int
	size  int
	entry types.SendMessageBatchRequestEntry
}

// sender sends messages in batches, one after another: a FIFO queue keeps
// their order.
type sender struct {
	*runner
	batch []outgoing
	size  int
	sent  int
}

// send sends each input row as a message.
func (r *runner) send(ctx context.Context, stdin io.Reader) error {
	s := &sender{runner: r}
	lines := 0
	err := rill.Lines(ctx, &input{ctx: ctx, r: stdin}, func() error { return nil }, func(line []byte) error {
		lines++
		line = bytes.TrimSuffix(bytes.TrimSuffix(line, []byte("\n")), []byte("\r"))
		if len(bytes.TrimSpace(line)) == 0 {
			return nil
		}
		m, err := r.cfg.message(line)
		if err != nil {
			return fmt.Errorf("line %d: %w", lines, err)
		}
		m.line = lines
		if len(s.batch) == batchMax || s.size+m.size > maxBytes {
			if err := s.flush(ctx); err != nil {
				return err
			}
		}
		s.batch, s.size = append(s.batch, m), s.size+m.size
		return nil
	})
	if err == nil {
		err = s.flush(ctx)
	}
	if ctx.Err() != nil {
		err = context.Cause(ctx) // also where Lines ended without an error
	}
	if err != nil {
		text := "; no message was sent before"
		if s.sent > 0 {
			text = fmt.Sprintf("; %d messages were sent before, and a node started again sends them again", s.sent)
		}
		if errors.Is(err, context.Canceled) {
			r.log("stopped%s", text)
		}
		return &sofar{err, text}
	}
	r.log("sent %d messages to %s", s.sent, r.cfg.at.name)
	return nil
}

func (s *sender) flush(ctx context.Context) error {
	batch := s.batch
	s.batch, s.size = nil, 0
	if len(batch) == 0 {
		return nil
	}
	return s.post(ctx, batch)
}

// post sends a batch. The messages of it that the service did not take for
// a reason that may pass are sent again.
func (s *sender) post(ctx context.Context, batch []outgoing) error {
	for try := 0; ; try++ {
		var entries []types.SendMessageBatchRequestEntry
		for i := range batch {
			batch[i].entry.Id = aws.String(strconv.Itoa(i))
			entries = append(entries, batch[i].entry)
		}
		out, err := s.client.SendMessageBatch(ctx, &sqs.SendMessageBatchInput{QueueUrl: &s.queue, Entries: entries})
		if err != nil {
			if strings.HasSuffix(serviceCode(err), "BatchRequestTooLong") && len(batch) > 1 {
				// A limit below maxBytes; nothing was taken.
				if err := s.post(ctx, slices.Clone(batch[:len(batch)/2])); err != nil {
					return err
				}
				return s.post(ctx, slices.Clone(batch[len(batch)/2:]))
			}
			return fmt.Errorf("%s: %s", linesOf(batch), explain(err))
		}
		s.sent += len(out.Successful)
		var again []outgoing
		why := "SQS did not say that it took the message"
		for i := range batch {
			id := strconv.Itoa(i)
			if slices.ContainsFunc(out.Successful, func(e types.SendMessageBatchResultEntry) bool { return aws.ToString(e.Id) == id }) {
				continue
			}
			for _, f := range out.Failed {
				if aws.ToString(f.Id) != id {
					continue
				}
				why = describe(aws.ToString(f.Code), aws.ToString(f.Message))
				if f.SenderFault {
					return fmt.Errorf("line %d: the message was not taken: %s", batch[i].line, why)
				}
			}
			again = append(again, batch[i])
		}
		if len(again) == 0 {
			return nil
		}
		if try == entryTries-1 {
			return fmt.Errorf("line %d: the message was not taken, after %d tries: %s", again[0].line, entryTries, why)
		}
		batch = again
		if !s.pause(ctx, try) {
			return context.Cause(ctx)
		}
	}
}

// linesOf names the lines of a batch.
func linesOf(batch []outgoing) string {
	first, last := batch[0].line, batch[len(batch)-1].line
	if first == last {
		return fmt.Sprintf("line %d: the message was not sent", first)
	}
	return fmt.Sprintf("lines %d to %d: the messages were not sent", first, last)
}

// message is the message of a row. Its errors go on after the line's number
// and quote nothing of the row.
func (c *config) message(line []byte) (outgoing, error) {
	m := outgoing{entry: types.SendMessageBatchRequestEntry{DelaySeconds: int32(c.DelaySeconds)}}
	if !utf8.Valid(line) {
		return m, errors.New("the row is not valid UTF-8")
	}
	body := string(line)
	if c.BodyField != "" || c.GroupIDField != "" || c.DeduplicationIDField != "" || len(c.Attributes) > 0 {
		var row any
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber() // numbers are sent as they were read
		if !json.Valid(line) || dec.Decode(&row) != nil {
			return m, errors.New("the row is not valid JSON, which the config's fields need")
		}
		if c.BodyField != "" {
			v := lookup(row, c.BodyField)
			if v == nil {
				return m, fmt.Errorf("the row has no value at %q (bodyField)", c.BodyField)
			}
			var err error
			if body, _, err = textOf(v); err != nil {
				return m, fmt.Errorf("the value at %q (bodyField) cannot be written as JSON", c.BodyField)
			}
		}
		for _, f := range []struct {
			name, path string
			to         **string
		}{
			{"groupIdField", c.GroupIDField, &m.entry.MessageGroupId},
			{"deduplicationIdField", c.DeduplicationIDField, &m.entry.MessageDeduplicationId},
		} {
			if f.path == "" {
				continue
			}
			id, ok := idOf(lookup(row, f.path))
			if !ok {
				return m, fmt.Errorf("the row has at %q (%s) no id that SQS takes: a number, or 1 to 128 letters, digits and signs of ASCII without spaces", f.path, f.name)
			}
			*f.to = &id
		}
		for name, path := range c.Attributes {
			v := lookup(row, path)
			if v == nil {
				continue
			}
			text, kind, err := textOf(v)
			if err != nil || text == "" || !sendable(text) {
				return m, fmt.Errorf("the value at %q (attributes.%s) is empty or has a character that SQS does not take", path, name)
			}
			if m.entry.MessageAttributes == nil {
				m.entry.MessageAttributes = map[string]types.MessageAttributeValue{}
			}
			m.entry.MessageAttributes[name] = types.MessageAttributeValue{DataType: &kind, StringValue: &text}
			m.size += len(name) + len(kind) + len(text)
		}
	}
	m.entry.MessageBody = &body
	m.size += len(body)
	switch {
	case body == "":
		return m, errors.New("the body is empty, and SQS takes no empty message")
	case m.size > maxBytes:
		return m, fmt.Errorf("the message has %d bytes with its attributes, and SQS takes at most %d", m.size, maxBytes)
	case !sendable(body):
		return m, errors.New("the body has a control character, or U+FFFE or U+FFFF, which SQS does not take")
	}
	return m, nil
}

// sendable tells whether s has only characters that SQS takes.
func sendable(s string) bool {
	return !strings.ContainsFunc(s, func(r rune) bool {
		return r < ' ' && r != '\t' && r != '\n' && r != '\r' || r == 0xfffe || r == 0xffff
	})
}

// textOf is a value of a row as text: a string's own, and the JSON of
// anything else. kind is its data type as a message attribute.
func textOf(v any) (text, kind string, err error) {
	switch v := v.(type) {
	case string:
		return v, "String", nil
	case json.Number:
		return v.String(), "Number", nil
	}
	b, err := rill.Marshal(v)
	return string(b), "String", err
}

// idOf is the group or deduplication id v; false when SQS would refuse it.
func idOf(v any) (string, bool) {
	var id string
	switch v := v.(type) {
	case string:
		id = v
	case json.Number:
		id = v.String()
	}
	return id, len(id) > 0 && len(id) <= 128 && !strings.ContainsFunc(id, func(r rune) bool { return r <= ' ' || r > '~' })
}

// lookup follows a dot path through objects, by key, and arrays, by index;
// a step that does not exist gives nil.
func lookup(v any, path string) any {
	for step := range strings.SplitSeq(path, ".") {
		switch c := v.(type) {
		case map[string]any:
			v = c[step]
		case []any:
			i, err := strconv.Atoi(step)
			if err != nil || i < 0 || i >= len(c) {
				return nil
			}
			v = c[i]
		default:
			return nil
		}
	}
	return v
}
