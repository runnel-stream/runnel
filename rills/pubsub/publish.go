package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"
	"unicode/utf8"
)

// Pub/Sub's limits on a publish request, and on the one message it may have.
const (
	batchMessages = 1000
	batchBytes    = 10_000_000
	// maxRow bounds a line in memory. A message of 10 MB is longer as JSON
	// or base64.
	maxRow = 64 << 20
)

// batch is the messages of one request.
type batch struct {
	messages    []*message
	size        int // of the request's body
	first, last int // lines of the input
}

// line is a line of the input, or why there is none.
type line struct {
	text []byte
	err  error // io.EOF: the end
}

// publish sends each input row as a message, one request at a time, so that
// the messages of an ordering key stay in the order of the rows.
func (j *job) publish(ctx context.Context, stdin io.Reader) error {
	lines := make(chan line, 16)
	// It ends with ctx, or with a read of stdin that goes on till the end of
	// the program.
	go func() {
		br := bufio.NewReaderSize(stdin, 256<<10)
		for {
			text, err := readLine(br, maxRow)
			select {
			case lines <- line{text, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	sent := 0
	err := j.batches(ctx, lines, &sent)
	if err == nil {
		j.log("published %d messages to %s", sent, j.cfg.resource)
		return nil
	}
	j.sofar = fmt.Sprintf("; %d messages were published before, and a node started again publishes them again", sent)
	switch {
	case j.stop.Err() != nil:
		j.log("stopped: %d messages were published", sent)
		return err
	case errors.Is(err, errTimeout):
		return err // said by the caller
	}
	return fmt.Errorf("%w%s", err, j.sofar)
}

func (j *job) batches(ctx context.Context, lines <-chan line, sent *int) error {
	b := &batch{}
	send := func() error {
		if len(b.messages) == 0 {
			return nil
		}
		if err := j.send(ctx, b); err != nil {
			return err
		}
		*sent += len(b.messages)
		b = &batch{}
		return nil
	}
	var late <-chan time.Time // when a batch that is not full goes
	for n := 1; ; {
		if len(b.messages) == 0 {
			late = nil
		}
		var l line
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-late:
			if err := send(); err != nil {
				return err
			}
			continue
		case l = <-lines:
		}
		if l.err != nil && l.err != io.EOF {
			if errors.Is(l.err, errTooLong) {
				return fmt.Errorf("line %d: %w", n, l.err)
			}
			return fmt.Errorf("reading stdin: %w", l.err)
		}
		if text := bytes.TrimSuffix(bytes.TrimSuffix(l.text, []byte("\n")), []byte("\r")); len(bytes.TrimSpace(text)) > 0 {
			m, err := j.cfg.message(text)
			if err != nil {
				return fmt.Errorf("line %d: %w", n, err)
			}
			size, err := bodySize(m)
			if err != nil {
				return err
			}
			// By the size of the body, which is more than that of the
			// messages in it. One message alone may be longer there.
			if len(b.messages) == batchMessages || len(b.messages) > 0 && b.size+size > batchBytes {
				if err := send(); err != nil {
					return err
				}
			}
			if len(b.messages) == 0 {
				b.first, b.size = n, len(`{"messages":[]}`)
				late = time.After(j.limits.linger)
			}
			b.messages, b.size, b.last = append(b.messages, m), b.size+size, n
		}
		if l.err == io.EOF {
			return send()
		}
		n++
	}
}

func (j *job) send(ctx context.Context, b *batch) error {
	var got struct {
		MessageIDs []string `json:"messageIds"`
	}
	err := j.client.call(ctx, j.cfg.path("publish"), map[string]any{"messages": b.messages}, &got, j.limits.request, false)
	if ctx.Err() != nil && err != nil {
		return context.Cause(ctx)
	}
	where := fmt.Sprintf("lines %d to %d", b.first, b.last)
	if b.first == b.last {
		where = fmt.Sprintf("line %d", b.first)
	}
	if err != nil {
		var ce *callError
		if errors.As(err, &ce) && ce.maybe {
			return fmt.Errorf("publishing %s: %w; they may have been published", where, err)
		}
		return fmt.Errorf("publishing %s: %w", where, err)
	}
	if len(got.MessageIDs) != len(b.messages) {
		return fmt.Errorf("publishing %s: Pub/Sub's answer names %d messages of %d", where, len(got.MessageIDs), len(b.messages))
	}
	return nil
}

// bodySize is the bytes of m in a request's body, with a comma.
func bodySize(m *message) (int, error) {
	small := *m
	small.Data = "" // it needs no escapes
	head, err := json.Marshal(small)
	return len(head) + len(`"data":"",`) + len(m.Data) + 1, err
}

// message is the message of a row. Its errors go on after the line's number
// and quote nothing of the row.
func (c *config) message(text []byte) (*message, error) {
	m := &message{}
	data := text
	if c.dataPath != nil || c.keyPath != nil || c.attrs != nil {
		if !utf8.Valid(text) {
			return nil, errors.New("the row is not valid UTF-8")
		}
		if !json.Valid(text) {
			return nil, errors.New("the row is not JSON, which dataField, attributes and orderingKeyField need")
		}
		if c.dataPath != nil {
			v, _, err := value(text, c.dataPath)
			if err != nil {
				return nil, fmt.Errorf("dataField %s: %w", c.DataField, err)
			}
			data = v
			if c.DataFormat == formatBase64 {
				if data, err = base64.StdEncoding.DecodeString(string(v)); err != nil {
					return nil, fmt.Errorf("dataField %s: the value is not base64", c.DataField)
				}
			}
		}
	}
	size := len(data)
	if c.keyPath != nil {
		v, _, err := value(text, c.keyPath)
		if err == nil && len(v) > maxOrderingKey {
			err = fmt.Errorf("the value has %d bytes, and an ordering key may have %d", len(v), maxOrderingKey)
		}
		if err != nil {
			return nil, fmt.Errorf("orderingKeyField %s: %w", c.OrderingKeyField, err)
		}
		m.OrderingKey = string(v)
		size += len(v)
	}
	for _, a := range c.attrs {
		v, ok, err := value(text, a.path)
		if err == nil && len(v) > maxAttributeValue {
			err = fmt.Errorf("the value has %d bytes, and an attribute may have %d", len(v), maxAttributeValue)
		}
		if err != nil {
			return nil, fmt.Errorf("attribute %s: %w", a.name, err)
		}
		if !ok {
			continue // null
		}
		if m.Attributes == nil {
			m.Attributes = map[string]string{}
		}
		m.Attributes[a.name] = string(v)
		size += len(a.name) + len(v)
	}
	if len(data) == 0 && len(m.Attributes) == 0 {
		return nil, errors.New("the message has neither data nor an attribute, which Pub/Sub does not take")
	}
	if size > batchBytes {
		return nil, fmt.Errorf("the message has %d bytes, and Pub/Sub takes %d", size, batchBytes)
	}
	m.Data = base64.StdEncoding.EncodeToString(data)
	return m, nil
}

// value is what the row has at path, as a message holds it: a string's text,
// and the JSON of anything else. ok is false for null.
func value(row json.RawMessage, path []string) (v []byte, ok bool, err error) {
	raw := bytes.TrimSpace(row)
	for _, step := range path {
		var next json.RawMessage
		found := false
		switch raw[0] {
		case '{':
			var obj map[string]json.RawMessage
			if err := json.Unmarshal(raw, &obj); err != nil {
				return nil, false, errors.New("the row cannot be read")
			}
			next, found = obj[step]
		case '[':
			var arr []json.RawMessage
			if err := json.Unmarshal(raw, &arr); err != nil {
				return nil, false, errors.New("the row cannot be read")
			}
			if i, err := strconv.Atoi(step); err == nil && i >= 0 && i < len(arr) {
				next, found = arr[i], true
			}
		}
		if !found {
			return nil, false, errors.New("the row has no such field")
		}
		raw = bytes.TrimSpace(next)
	}
	switch raw[0] {
	case 'n':
		return nil, false, nil
	case '"':
		if loneSurrogate(raw) {
			return nil, false, errors.New("the value has a \\u escape that is half a character")
		}
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil, false, errors.New("the value cannot be read")
		}
		return []byte(s), true, nil
	}
	var b bytes.Buffer
	if err := json.Compact(&b, raw); err != nil {
		return nil, false, errors.New("the value cannot be read")
	}
	return b.Bytes(), true, nil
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

var errTooLong = fmt.Errorf("the row is more than %d MiB", maxRow>>20)

// readLine reads a line, with its end if it has one. The last one comes with
// io.EOF.
func readLine(br *bufio.Reader, limit int) ([]byte, error) {
	var text []byte
	for {
		part, err := br.ReadSlice('\n')
		if len(text)+len(part) > limit+1 {
			return nil, errTooLong
		}
		text = append(text, part...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return text, err
		}
	}
}
