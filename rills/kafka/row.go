package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"

	"runnel.stream/runnel/rills/internal/rill"
)

// message is the row of a message.
type message struct {
	Topic     string         `json:"topic"`
	Partition int32          `json:"partition"`
	Offset    int64          `json:"offset"`
	Timestamp string         `json:"timestamp"`
	Key       any            `json:"key"`
	Value     any            `json:"value"`
	Headers   map[string]any `json:"headers"`
}

// pieceSize is how much of a string is made JSON at a time.
const pieceSize = 32 << 10

// write writes the row and a line end: what rill.Marshal makes of m, but
// large strings go out in pieces. JSON can write a byte as six, and
// encoding/json makes the whole row in memory, in ever larger buffers.
func (m *message) write(w *bufio.Writer) error {
	head, err := rill.Marshal(struct {
		Topic     string `json:"topic"`
		Partition int32  `json:"partition"`
		Offset    int64  `json:"offset"`
		Timestamp string `json:"timestamp"`
	}{m.Topic, m.Partition, m.Offset, m.Timestamp})
	if err != nil {
		return err
	}
	// w keeps its first error, for the last write here.
	w.Write(head[:len(head)-1])
	w.WriteString(`,"key":`)
	if err := put(w, m.Key); err != nil {
		return err
	}
	w.WriteString(`,"value":`)
	if err := put(w, m.Value); err != nil {
		return err
	}
	w.WriteString(`,"headers":{`)
	for i, k := range slices.Sorted(maps.Keys(m.Headers)) {
		if i > 0 {
			w.WriteByte(',')
		}
		if err := put(w, k); err != nil {
			return err
		}
		w.WriteByte(':')
		if err := put(w, m.Headers[k]); err != nil {
			return err
		}
	}
	_, err = w.WriteString("}}\n")
	return err
}

// put writes a value of a row as JSON.
func put(w *bufio.Writer, v any) error {
	switch v := v.(type) {
	case nil:
		_, err := w.WriteString("null")
		return err
	case string:
		w.WriteByte('"')
		for len(v) > 0 {
			n := min(len(v), pieceSize)
			for n < len(v) && !utf8.RuneStart(v[n]) {
				n-- // a character stays whole
			}
			b, err := rill.Marshal(v[:n])
			if err != nil {
				return err
			}
			w.Write(b[1 : len(b)-1])
			v = v[n:]
		}
		return w.WriteByte('"')
	case json.RawMessage:
		// On one line, whatever the message had.
		b := bytes.NewBuffer(make([]byte, 0, len(v)))
		if err := json.Compact(b, v); err != nil {
			return err
		}
		_, err := w.Write(b.Bytes())
		return err
	case notText:
		w.WriteString(`{"base64":`)
		if err := put(w, v.Base64); err != nil {
			return err
		}
		return w.WriteByte('}')
	case []any:
		for i, e := range v {
			w.WriteByte("[,"[min(i, 1)])
			if err := put(w, e); err != nil {
				return err
			}
		}
		return w.WriteByte(']')
	}
	return errors.New("a row has a value of an unknown kind")
}

// size is the bytes of rec's key, value and headers.
func size(rec *kgo.Record) int {
	n := len(rec.Key) + len(rec.Value)
	for _, h := range rec.Headers {
		n += len(h.Key) + len(h.Value)
	}
	return n
}

// row is the row of rec. Its errors quote nothing of the message.
func (c *config) row(rec *kgo.Record) (*message, error) {
	if size(rec) > maxMessage {
		return nil, errMessage
	}
	m := &message{Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset,
		// Format, since a time.Time beyond the year 9999 has no JSON.
		Timestamp: rec.Timestamp.UTC().Format(time.RFC3339Nano), Headers: headers(rec.Headers)}
	var err error
	if m.Key, err = field("key", c.KeyFormat, rec.Key); err != nil {
		return nil, err
	}
	if m.Value, err = field("value", c.ValueFormat, rec.Value); err != nil {
		return nil, err
	}
	return m, nil
}

// field is the key or value b as the row holds it; null for none.
func field(name, format string, b []byte) (any, error) {
	if b == nil {
		return nil, nil
	}
	switch format {
	case formatBase64:
		return base64.StdEncoding.EncodeToString(b), nil
	case formatText:
		if !utf8.Valid(b) {
			return nil, errors.New("the " + name + " is not UTF-8 text: set " + name + "Format: base64")
		}
		return string(b), nil
	}
	if !utf8.Valid(b) || !json.Valid(b) {
		return nil, errors.New("the " + name + " is not valid JSON: set " + name + "Format to text or base64 if the topic holds other data")
	}
	return json.RawMessage(b), nil
}

// notText is a header value that is not UTF-8.
type notText struct {
	Base64 string `json:"base64"`
}

// headers is a message's headers by key. One that is there several times
// has an array of its values, in their order.
func headers(hs []kgo.RecordHeader) map[string]any {
	values := map[string][]any{}
	for _, h := range hs {
		var v any // null
		switch {
		case h.Value == nil:
		case utf8.Valid(h.Value):
			v = string(h.Value)
		default:
			v = notText{base64.StdEncoding.EncodeToString(h.Value)}
		}
		k := strings.ToValidUTF8(h.Key, "\uFFFD")
		values[k] = append(values[k], v)
	}
	out := make(map[string]any, len(values))
	for k, vs := range values {
		out[k] = vs
		if len(vs) == 1 {
			out[k] = vs[0]
		}
	}
	return out
}
