// Package shim wraps an ordinary process: its stdout carries data and its
// stderr may carry control messages as JSON lines.
package shim

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
)

// Control message kinds.
const (
	KindLog        = "log"
	KindMetric     = "metric"
	KindRoute      = "route"
	KindCheckpoint = "checkpoint"
	// KindBatch is a worker-mode program's acknowledgement of a batch, in
	// a parallel node's replica only.
	KindBatch = names.ControlBatch
	// KindReady is a worker's announcement that its set-up is done
	// ({"runnel":"ready"}); it counts only in a worker-mode replica whose
	// node declares announcesReady (Options.AnnouncesReady), and is
	// ignored everywhere else.
	KindReady = names.ControlReady // {"runnel":"ready"}
)

// Count is an amount of stream given either in bytes or in LF-terminated
// lines. Exactly one field is set.
type Count struct {
	Bytes *uint64 `json:"bytes"`
	Lines *uint64 `json:"lines"`
}

// Control is one parsed control message.
type Control struct {
	Kind  string          // "log" | "metric" | "route" | "checkpoint" | "batch" | "ready"
	Port  string          // route
	Count                 // route: how much of the next unclaimed stdout
	In    *Count          // checkpoint (absent for extractors), batch
	Out   *Count          // checkpoint, batch
	State json.RawMessage // checkpoint
	// metric is a metric message's name, kind and value; not ok when it has
	// no string name, no kind of names.ExtCounter or names.ExtGauge, or no
	// finite number value. Such a message is still a valid control message,
	// passed to stderr; only its value is dropped (and counted).
	metric metricMsg
	// log is a log message's level and message, for the run's history.
	log logMsg
	Raw json.RawMessage // whole object, for every kind
}

// logMsg is what the shim reads of a log message: its "level" and "msg"
// when they are strings ("" and not hasMsg otherwise).
type logMsg struct {
	level  string
	msg    string
	hasMsg bool
}

// metricMsg is what the shim reads of a metric message.
type metricMsg struct {
	ok    bool
	name  []byte // unescaped; not reduced
	kind  string // names.ExtCounter or names.ExtGauge
	value float64
}

// ErrBadControl reports a JSON object carrying the control key that is not a
// valid control message. Returned errors wrap it with the reason.
var ErrBadControl = errors.New("shim: bad control message")

var errUnknownKind = errors.New("unknown kind")

// batchFieldError is a malformed batch message: only a replica reads its
// fields; for any other node it is an unknown kind whatever its fields.
type batchFieldError struct{ error }

func (e batchFieldError) Unwrap() error { return e.error }

// isBatchMessage reports whether err is about a batch message, valid or not.
func isBatchMessage(err error) bool {
	var bf batchFieldError
	return errors.As(err, &bf)
}

// ParseLine classifies one stderr line, given without its trailing newline
// (a trailing "\r" is tolerated). It returns (zero, false, nil) for a plain
// log line, (c, true, nil) for a valid control message, and
// (zero, true, err) with errors.Is(err, ErrBadControl) for a JSON object whose
// control key is a string but which is otherwise malformed.
func ParseLine(line []byte) (Control, bool, error) {
	line = bytes.TrimSpace(line)
	if len(line) == 0 || line[0] != '{' {
		return Control{}, false, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(line, &fields); err != nil {
		return Control{}, false, nil
	}
	raw, ok := fields[names.ControlKey]
	if !ok || len(raw) == 0 || raw[0] != '"' {
		return Control{}, false, nil // control key absent or not a string
	}
	var kind string
	if err := json.Unmarshal(raw, &kind); err != nil {
		return Control{}, false, nil
	}
	c, err := parseControl(kind, fields)
	if err != nil {
		return Control{}, true, fmt.Errorf("%w: %q: %w", ErrBadControl, kind, err)
	}
	c.Raw = bytes.Clone(line)
	return c, true, nil
}

func parseControl(kind string, fields map[string]json.RawMessage) (Control, error) {
	c := Control{Kind: kind}
	switch kind {
	case KindLog:
		_ = json.Unmarshal(fields["level"], &c.log.level)
		c.log.hasMsg = json.Unmarshal(fields["msg"], &c.log.msg) == nil && len(fields["msg"]) > 0 && fields["msg"][0] == '"'
		return c, nil
	case KindReady:
		return c, nil
	case KindMetric:
		c.metric = parseMetric(fields)
		return c, nil
	case KindRoute:
		raw, ok := fields["port"]
		if !ok || json.Unmarshal(raw, &c.Port) != nil || c.Port == "" {
			return Control{}, errors.New("port must be a non-empty string")
		}
		count, err := parseCount(fields)
		if err != nil {
			return Control{}, err
		}
		if (count.Bytes != nil && *count.Bytes == 0) || (count.Lines != nil && *count.Lines == 0) {
			return Control{}, errors.New("count must be positive")
		}
		c.Count = count
		return c, nil
	case KindCheckpoint:
		raw, ok := fields["out"]
		if !ok {
			return Control{}, errors.New("out is required")
		}
		out, err := parseCountObject(raw)
		if err != nil {
			return Control{}, fmt.Errorf("out: %w", err)
		}
		c.Out = &out
		if raw, ok := fields["in"]; ok {
			in, err := parseCountObject(raw)
			if err != nil {
				return Control{}, fmt.Errorf("in: %w", err)
			}
			c.In = &in
		}
		if raw, ok := fields["state"]; ok {
			if len(raw) > stream.MaxStateBytes {
				return Control{}, fmt.Errorf("state exceeds %d bytes", stream.MaxStateBytes)
			}
			c.State = raw
		}
		return c, nil
	case KindBatch:
		for _, f := range []struct {
			key string
			dst **Count
		}{{"in", &c.In}, {"out", &c.Out}} {
			raw, ok := fields[f.key]
			if !ok {
				return Control{}, batchFieldError{fmt.Errorf("%s is required", f.key)}
			}
			n, err := parseCountObject(raw)
			if err != nil {
				return Control{}, batchFieldError{fmt.Errorf("%s: %w", f.key, err)}
			}
			*f.dst = &n
		}
		return c, nil
	default:
		return Control{}, errUnknownKind
	}
}

// parseMetric reads the name, kind and value of a metric message; other
// members are ignored. The line is valid JSON already, so each member is
// read without a decoder where that is exact: a kind compared as it is
// written, a number parsed as written (a string or other value does not
// parse), a name without escapes taken between its quotes.
func parseMetric(fields map[string]json.RawMessage) metricMsg {
	var m metricMsg
	switch string(fields["kind"]) {
	case `"` + names.ExtCounter + `"`:
		m.kind = names.ExtCounter
	case `"` + names.ExtGauge + `"`:
		m.kind = names.ExtGauge
	default:
		return metricMsg{}
	}
	v, err := strconv.ParseFloat(string(fields["value"]), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return metricMsg{}
	}
	m.value = v
	raw := fields["name"]
	switch {
	case len(raw) < 2 || raw[0] != '"':
		return metricMsg{}
	case bytes.IndexByte(raw, '\\') < 0:
		m.name = raw[1 : len(raw)-1]
	default:
		var name string
		if json.Unmarshal(raw, &name) != nil {
			return metricMsg{}
		}
		m.name = []byte(name)
	}
	m.ok = true
	return m
}

func parseCountObject(raw json.RawMessage) (Count, error) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return Count{}, errors.New("must be an object")
	}
	return parseCount(fields)
}

// parseCount reads exactly one of "bytes"/"lines" as a non-negative JSON
// integer; floats, exponents, strings, null and negatives are rejected.
func parseCount(fields map[string]json.RawMessage) (Count, error) {
	var c Count
	for _, f := range []struct {
		key string
		dst **uint64
	}{{"bytes", &c.Bytes}, {"lines", &c.Lines}} {
		key, dst := f.key, f.dst
		raw, ok := fields[key]
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(string(raw), 10, 64)
		if err != nil {
			return Count{}, fmt.Errorf("%s must be a non-negative integer", key)
		}
		*dst = &n
	}
	if (c.Bytes == nil) == (c.Lines == nil) {
		return Count{}, errors.New("exactly one of bytes or lines is required")
	}
	return c, nil
}
