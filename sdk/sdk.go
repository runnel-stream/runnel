// Package sdk helps a Go program run as a Runnel node without writing the
// control protocol by hand. It uses the standard library only and does no
// network I/O: a node reads its input on stdin, writes its output on stdout
// and sends control messages as single JSON lines on stderr, and this
// package formats those lines.
//
// A parallel node in worker mode keeps one process for many batches. Its
// shim writes one batch's records to stdin and then waits until the process
// acknowledges them with a "batch" control message. Worker does that: Next
// returns the records one by one and, before it would wait for more input,
// flushes the output written with Write and sends the acknowledgement with
// the counts since the process started. stdin EOF means the node is done;
// the worker then returns from its loop and exits 0. See the example.
// Acknowledge last: write nothing between the acknowledgement and the next
// record, since output written then may be taken for the next batch's or
// fail the batch. Write output only through the worker's Write: bytes
// written to stdout any other way are not counted in an acknowledgement,
// so they are not attributed to a batch and are dropped. Checkpoints are
// ignored in worker mode, and the process gets no state file there, so
// LoadState finds no state.
//
// NewWorker announces that the worker is ready ({"runnel":"ready"}), so
// create it once the program's set-up (loading a model, say) is done. For
// a failure during set-up to count as a failure to start, against the node
// rather than the batch the replica was given, the pipeline must set
// parallel.announcesReady: true on the node; without it the message is
// ignored and every failure is charged to the batch.
//
// Checkpoint, Route, Log and Metric write the other control messages; each
// is written with a single Write call, so lines from one goroutine never
// interleave. LoadState reads the state of the latest checkpoint when a
// checkpointing node starts.
//
// The control messages are the contract; this package is a convenience, and
// a program in any language can write the same lines.
package sdk

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sort"
	"strconv"
)

const (
	// ControlKey is the member that marks a stderr line as a control
	// message.
	ControlKey = "runnel"
	// EnvStateFile names the file holding the state of the latest
	// checkpoint, when there is one.
	EnvStateFile = "RUNNEL_STATE_FILE"
)

// Count is an amount of a stream since the process started, in LF-terminated
// lines or in bytes. Exactly one is sent: Lines when non-zero, else Bytes;
// with both fields set, only Lines is sent.
type Count struct{ Lines, Bytes uint64 }

// appendJSON appends c as a JSON object.
func (c Count) appendJSON(b []byte) []byte {
	if c.Lines != 0 {
		b = append(b, `{"lines":`...)
		b = strconv.AppendUint(b, c.Lines, 10)
	} else {
		b = append(b, `{"bytes":`...)
		b = strconv.AppendUint(b, c.Bytes, 10)
	}
	return append(b, '}')
}

// appendString appends s as a JSON string (invalid UTF-8 becomes U+FFFD).
func appendString(b []byte, s string) []byte {
	j, _ := json.Marshal(s) // a string always marshals
	return append(b, j...)
}

// appendMember appends `,"key":` followed by v as JSON.
func appendMember(b []byte, key string, v any) ([]byte, error) {
	j, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	b = append(b, ',')
	b = appendString(b, key)
	b = append(b, ':')
	return append(b, j...), nil
}

// start begins a control line of kind.
func start(kind string) []byte {
	return []byte(`{"` + ControlKey + `":"` + kind + `"`)
}

// writeLine ends the control line b and writes it with one Write call.
func writeLine(ctl io.Writer, b []byte) error {
	b = append(b, '}', '\n')
	_, err := ctl.Write(b)
	return err
}

// Checkpoint writes a checkpoint: in of the input and out of stdout have
// been processed and written (counts since the process started), and state,
// marshalled as JSON, is what the process needs to resume from there. A nil
// state is left out. A zero Count is sent as {"bytes":0}, which the shim
// accepts: nothing read, or nothing written, yet. A replica of a parallel
// node ignores checkpoints (in worker mode as in batch mode).
func Checkpoint(ctl io.Writer, in, out Count, state any) error {
	b := start("checkpoint")
	b = append(b, `,"in":`...)
	b = in.appendJSON(b)
	b = append(b, `,"out":`...)
	b = out.appendJSON(b)
	if state != nil {
		var err error
		if b, err = appendMember(b, "state", state); err != nil {
			return err
		}
	}
	return writeLine(ctl, b)
}

// LoadState reads the state of the latest checkpoint from the file named by
// $RUNNEL_STATE_FILE into v. found is false, with a nil error, when the
// variable is unset or empty or the file is missing or empty; so it is
// always false in a replica of a parallel node (worker mode included),
// which gets no state file.
func LoadState(v any) (found bool, err error) {
	path := os.Getenv(EnvStateFile)
	if path == "" {
		return false, nil
	}
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return false, nil
	case err != nil:
		return false, err
	case len(bytes.TrimSpace(b)) == 0:
		return false, nil
	}
	if err := json.Unmarshal(b, v); err != nil {
		return false, err
	}
	return true, nil
}

// ErrZeroRoute is returned by Route for a zero Count, which the shim
// rejects: nothing is sent.
var ErrZeroRoute = errors.New("sdk: a route claim needs a positive count")

// Route claims the next c of stdout not yet claimed for port. A node with
// several output ports claims all of its stdout this way. A zero c is an
// error (ErrZeroRoute) and nothing is sent.
func Route(ctl io.Writer, port string, c Count) error {
	if c.Lines == 0 && c.Bytes == 0 {
		return ErrZeroRoute
	}
	b := start("route")
	b = append(b, `,"port":`...)
	b = appendString(b, port)
	if c.Lines != 0 {
		b = append(b, `,"lines":`...)
		b = strconv.AppendUint(b, c.Lines, 10)
	} else {
		b = append(b, `,"bytes":`...)
		b = strconv.AppendUint(b, c.Bytes, 10)
	}
	return writeLine(ctl, b)
}

// Log writes a structured log line at level with the message msg and the
// extra members fields (in key order; "runnel", "level" and "msg" are
// skipped).
func Log(ctl io.Writer, level, msg string, fields map[string]any) error {
	b := start("log")
	var err error
	if b, err = appendMember(b, "level", level); err != nil {
		return err
	}
	if b, err = appendMember(b, "msg", msg); err != nil {
		return err
	}
	keys := make([]string, 0, len(fields))
	for k := range fields {
		if k != ControlKey && k != "level" && k != "msg" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		if b, err = appendMember(b, k, fields[k]); err != nil {
			return err
		}
	}
	return writeLine(ctl, b)
}

// Metric writes a metric: name with value, of kind "counter" or "gauge".
// The shim sums a counter's values and keeps a gauge's last value, and the
// coordinator exports them as the label name of runnel_ext_counter_total
// and runnel_ext_gauge, labelled with the node: name is lower-cased, every
// byte outside [a-z0-9_] becomes "_", and it is cut to 64 bytes. At most 64
// names are kept per node of a pipeline; values beyond, and values of any
// other kind, are counted in runnel_ext_dropped_total. The name "dropped"
// (after the reduction above) is reserved: the shim reports its own count
// of dropped values under it, so a metric of that name is dropped and
// counted instead. Prefer counters: a gauge reported by several pods of
// one node is whatever was reported last. A counter is exact across a
// graceful replacement of the pod, values written while the program shuts
// down included; a pod killed outright may lose its last 10 seconds of
// values.
func Metric(ctl io.Writer, name string, value float64, kind string) error {
	b := start("metric")
	var err error
	for _, m := range []struct {
		key string
		v   any
	}{{"name", name}, {"value", value}, {"kind", kind}} {
		if b, err = appendMember(b, m.key, m.v); err != nil {
			return err
		}
	}
	return writeLine(ctl, b)
}
