package sdk

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"os"
	"strconv"
)

// Worker reads the records of a worker-mode node from its input, counts
// them and the output written with Write, and acknowledges each batch on
// the control writer when the input runs dry.
//
// A Worker is meant for one goroutine: Write may be called from the
// goroutine that calls Next, between calls of Next. It is not safe for
// concurrent use otherwise.
type Worker struct {
	in  *bufio.Reader
	out *bufio.Writer
	ctl io.Writer

	lines   uint64 // records returned since the process started
	written uint64 // bytes written with Write since the process started
	unacked bool   // a record was returned since the last acknowledgement
	eof     bool
	err     error
}

// NewWorker returns a Worker reading records from in, writing output to out
// and control messages to ctl. nil arguments mean os.Stdin, os.Stdout and
// os.Stderr. Before it returns it announces on ctl that the worker is ready
// ({"runnel":"ready"}): create it once the program's own set-up (loading a
// model, say) is done. With parallel.announcesReady: true on the node in
// the pipeline, a worker that fails before that is not charged to the
// batch it was given but counts against the node; one that fails after it
// is charged to its batch. Without that field the announcement is ignored.
// An error writing the announcement is the Worker's (see Err): Next then
// returns no record.
func NewWorker(in io.Reader, out, ctl io.Writer) *Worker {
	if in == nil {
		in = os.Stdin
	}
	if out == nil {
		out = os.Stdout
	}
	if ctl == nil {
		ctl = os.Stderr
	}
	w := &Worker{in: bufio.NewReaderSize(in, 64<<10), out: bufio.NewWriterSize(out, 64<<10), ctl: ctl}
	if err := writeLine(ctl, start(kindReady)); err != nil {
		w.fail(err)
	}
	return w
}

// kindReady is the control message of a worker that is ready for records.
const kindReady = "ready"

// Next returns the next record without its LF; a last record without an LF
// at EOF is returned too. ok is false at EOF or after a read error (see
// Err). Before it would wait for more input, and once at EOF, Next flushes
// the output and acknowledges the records returned so far, when it returned
// at least one since the last acknowledgement.
func (w *Worker) Next() (record []byte, ok bool) {
	if w.eof || w.err != nil {
		w.ack()
		w.flush()
		return nil, false
	}
	if w.Drained() {
		w.ack()
	}
	rec, err := w.in.ReadBytes('\n')
	if err != nil {
		if !errors.Is(err, io.EOF) {
			w.fail(err)
			return nil, false
		}
		w.eof = true
		if len(rec) == 0 {
			w.ack()
			w.flush()
			return nil, false
		}
	}
	w.lines++
	w.unacked = true
	return bytes.TrimSuffix(rec, []byte{'\n'}), true
}

// Drained reports whether no further record can be read without blocking:
// no complete record is buffered.
func (w *Worker) Drained() bool {
	buf, _ := w.in.Peek(w.in.Buffered())
	return bytes.IndexByte(buf, '\n') < 0
}

// Write writes p to the output, counting it. The output is buffered and
// flushed before every acknowledgement.
func (w *Worker) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	n, err := w.out.Write(p)
	w.written += uint64(n)
	if err != nil {
		w.fail(err)
	}
	return n, err
}

// Err returns the first read or write error, if any.
func (w *Worker) Err() error { return w.err }

func (w *Worker) fail(err error) {
	if w.err == nil {
		w.err = err
	}
}

func (w *Worker) flush() {
	if err := w.out.Flush(); err != nil {
		w.fail(err)
	}
}

// ack flushes the output and writes the acknowledgement of every record
// returned so far, if one was returned since the last.
func (w *Worker) ack() {
	if !w.unacked || w.err != nil {
		return
	}
	w.flush()
	if w.err != nil {
		return
	}
	b := start("batch")
	b = append(b, `,"in":{"lines":`...)
	b = strconv.AppendUint(b, w.lines, 10)
	b = append(b, `},"out":{"bytes":`...)
	b = strconv.AppendUint(b, w.written, 10)
	b = append(b, '}')
	if err := writeLine(w.ctl, b); err != nil {
		w.fail(err)
		return
	}
	w.unacked = false
}
