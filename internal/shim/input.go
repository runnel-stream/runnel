package shim

import (
	"os"

	"runnel.stream/runnel/internal/wire"
)

const (
	// stdinChunk caps one write to the child's stdin, so progress is
	// reported in small steps.
	stdinChunk = 64 << 10
	// ackEvery is the input progress after which ACK is sent at once rather
	// than at the next tick.
	ackEvery = 256 << 10
	// batchSlack is the input credited past a batch's end while the
	// splitter does not have the end of the batch's last record; the
	// credit past the end doubles each time it is all received (see
	// batchNeed).
	batchSlack = 16 << 10
)

// stdinWritten reports one finished write to the child's stdin.
type stdinWritten struct {
	n   int
	err error
}

// inputSide is the shim's state of the node's input: the bytes delivered by
// the coordinator and their writing to the child's stdin by one writer
// goroutine, one chunk at a time. Owned by the shim's event loop.
type inputSide struct {
	f      *os.File      // the child's stdin; nil once closed
	ch     chan<- []byte // to the writer goroutine
	buffer uint64        // credit granted ahead of the child (Options.StdinBuffer)

	base     uint64   // stream offset of the process's first stdin byte
	written  uint64   // bytes written to the child's stdin (process-relative)
	inflight []byte   // the chunk the writer is writing; nil when idle
	queue    [][]byte // delivered, not yet handed to the writer
	recv     uint64   // stream offset of the next byte expected from the coordinator
	// ackFloor is the InputReceived of the newest HELLO: ACKs and the input
	// EOS never go below it, even if the write in flight then never ends.
	ackFloor uint64
	eosAt    *uint64 // the coordinator's input EOS: the stream ends here
	closed   bool    // stdin closed: by us at EOS, or the child stopped reading

	lines *LineIndex // over the bytes written; checkpoint mode only

	// split, in a parallel node's replica, picks the batch's records out
	// of the delivered input: only they are written to stdin, and stdin is
	// closed after the last (eosAt is set there). The bytes it skips
	// before the first record count as written (base moves past them), so
	// pos stays a stream offset. Delivered bytes are never dropped on a
	// disconnect: the splitter has seen them.
	split     *Splitter
	splitting bool // a record of the batch was queued
	splitDone bool // the splitter has the batch's last byte
	tail      byte // the last byte queued in split mode
	// shared: the stdin file outlives this inputSide (a worker's stdin, fed
	// batch after batch): close stops feeding and leaves the file open.
	shared bool

	// Per connection.
	lastWindow, lastAck uint64
	eosSent, sawEcho    bool // our input EOS sent; an EOS echo seen after it
	eosEchoed           bool // confirmed (survives reconnects)
}

// pos is the stream offset just past the bytes written to the child.
func (in *inputSide) pos() uint64 { return in.base + in.written }

// handed is the stream offset past the bytes handed to the child, counting
// the write in flight: the InputReceived of a reconnect.
func (in *inputSide) handed() uint64 { return in.pos() + uint64(len(in.inflight)) }

// consumed is the offset ACK and the input EOS report.
func (in *inputSide) consumed() uint64 { return max(in.pos(), in.ackFloor) }

// idle reports whether no delivered byte is waiting to be written.
func (in *inputSide) idle() bool { return in.inflight == nil && len(in.queue) == 0 }

// deliver takes input DATA from the coordinator. It reports false for DATA
// beyond the next expected offset.
func (in *inputSide) deliver(d *wire.Data) bool {
	if d.Offset > in.recv {
		return false
	}
	end := d.Offset + uint64(len(d.Bytes))
	if end <= in.recv {
		return true
	}
	b := d.Bytes[in.recv-d.Offset:]
	in.recv = end
	if in.closed {
		return true
	}
	if in.split != nil {
		if in.splitDone {
			return true
		}
		out, done := in.split.Write(b)
		if !in.splitting {
			// Nothing was queued yet: what was skipped counts as written.
			in.base = in.split.Consumed() - uint64(len(out))
			in.splitting = len(out) > 0
		}
		b = out
		if len(b) > 0 {
			in.tail = b[len(b)-1]
		}
		if done {
			in.endSplit()
		}
	}
	for len(b) > 0 {
		k := min(len(b), stdinChunk)
		in.queue = append(in.queue, b[:k])
		b = b[k:]
	}
	return true
}

// feed hands the next chunk to the idle writer and closes stdin at the
// input's end.
func (in *inputSide) feed() {
	if in.closed || in.inflight != nil {
		return
	}
	if len(in.queue) > 0 {
		in.inflight = in.queue[0]
		in.queue[0] = nil
		in.queue = in.queue[1:]
		in.ch <- in.inflight // the writer is idle: never blocks
		return
	}
	if in.eosAt != nil && in.pos() >= *in.eosAt {
		in.close()
	}
}

// wrote records a finished write. A failed write means the child no
// longer reads stdin (EPIPE): delivery stops, which is not an error.
func (in *inputSide) wrote(w stdinWritten) {
	if in.lines != nil {
		in.lines.Write(in.inflight[:w.n])
	}
	in.written += uint64(w.n)
	in.inflight = nil
	if w.err != nil || in.closed {
		in.close()
	}
}

// close closes the child's stdin, interrupting a write in flight, whose
// report then completes the accounting.
func (in *inputSide) close() {
	if !in.closed {
		in.closed = true
		in.queue = nil
		if in.f != nil {
			if !in.shared {
				_ = in.f.Close()
			}
			in.f = nil
		}
	}
	if in.inflight == nil && in.lines != nil {
		in.lines.CloseTail()
	}
}

// endSplit records that the splitter is done: stdin is closed once
// everything it delivered is written.
func (in *inputSide) endSplit() {
	in.split.Close()
	in.splitDone = true
	at := in.split.Consumed()
	in.eosAt = &at
}

// disconnected drops what was delivered but not handed to the child; a
// reconnect re-delivers it from handed(). With a splitter, nothing is
// dropped and delivery resumes from recv.
func (in *inputSide) disconnected() {
	if in.split != nil {
		return
	}
	in.queue = nil
	in.recv = in.handed()
}

// connected starts a connection whose HELLO_ACK set the input start.
func (in *inputSide) connected(start uint64) {
	in.recv, in.ackFloor = start, start
	in.lastWindow, in.lastAck = 0, 0
	in.eosSent, in.sawEcho = false, false
}

// credit returns the WINDOW and ACK to send now, if any: at once after
// ackEvery bytes or a quarter of the buffer, otherwise only when forced
// (periodically). A batch's window also stops at what the batch needs
// (batchNeed); while that bounds it, any rise is sent at once.
func (in *inputSide) credit(force bool) (window, ack uint64, sendWindow, sendAck bool) {
	if !in.closed {
		window = in.pos() + in.buffer
		step := max(in.buffer/4, 1)
		if in.split != nil {
			if need := in.batchNeed(); need < window {
				window, step = need, 1
			}
		}
		sendWindow = window > in.lastWindow && (force || in.lastWindow == 0 || window-in.lastWindow >= step)
	}
	ack = in.consumed()
	sendAck = ack > in.lastAck && (force || ack-in.lastAck >= ackEvery)
	return window, ack, sendWindow, sendAck
}

// batchNeed is how far a batch's input is credited, at most: nothing more
// once the splitter has the end of the batch's last record; until then the
// batch's end plus batchSlack, or, once input past the end has arrived and
// the record straddling the end is still not finished, twice what arrived
// past the end. The coordinator cannot tell where that record ends (it
// never looks inside the data); the shim's splitter can, so the shim stops
// the input there instead of taking a whole stdin buffer past a small
// batch.
func (in *inputSide) batchNeed() uint64 {
	if in.splitDone {
		return in.recv
	}
	end := in.split.End()
	var over uint64
	if in.recv > end {
		over = in.recv - end
	}
	return end + max(batchSlack, 2*over)
}

// stdinWriter writes the chunks it receives to f, reporting each.
func stdinWriter(f *os.File, ch <-chan []byte, events chan<- any, done <-chan struct{}) {
	for {
		select {
		case b := <-ch:
			n, err := f.Write(b)
			select {
			case events <- stdinWritten{n: n, err: err}:
			case <-done:
				return
			}
		case <-done:
			return
		}
	}
}
