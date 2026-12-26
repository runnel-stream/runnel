package shim

import (
	"fmt"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// maxDataFrame caps the stream bytes of one DATA frame.
const maxDataFrame = 256 << 10

// sendBuf holds the bytes of one output port not yet acknowledged durable,
// [start, end), in chunks of maxDataFrame bytes. Every chunk but the last is
// full, so the chunk holding an offset is found by division.
type sendBuf struct {
	first      uint64 // stream offset of chunks[0][0]
	start, end uint64
	chunks     [][]byte
}

func (b *sendBuf) reset(at uint64) {
	*b = sendBuf{first: at, start: at, end: at}
}

func (b *sendBuf) append(p []byte) {
	for len(p) > 0 {
		if n := len(b.chunks); n == 0 || len(b.chunks[n-1]) == maxDataFrame {
			b.chunks = append(b.chunks, make([]byte, 0, maxDataFrame))
		}
		last := &b.chunks[len(b.chunks)-1]
		k := min(len(p), maxDataFrame-len(*last))
		*last = append(*last, p[:k]...)
		p = p[k:]
		b.end += uint64(k)
	}
}

// slice returns up to max bytes from off (start <= off < end), never crossing
// a chunk boundary. The result aliases the buffer.
func (b *sendBuf) slice(off uint64, max int) []byte {
	rel := off - b.first
	c := b.chunks[rel/maxDataFrame]
	within := int(rel % maxDataFrame)
	return c[within:min(len(c), within+max)]
}

// copyFrom returns a copy of the bytes at and after off (start <= off <=
// end).
func (b *sendBuf) copyFrom(off uint64) []byte {
	out := make([]byte, 0, b.end-off)
	for off < b.end {
		s := b.slice(off, maxDataFrame)
		out = append(out, s...)
		off += uint64(len(s))
	}
	return out
}

// truncate drops the bytes at and after off (start <= off <= end).
func (b *sendBuf) truncate(off uint64) {
	rel := off - b.first
	n, within := int(rel/maxDataFrame), int(rel%maxDataFrame)
	if within == 0 {
		b.chunks = b.chunks[:n]
	} else {
		b.chunks = b.chunks[:n+1]
		b.chunks[n] = b.chunks[n][:within]
	}
	b.end = off
}

// trim drops the bytes below off.
func (b *sendBuf) trim(off uint64) {
	b.start = max(b.start, min(off, b.end))
	for len(b.chunks) > 0 && b.first+maxDataFrame <= b.start {
		b.chunks[0] = nil
		b.chunks = b.chunks[1:]
		b.first += maxDataFrame
	}
	if len(b.chunks) == 0 {
		b.first = b.start
	}
}

// outPort is the shim's send state of one output port.
type outPort struct {
	name string
	id   uint8
	// base is the stream offset of this process's first byte on the port:
	// 0 in replay mode (the Suppressor discards the regenerated prefix),
	// the port's Durable at the attempt's first HELLO otherwise.
	base uint64
	sup  *Suppressor // replay mode only
	buf  sendBuf     // produced bytes not yet acknowledged durable
	// sealed: an earlier attempt sealed the port's stream (replay mode
	// only). What the process routes to it is verified, never sent.
	sealed bool

	sent  uint64 // next offset to send on the current connection
	limit uint64 // the current connection's WINDOW
	acked uint64 // newest ACK

	eosEchoed bool // the coordinator echoed our EOS: the stream is sealed
}

// newOutPort returns the send state of the port ps of a mode-mode node,
// from the attempt's first HELLO_ACK. The caller checks sup.Err().
func newOutPort(ps wire.PortState, mode stream.Mode) *outPort {
	p := &outPort{name: ps.Name, id: ps.ID, acked: ps.Durable, sealed: ps.Sealed, eosEchoed: ps.Sealed}
	if mode == stream.ModeReplay {
		p.sup = NewSuppressor(ps.Released, ps.Segments)
		p.buf.reset(ps.Released)
	} else {
		p.base = ps.Durable
		p.buf.reset(ps.Durable)
	}
	p.sent = p.buf.start
	return p
}

// emit takes the next bytes the Router routed to the port.
func (p *outPort) emit(b []byte) error {
	if p.sup != nil {
		var err error
		if b, err = p.sup.Write(b); err != nil {
			return err
		}
	}
	if p.sealed {
		if len(b) > 0 {
			return fmt.Errorf("%w: port %s: %d bytes beyond the %d of its sealed stream", ErrNonDeterministic, p.name, len(b), p.buf.end)
		}
		return nil
	}
	p.buf.append(b)
	return nil
}

// end is the stream offset after the last byte produced on the port.
func (p *outPort) end() uint64 { return p.buf.end }

// hasCredit reports whether the window admits more produced bytes.
func (p *outPort) hasCredit() bool { return p.sealed || p.buf.end < p.limit }

// done reports whether every produced byte is acknowledged durable.
func (p *outPort) done() bool { return p.acked == p.buf.end }

// next returns the next DATA frame to send within the window, if any.
func (p *outPort) next() (off uint64, b []byte, ok bool) {
	stop := min(p.buf.end, p.limit)
	if p.sent >= stop {
		return 0, nil, false
	}
	b = p.buf.slice(p.sent, int(min(stop-p.sent, maxDataFrame)))
	return p.sent, b, true
}

func (p *outPort) ack(durable uint64) {
	if durable > p.acked {
		p.acked = durable
		p.buf.trim(durable)
	}
}

// resume prepares a new connection whose HELLO_ACK reports durable: resend
// from there, with no credit until the connection's WINDOW arrives.
func (p *outPort) resume(durable uint64) error {
	if durable < p.buf.start || durable > p.buf.end {
		return fmt.Errorf("port %s: coordinator durable %d outside the retained [%d, %d)", p.name, durable, p.buf.start, p.buf.end)
	}
	p.acked = max(p.acked, durable)
	p.buf.trim(durable)
	p.sent, p.limit = durable, durable
	return nil
}
