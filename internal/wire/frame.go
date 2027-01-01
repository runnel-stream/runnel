// Package wire implements the framed protocol spoken between shims and the
// coordinator.
//
// A frame on the wire is:
//
//	1 byte type | 4 bytes big-endian payload length | payload | 4 bytes CRC32C
//
// The CRC32C (Castagnoli) is big-endian and covers the type byte, the four
// length bytes and the payload.
package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

// Type identifies the kind of a frame.
type Type byte

const (
	THello Type = iota + 1 // 1
	THelloAck
	TData
	TWindow
	TAck
	TEOS
	TError
	TRedirect
	TPing
	TCheckpoint // 10; carries a checkpoint from shim to coordinator
)

// Frame types of a parallel node's replica session.
const (
	TReady       Type = iota + 11 // 11; shim → coordinator: can take a batch
	TBatch                        // 12; coordinator → shim: a batch lease
	TInputDone                    // 13; shim → coordinator: stop sending input
	TCommit                       // 14; shim → coordinator: the batch is done
	TCommitted                    // 15; coordinator → shim: answer to COMMIT
	TBatchFailed                  // 16; shim → coordinator: a counted failure
	TDrop                         // 17; coordinator → shim: stop working on the batch
	TFinish                       // 18; coordinator → shim: the node is complete
)

// TStats carries what only the shim knows (replayed bytes, the program's
// metric messages) from shim to coordinator; sent only to a coordinator
// whose HELLO_ACK lists names.FeatureStats.
const TStats Type = 19

// TBatchFailedAck answers BATCH_FAILED once the failure record of the
// execution is stored (coordinator → shim); sent only to a shim whose
// HELLO lists names.FeatureFailedAck.
const TBatchFailedAck Type = 20 // coordinator → shim: the failure of execution Seq is stored

// TGiveBack returns a lease without a failure (shim → coordinator): a
// replica told to stop that cannot finish its batch, or a worker that
// failed before it was ready, gives the batch back so that it is leased
// again at once; sent only to a coordinator whose HELLO_ACK lists
// names.FeatureGiveBack.
const TGiveBack Type = 21 // shim → coordinator: execution Seq is abandoned; lease the batch again

// TLog and TSample carry the program's log lines and the container's
// resource samples to the coordinator for the run's history (shim →
// coordinator); sent only to a coordinator whose HELLO_ACK lists
// names.FeatureHistory.
const (
	TLog    Type = 22 // shim → coordinator: a LogBatch
	TSample Type = 23 // shim → coordinator: a SampleBatch
)

// MaxPayload is the largest payload a frame may carry.
const MaxPayload = 16 << 20

const (
	headerLen  = 1 + 4
	trailerLen = 4
	// readChunk bounds how much payload buffer ReadFrameLimit grows by
	// before the corresponding bytes have arrived.
	readChunk = 64 << 10
)

var (
	// ErrChecksum reports a frame whose CRC32C does not match its contents.
	ErrChecksum = errors.New("wire: frame checksum mismatch")
	// ErrTooLarge reports a frame whose payload exceeds MaxPayload.
	ErrTooLarge = errors.New("wire: frame payload too large")
)

// Frame is one protocol message.
type Frame struct {
	Type    Type
	Payload []byte
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// WriteFrame encodes f and writes it to w in a single Write call.
func WriteFrame(w io.Writer, f Frame) error {
	n := len(f.Payload)
	if n > MaxPayload {
		return fmt.Errorf("%w: %d bytes", ErrTooLarge, n)
	}
	buf := make([]byte, headerLen+n+trailerLen)
	buf[0] = byte(f.Type)
	binary.BigEndian.PutUint32(buf[1:headerLen], uint32(n))
	copy(buf[headerLen:], f.Payload)
	binary.BigEndian.PutUint32(buf[headerLen+n:], CRC32C(buf[:headerLen+n]))
	_, err := w.Write(buf)
	return err
}

// ReadFrame reads and verifies one frame from r, accepting payloads up to
// MaxPayload. It is ReadFrameLimit(r, MaxPayload).
func ReadFrame(r io.Reader) (Frame, error) {
	return ReadFrameLimit(r, MaxPayload)
}

// ReadFrameLimit reads and verifies one frame from r. It returns io.EOF if r
// is exhausted before any byte of the frame, and io.ErrUnexpectedEOF if r ends
// mid-frame. A header announcing more than max payload bytes is rejected with
// ErrTooLarge before the payload is read; max above MaxPayload is clamped to
// MaxPayload. The payload buffer grows in chunks of at most readChunk bytes as
// data arrives, so memory held is proportional to bytes received rather than
// to the announced length. An empty payload is returned as nil.
func ReadFrameLimit(r io.Reader, max int) (Frame, error) {
	max = min(max, MaxPayload)
	var hdr [headerLen]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Frame{}, err
	}
	n := binary.BigEndian.Uint32(hdr[1:])
	if int64(n) > int64(max) {
		return Frame{}, tooLarge(int64(n), max)
	}
	var payload []byte
	for len(payload) < int(n) {
		chunk := min(int(n)-len(payload), readChunk)
		off := len(payload)
		payload = append(payload, make([]byte, chunk)...)
		if _, err := io.ReadFull(r, payload[off:]); err != nil {
			return Frame{}, unexpected(err)
		}
	}
	var trailer [trailerLen]byte
	if _, err := io.ReadFull(r, trailer[:]); err != nil {
		return Frame{}, unexpected(err)
	}
	crc := CRC32CUpdate(CRC32C(hdr[:]), payload)
	if crc != binary.BigEndian.Uint32(trailer[:]) {
		return Frame{}, ErrChecksum
	}
	return Frame{Type: Type(hdr[0]), Payload: payload}, nil
}

// Limit is how much of one type of frame ReadFrameFunc keeps in memory. A
// larger frame, up to MaxPayload, is refused with ErrTooLarge before its payload
// is read, unless one of the others is set.
type Limit struct {
	Max int
	// Skip: a larger payload is read and dropped.
	Skip bool
	// Clip, if positive: a larger payload, which is JSON, is kept with every
	// string cut to about Clip bytes as encoded, and refused if it is larger
	// than Max even so.
	Clip int
}

// ReadFrameFunc reads and verifies one frame from r as ReadFrameLimit does, but
// with a limit for each type, and never holds more of a payload than that: the
// buffer has the announced size from the start. skipped is the length of a
// payload that was dropped; the frame then has none. With ErrTooLarge the frame
// has its type.
func ReadFrameFunc(r io.Reader, limit func(Type) Limit) (f Frame, skipped int, err error) {
	var hdr [headerLen]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Frame{}, 0, err
	}
	f.Type = Type(hdr[0])
	n, crc, lim := int64(binary.BigEndian.Uint32(hdr[1:])), CRC32C(hdr[:]), limit(f.Type)
	switch {
	case n == 0:
	case n <= int64(min(lim.Max, MaxPayload)):
		f.Payload = make([]byte, n)
		if _, err := io.ReadFull(r, f.Payload); err != nil {
			return Frame{}, 0, unexpected(err)
		}
		crc = CRC32CUpdate(crc, f.Payload)
	case n <= MaxPayload && (lim.Skip || lim.Clip > 0):
		c := clipper{max: lim.Clip}
		chunk := make([]byte, min(n, readChunk))
		for left := n; left > 0; left -= int64(len(chunk)) {
			chunk = chunk[:min(left, readChunk)]
			if _, err := io.ReadFull(r, chunk); err != nil {
				return Frame{}, 0, unexpected(err)
			}
			crc = CRC32CUpdate(crc, chunk)
			if lim.Skip {
				continue
			}
			if c.add(chunk); len(c.out) > lim.Max {
				return Frame{Type: f.Type}, 0, tooLarge(n, lim.Max)
			}
		}
		if f.Payload = c.out; lim.Skip {
			skipped = int(n)
		}
	default:
		return f, 0, tooLarge(n, lim.Max)
	}
	var trailer [trailerLen]byte
	if _, err := io.ReadFull(r, trailer[:]); err != nil {
		return Frame{}, 0, unexpected(err)
	}
	if crc != binary.BigEndian.Uint32(trailer[:]) {
		return Frame{}, 0, ErrChecksum
	}
	return f, skipped, nil
}

func tooLarge(n int64, max int) error {
	return fmt.Errorf("%w: header announces %d bytes, limit %d", ErrTooLarge, n, max)
}

// clipper copies JSON, leaving out what is beyond max bytes of each string. An
// escape is kept whole or not at all; a cut UTF-8 sequence becomes U+FFFD when
// the JSON is decoded.
type clipper struct {
	max    int
	out    []byte
	inside bool
	n      int // bytes of the string met
	escape int // bytes of an escape to come; -1: its kind is
	keep   bool
}

func (c *clipper) add(p []byte) {
	for _, b := range p {
		switch {
		case !c.inside:
			c.inside, c.n, c.keep = b == '"', 0, true
			c.out = append(c.out, b)
			continue
		case c.escape < 0:
			if c.escape = 0; b == 'u' {
				c.escape = 4
			}
		case c.escape > 0:
			c.escape--
		case b == '"':
			c.inside = false
			c.out = append(c.out, b)
			continue
		default:
			c.keep = c.n < c.max
			if b == '\\' {
				c.escape = -1
			}
		}
		c.n++
		if c.keep {
			c.out = append(c.out, b)
		}
	}
}

// unexpected maps io.EOF met after a frame has started to io.ErrUnexpectedEOF.
func unexpected(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// CRC32C returns the CRC-32C (Castagnoli) checksum of p.
func CRC32C(p []byte) uint32 {
	return crc32.Checksum(p, castagnoli)
}

// CRC32CUpdate returns the CRC-32C of the data whose checksum is crc followed
// by p.
func CRC32CUpdate(crc uint32, p []byte) uint32 {
	return crc32.Update(crc, castagnoli, p)
}

// castagnoliReversed is the bit-reversed Castagnoli polynomial.
const castagnoliReversed = 0x82F63B78

// CRC32CCombine returns the CRC-32C of A followed by B, given crc1 = CRC32C(A),
// crc2 = CRC32C(B) and len2 = len(B). It is zlib's crc32_combine: the operator
// that appends len2 zero bytes is built by repeated squaring of a GF(2) matrix.
func CRC32CCombine(crc1, crc2 uint32, len2 int64) uint32 {
	if len2 <= 0 {
		return crc1
	}

	var even, odd [32]uint32

	// odd: operator for one zero bit.
	odd[0] = castagnoliReversed
	row := uint32(1)
	for i := 1; i < 32; i++ {
		odd[i] = row
		row <<= 1
	}
	gf2MatrixSquare(&even, &odd) // two zero bits
	gf2MatrixSquare(&odd, &even) // four zero bits

	// Apply len2 zero bytes to crc1, squaring the operator for each bit of len2.
	for {
		gf2MatrixSquare(&even, &odd) // first pass: one zero byte
		if len2&1 != 0 {
			crc1 = gf2MatrixTimes(&even, crc1)
		}
		len2 >>= 1
		if len2 == 0 {
			break
		}
		gf2MatrixSquare(&odd, &even)
		if len2&1 != 0 {
			crc1 = gf2MatrixTimes(&odd, crc1)
		}
		len2 >>= 1
		if len2 == 0 {
			break
		}
	}
	return crc1 ^ crc2
}

func gf2MatrixTimes(mat *[32]uint32, vec uint32) uint32 {
	var sum uint32
	for i := 0; vec != 0; i, vec = i+1, vec>>1 {
		if vec&1 != 0 {
			sum ^= mat[i]
		}
	}
	return sum
}

func gf2MatrixSquare(square, mat *[32]uint32) {
	for n := range 32 {
		square[n] = gf2MatrixTimes(mat, mat[n])
	}
}
