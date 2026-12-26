package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
)

// Source is the reader side of a released stream: what the coordinator's
// consumer side and the read API use of it. *Log is one; the released
// output of a parallel node's port (batch.Output) is another.
type Source interface {
	// ReadAt returns between 1 and max bytes starting at off, all below
	// Released(); it may return fewer than are available, so callers loop.
	// It blocks until a byte at off is released, returns ErrEOF when off is
	// the sealed end, an error beyond it, and ctx.Err() when ctx ends.
	ReadAt(ctx context.Context, off uint64, max int) ([]byte, error)
	// NewReader returns a Reader for one caller reading forward, which
	// keeps the object it reads (see Reader).
	NewReader() Reader
	// Released is the offset below which bytes may be read.
	Released() uint64
	// SealedLength reports whether the stream is sealed and its length.
	SealedLength() (length uint64, sealed bool)
	// Subscribe returns a channel signalled when Released or the sealed
	// state changes (or the source is fenced); signals coalesce.
	Subscribe() (ch <-chan struct{}, cancel func())
	// Fenced reports whether another writer has fenced the source; a
	// reader then stops.
	Fenced() bool
}

var _ Source = (*Log)(nil)

// SealedLength is Sealed in the order of Source.
func (l *Log) SealedLength() (length uint64, sealed bool) {
	sealed, length = l.Sealed()
	return length, sealed
}

// SealedMarker returns the content of sealed.json (SealedKey) for a stream
// of length bytes whose CRC-32C is crc.
func SealedMarker(length uint64, crc uint32) ([]byte, error) {
	body, err := json.Marshal(sealedMarker{Bytes: length, CRC32C: fmt.Sprintf("%08x", crc)})
	if err != nil {
		return nil, fmt.Errorf("stream: encode sealed marker: %w", err)
	}
	return body, nil
}

// ParseSealedMarker decodes the content of sealed.json.
func ParseSealedMarker(data []byte) (length uint64, crc uint32, err error) {
	var m sealedMarker
	if err := json.Unmarshal(data, &m); err != nil {
		return 0, 0, fmt.Errorf("stream: sealed marker: %w", err)
	}
	c, err := strconv.ParseUint(m.CRC32C, 16, 32)
	if err != nil || len(m.CRC32C) != 8 {
		return 0, 0, fmt.Errorf("stream: sealed marker: malformed crc32c %q", m.CRC32C)
	}
	return m.Bytes, uint32(c), nil
}
