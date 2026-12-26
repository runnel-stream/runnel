package shim

import "bytes"

// Splitter picks the records of batch [start, end) out of the input. It must be fed the
// input in order beginning at From(). A record belongs to the batch in which its first
// byte lies; a record begins at offset 0 and after every LF.
//
// The rule, precisely: a record begins at stream offset 0 and at p+1 for every
// LF at offset p; it ends with its LF (a CR before the LF is an ordinary byte
// of the record). The splitter of [start, end) delivers, in order and
// unchanged, every byte of every record that begins in [start, end), including
// the last one's LF even when that lies past end. A record that begins at or
// after end is never delivered, even when its bytes arrive in the same Write.
// From() is start-1 when start > 0, so the splitter sees whether a record
// begins exactly at start.
//
// The splitter is a two-state machine:
//
//   - seeking: no record of the batch has begun yet. Bytes are skipped until
//     an LF at offset p; if p+1 < end a record of the batch begins at p+1 and
//     the splitter starts delivering there, otherwise (p == end-1) no record
//     begins in the batch. When start is 0 the splitter starts delivering.
//   - delivering: every byte is delivered. An LF at offset p with p+1 >= end
//     ends the last record beginning before end.
//
// done is reported at the earliest moment the batch's input is known to be
// complete: at the LF that ends its last record, or, when no record begins in
// the batch, once the byte at end-1 has been written. After done, Write
// delivers nothing and counts nothing.
//
// Write delivers the bytes of a record as they arrive, so an unterminated last
// record has already been delivered when the stream ends: Close only marks the
// splitter done and always returns nil.
//
// The out returned by Write is a sub-slice of p (delivered bytes are contiguous
// in the stream), not a copy: the caller must use it before reusing p. Write
// does not allocate. A Splitter is not safe for concurrent use.
type Splitter struct {
	start, end uint64
	pos        uint64 // offset of the next byte to be written
	delivering bool
	done       bool
}

// NewSplitter returns the splitter of batch [start, end). end > start.
func NewSplitter(start, end uint64) *Splitter {
	s := &Splitter{start: start, end: end, delivering: start == 0}
	s.pos = s.From()
	return s
}

// From is the stream offset of the first byte the splitter must be fed:
// start-1, or 0 when start is 0.
func (s *Splitter) From() uint64 {
	if s.start == 0 {
		return 0
	}
	return s.start - 1
}

// Write feeds the next bytes of the stream. out is the part of p to deliver
// (aliasing p); done means the batch's input is complete and feeding stops.
func (s *Splitter) Write(p []byte) (out []byte, done bool) {
	if s.done {
		return nil, true
	}
	i := 0 // index in p of the next unexamined byte
	if !s.delivering {
		// The bytes at offsets [pos, end) may hold the LF before our first
		// record; any LF at or after end-1 is not followed by one of ours.
		limit := len(p)
		if rem := s.end - s.pos; uint64(limit) > rem {
			limit = int(rem)
		}
		j := bytes.IndexByte(p[:limit], '\n')
		switch {
		case j >= 0 && s.pos+uint64(j)+1 < s.end:
			i = j + 1
			s.delivering = true
		case j >= 0 || s.pos+uint64(limit) == s.end:
			// LF at end-1, or byte end-1 written without an LF: no
			// record begins in the batch.
			s.pos = s.end
			s.done = true
			return nil, true
		default:
			s.pos += uint64(len(p))
			return nil, false
		}
	}
	// Delivering from p[i]. The first LF at an offset >= end-1 ends the
	// batch's last record.
	from := i
	if s.pos+uint64(i) < s.end-1 {
		// Skip LFs that end records before end-1.
		k := len(p)
		if rem := s.end - 1 - s.pos; uint64(k) > rem {
			k = int(rem)
		}
		i = k
	}
	if j := bytes.IndexByte(p[i:], '\n'); j >= 0 {
		stop := i + j + 1
		s.pos += uint64(stop)
		s.done = true
		return p[from:stop], true
	}
	s.pos += uint64(len(p))
	return p[from:], false
}

// Close tells the splitter that the stream has ended. The splitter is done
// afterwards. Since Write delivers a record's bytes as they arrive, nothing is
// ever withheld, and Close returns nil.
func (s *Splitter) Close() (out []byte) {
	s.done = true
	return nil
}

// End is the end of the batch: no record of it begins at or after End.
func (s *Splitter) End() uint64 { return s.end }

// Consumed is the offset just after the last byte the batch needed: once done,
// the offset after the LF that ended its last record, or end when no record
// begins in it. It is at least end unless the stream ended earlier.
func (s *Splitter) Consumed() uint64 {
	return s.pos
}
