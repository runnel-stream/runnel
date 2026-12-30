package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"

	"github.com/parquet-go/parquet-go/format"
)

// errPageShort: a page holds fewer values than its header says.
var errPageShort = errors.New("the page holds fewer values than its header says")

// errPageLength: a value's length does not fit in its page. What the page
// holds there is not in the error: it may be a part of a value. That goes
// for every error about the inside of a page.
var errPageLength = errors.New("a length in the page is more than what is left of it")

// values gives a page's values one by one, each as its bytes in the PLAIN
// encoding (a boolean as one byte). Values are decoded as they are asked
// for, so what a page claims to hold takes no memory. A value is good until
// the next call.
type values interface {
	next() ([]byte, error)
}

// width is how many bytes a value of a fixed width takes; 0: they differ.
func width(typ format.Type, typeLength int32) int {
	switch typ {
	case format.Int32, format.Float:
		return 4
	case format.Int64, format.Double:
		return 8
	case format.Int96:
		return 12
	case format.FixedLenByteArray:
		return int(typeLength)
	}
	return 0
}

// newValues reads the values of a data page.
func newValues(enc format.Encoding, typ format.Type, w int, data []byte, dict *dictionary) (values, error) {
	switch enc {
	case format.Plain:
		switch {
		case typ == format.Boolean:
			return &plainBools{b: data}, nil
		case typ == format.ByteArray:
			return &plainBytes{b: data}, nil
		}
		return &plainFixed{b: data, w: w}, nil
	case format.PlainDictionary, format.RLEDictionary:
		if dict == nil {
			return nil, errors.New("the page refers to a dictionary, but there is none before it")
		}
		return newDictValues(data, dict)
	case format.RLE:
		if typ != format.Boolean {
			break
		}
		levels, _, err := prefixed(data)
		if err != nil {
			return nil, err
		}
		return &rleBools{h: hybrid{b: levels, w: 1}}, nil
	case format.DeltaBinaryPacked:
		if typ != format.Int32 && typ != format.Int64 {
			break
		}
		d, err := newDelta(data)
		return &deltaInts{d: d, w: w}, err
	case format.DeltaLengthByteArray:
		if typ != format.ByteArray {
			break
		}
		return newDeltaLength(data)
	case format.DeltaByteArray:
		if typ != format.ByteArray && typ != format.FixedLenByteArray {
			break
		}
		prefixes, err := newDelta(data)
		if err != nil {
			return nil, err
		}
		rest, err := deltaEnd(data)
		if err != nil {
			return nil, err
		}
		suffixes, err := newDeltaLength(rest)
		return &deltaBytes{prefixes: prefixes, suffixes: suffixes, w: w}, err
	case format.ByteStreamSplit:
		if w == 0 {
			break
		}
		if len(data)%w != 0 {
			return nil, errors.New("the page's size is not a multiple of its values' size")
		}
		return &streamSplit{b: data, n: len(data) / w, out: make([]byte, w)}, nil
	}
	return nil, fmt.Errorf("the encoding %s of %s values is not supported", enc, typ)
}

type plainFixed struct {
	b []byte
	w int
}

func (p *plainFixed) next() ([]byte, error) {
	if len(p.b) < p.w {
		return nil, errPageShort
	}
	v := p.b[:p.w]
	p.b = p.b[p.w:]
	return v, nil
}

type plainBytes struct{ b []byte }

func (p *plainBytes) next() ([]byte, error) {
	v, rest, err := prefixed(p.b)
	p.b = rest
	return v, err
}

// prefixed is what follows a 4-byte length, and what is after that.
func prefixed(b []byte) (v, rest []byte, err error) {
	if len(b) < 4 {
		return nil, nil, errPageShort
	}
	n := binary.LittleEndian.Uint32(b)
	if b = b[4:]; uint64(n) > uint64(len(b)) {
		return nil, nil, errPageLength
	}
	return b[:n], b[n:], nil
}

type plainBools struct {
	b []byte
	i int
	v [1]byte
}

func (p *plainBools) next() ([]byte, error) {
	if p.i>>3 >= len(p.b) {
		return nil, errPageShort
	}
	p.v[0] = p.b[p.i>>3] >> (p.i & 7) & 1
	p.i++
	return p.v[:], nil
}

type rleBools struct {
	h hybrid
	v [1]byte
}

func (r *rleBools) next() ([]byte, error) {
	v, err := r.h.next()
	r.v[0] = byte(v)
	return r.v[:], err
}

// hybrid reads the RLE and bit-packing hybrid: levels, dictionary indexes
// and booleans, of w bits each (at most 32).
type hybrid struct {
	b      []byte
	w      int
	left   uint64 // values left in the run
	packed []byte // the run's values, bit-packed; nil: value repeats
	pos    int    // bits read of packed
	value  uint32
}

func (h *hybrid) next() (uint32, error) {
	for h.left == 0 {
		head, n := binary.Uvarint(h.b)
		if n <= 0 {
			return 0, errPageShort
		}
		h.b = h.b[n:]
		if head&1 == 1 {
			// Groups of 8 values, w bytes each. The last may be cut.
			groups := head >> 1
			if h.w > 0 {
				groups = min(groups, uint64(len(h.b)/h.w+1))
			}
			size := min(int(groups)*h.w, len(h.b))
			h.packed, h.pos = h.b[:size:size], 0
			if h.w == 0 {
				h.packed, h.value = nil, 0
			}
			h.b = h.b[size:]
			h.left = groups * 8
			continue
		}
		size := (h.w + 7) / 8
		if len(h.b) < size {
			return 0, errPageShort
		}
		h.packed, h.value = nil, 0
		for i, c := range h.b[:size] {
			h.value |= uint32(c) << (8 * i)
		}
		h.b = h.b[size:]
		h.left = head >> 1
	}
	h.left--
	if h.packed == nil {
		return h.value, nil
	}
	if h.pos+h.w > len(h.packed)*8 {
		return 0, errPageShort
	}
	v := unpack(h.packed, h.pos, h.w)
	h.pos += h.w
	return uint32(v), nil
}

// unpack is the w bits (at most 64) at bit pos of b, which holds them.
func unpack(b []byte, pos, w int) uint64 {
	if w == 0 {
		return 0
	}
	i, shift := pos>>3, pos&7
	var v uint64
	if len(b)-i >= 8 {
		v = binary.LittleEndian.Uint64(b[i:]) >> shift
	} else {
		for j, c := range b[i:] {
			v |= uint64(c) << (8 * j)
		}
		v >>= shift
	}
	if shift+w > 64 {
		v |= uint64(b[i+8]) << (64 - shift)
	}
	return v & (math.MaxUint64 >> (64 - w))
}

// dictionary holds the distinct values of a column chunk.
type dictionary struct {
	b    []byte
	w    int      // of each value; 0: at gives their places
	at   []uint32 // where each value's length is in b
	size int      // how many values
}

// load reads a dictionary page of n values, all PLAIN. p counts what the
// places of the values take.
func (d *dictionary) load(p *pages, typ format.Type, w int, n int32, b []byte) error {
	d.b, d.w, d.at, d.size = b, w, d.at[:0], int(n)
	switch {
	case typ == format.ByteArray:
		if int(n) > len(b)/4 { // each value has a length of 4 bytes
			return errPageShort
		}
		if more := int(n) - cap(d.at); more > 0 {
			if err := p.hold(4 * int64(more)); err != nil {
				return err
			}
			d.at = make([]uint32, 0, n)
		}
		for rest := b; len(d.at) < int(n); {
			d.at = append(d.at, uint32(len(b)-len(rest)))
			var err error
			if _, rest, err = prefixed(rest); err != nil {
				return err
			}
		}
	case w == 0:
		return fmt.Errorf("a dictionary of %s values is not supported", typ)
	case int64(n)*int64(w) > int64(len(b)):
		return errPageShort
	}
	return nil
}

func (d *dictionary) value(i uint32) ([]byte, error) {
	if uint64(i) >= uint64(d.size) {
		return nil, fmt.Errorf("the page refers to an entry past the end of a dictionary of %d", d.size)
	}
	if d.w > 0 {
		return d.b[int(i)*d.w : (int(i)+1)*d.w], nil
	}
	v, _, err := prefixed(d.b[d.at[i]:])
	return v, err
}

type dictValues struct {
	d *dictionary
	h hybrid
}

func newDictValues(data []byte, d *dictionary) (values, error) {
	v := &dictValues{d: d}
	if len(data) > 0 { // empty when every value is NULL
		if data[0] > 32 {
			return nil, errors.New("the page's dictionary indexes claim more than 32 bits")
		}
		v.h = hybrid{b: data[1:], w: int(data[0])}
	}
	return v, nil
}

func (v *dictValues) next() ([]byte, error) {
	i, err := v.h.next()
	if err != nil {
		return nil, err
	}
	return v.d.value(i)
}

// delta reads DELTA_BINARY_PACKED numbers.
type delta struct {
	b       []byte
	perMini int
	minis   int
	left    uint64 // values not read yet
	first   bool
	last    int64
	min     int64
	widths  []byte // of the block's miniblocks not read yet
	packed  []byte
	w, pos  int
	inMini  int // values left in the miniblock
}

const (
	maxDeltaBlock = 1 << 20 // values; writers use 128 or 1024
	maxDeltaMinis = 1 << 12
)

func newDelta(b []byte) (*delta, error) {
	t := &thrift{b: b} // the same varints
	block, minis, total, first := t.uvarint(), t.uvarint(), t.uvarint(), t.varint()
	if t.err != nil {
		return nil, errPageShort
	}
	if block == 0 || block > maxDeltaBlock || minis == 0 || minis > maxDeltaMinis || block%minis != 0 || block/minis%8 != 0 {
		return nil, errors.New("the page's deltas are in blocks of a size that is not valid")
	}
	return &delta{b: b[t.pos:], perMini: int(block / minis), minis: int(minis), left: total, first: true, last: first}, nil
}

// block reads a block's header.
func (d *delta) block() error {
	t := &thrift{b: d.b}
	d.min = t.varint()
	d.widths = t.take(uint64(d.minis))
	if t.err != nil {
		return errPageShort
	}
	d.b = d.b[t.pos:]
	return nil
}

// mini reads the next miniblock, which may be cut when it is the last.
func (d *delta) mini() error {
	if len(d.widths) == 0 {
		if err := d.block(); err != nil {
			return err
		}
	}
	d.w, d.widths = int(d.widths[0]), d.widths[1:]
	if d.w > 64 {
		return errors.New("the page's deltas claim more than 64 bits")
	}
	size := min(d.w*d.perMini/8, len(d.b))
	d.packed, d.b = d.b[:size:size], d.b[size:]
	d.pos, d.inMini = 0, d.perMini
	return nil
}

func (d *delta) next() (int64, error) {
	if d.left == 0 {
		return 0, errPageShort
	}
	d.left--
	if d.first {
		d.first = false
		return d.last, nil
	}
	if d.inMini == 0 {
		if err := d.mini(); err != nil {
			return 0, err
		}
	}
	d.inMini--
	if d.pos+d.w > len(d.packed)*8 {
		return 0, errPageShort
	}
	d.last += d.min + int64(unpack(d.packed, d.pos, d.w)) // wraps, by design
	d.pos += d.w
	return d.last, nil
}

// deltaEnd is what follows the deltas b starts with.
func deltaEnd(b []byte) ([]byte, error) {
	d, err := newDelta(b)
	if err != nil {
		return nil, err
	}
	for n := int64(min(d.left, math.MaxInt64)) - 1; n > 0; n -= int64(d.perMini) {
		if err := d.mini(); err != nil {
			return nil, err
		}
	}
	return d.b, nil
}

type deltaInts struct {
	d *delta
	w int
	v [8]byte
}

func (d *deltaInts) next() ([]byte, error) {
	v, err := d.d.next()
	binary.LittleEndian.PutUint64(d.v[:], uint64(v))
	return d.v[:d.w], err
}

type deltaLength struct {
	lengths *delta
	b       []byte
}

func newDeltaLength(data []byte) (*deltaLength, error) {
	lengths, err := newDelta(data)
	if err != nil {
		return nil, err
	}
	rest, err := deltaEnd(data)
	return &deltaLength{lengths: lengths, b: rest}, err
}

func (d *deltaLength) next() ([]byte, error) {
	n64, err := d.lengths.next()
	if err != nil {
		return nil, err
	}
	n := int64(int32(n64))
	if n < 0 || n > int64(len(d.b)) {
		return nil, errPageLength
	}
	v := d.b[:n]
	d.b = d.b[n:]
	return v, nil
}

// deltaBytes gives values that share a prefix with the one before.
type deltaBytes struct {
	prefixes *delta
	suffixes *deltaLength
	w        int
	last     []byte
}

func (d *deltaBytes) next() ([]byte, error) {
	n64, err := d.prefixes.next()
	if err != nil {
		return nil, err
	}
	suffix, err := d.suffixes.next()
	if err != nil {
		return nil, err
	}
	n := int64(int32(n64))
	if n < 0 || n > int64(len(d.last)) {
		return nil, errors.New("a value in the page shares more bytes with the one before than that has")
	}
	d.last = append(d.last[:n], suffix...)
	if d.w > 0 && len(d.last) != d.w {
		return nil, fmt.Errorf("a value in the page has %d bytes instead of %d", len(d.last), d.w)
	}
	return d.last, nil
}

// streamSplit is BYTE_STREAM_SPLIT: the first bytes of all values, then the
// second ones, and so on.
type streamSplit struct {
	b    []byte
	i, n int
	out  []byte
}

func (s *streamSplit) next() ([]byte, error) {
	if s.i >= s.n {
		return nil, errPageShort
	}
	for k := range s.out {
		s.out[k] = s.b[k*s.n+s.i]
	}
	s.i++
	return s.out, nil
}

// levelBits is how many bits a level of at most limit takes.
func levelBits(limit int) int { return bits.Len(uint(limit)) }
