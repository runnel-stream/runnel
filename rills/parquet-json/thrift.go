package main

import (
	"errors"
	"fmt"
	"math"
)

// The types of Thrift's compact protocol.
const (
	tTrue   = 1
	tFalse  = 2
	tI8     = 3
	tI16    = 4
	tI32    = 5
	tI64    = 6
	tDouble = 7
	tBinary = 8
	tList   = 9
	tSet    = 10
	tMap    = 11
	tStruct = 12
	tUUID   = 13
)

// maxThriftDepth is how deep a value that is skipped may nest.
const maxThriftDepth = 64

// errShort: the bytes end within the value.
var errShort = errors.New("it ends too early")

// thrift reads Thrift's compact protocol, which Parquet's footers and page
// headers are written in. It never trusts a length: whatever a list or a
// string claims to hold, it allocates only as bytes are read. The first
// error sticks, and every read after it gives zero.
type thrift struct {
	b   []byte
	pos int
	err error
}

func (t *thrift) fail(err error) {
	if t.err == nil {
		t.err = err
	}
}

func (t *thrift) byte() byte {
	if t.err != nil {
		return 0
	}
	if t.pos >= len(t.b) {
		t.fail(errShort)
		return 0
	}
	c := t.b[t.pos]
	t.pos++
	return c
}

func (t *thrift) uvarint() uint64 {
	var v uint64
	for shift := 0; shift < 64; shift += 7 {
		c := t.byte()
		v |= uint64(c&0x7f) << shift
		if c < 0x80 {
			return v
		}
	}
	t.fail(errors.New("a number in it is too long"))
	return 0
}

func (t *thrift) varint() int64 {
	u := t.uvarint()
	return int64(u>>1) ^ -int64(u&1)
}

func (t *thrift) take(n uint64) []byte {
	if t.err != nil {
		return nil
	}
	if n > uint64(len(t.b)-t.pos) {
		t.fail(errShort)
		return nil
	}
	b := t.b[t.pos : t.pos+int(n)]
	t.pos += int(n)
	return b
}

// fields calls f with the id and type of each field of a struct. f reads
// the field's value and returns true, or returns false to have it skipped.
func (t *thrift) fields(f func(id int64, typ byte) bool) {
	id := int64(0)
	for t.err == nil {
		h := t.byte()
		if h == 0 {
			return
		}
		if d := h >> 4; d != 0 {
			id += int64(d)
		} else {
			id = t.varint()
		}
		if t.err == nil && !f(id, h&0x0f) {
			t.skip(h&0x0f, 0)
		}
	}
}

// list calls f for each element of a list, whose type must be elem.
func (t *thrift) list(typ, elem byte, f func()) {
	if typ != tList {
		t.fail(errors.New("a field is not the list it should be"))
		return
	}
	h := t.byte()
	n := uint64(h >> 4)
	if n == 15 {
		n = t.uvarint()
	}
	if n > 0 && h&0x0f != elem {
		t.fail(errors.New("a list holds values of the wrong type"))
	}
	for ; n > 0 && t.err == nil; n-- {
		f()
	}
}

func (t *thrift) int(typ byte) int64 {
	switch typ {
	case tI8:
		return int64(int8(t.byte()))
	case tI16, tI32, tI64:
		return t.varint()
	}
	t.fail(errors.New("a field is not the number it should be"))
	return 0
}

func (t *thrift) int32(typ byte) int32 {
	v := t.int(typ)
	if v < math.MinInt32 || v > math.MaxInt32 {
		t.fail(errors.New("a number in it is out of range"))
	}
	return int32(v)
}

func (t *thrift) bool(typ byte) bool {
	if typ != tTrue && typ != tFalse {
		t.fail(errors.New("a field is not the boolean it should be"))
	}
	return typ == tTrue
}

// string reads a string of at most most bytes.
func (t *thrift) string(typ byte, most uint64) string {
	if typ != tBinary {
		t.fail(errors.New("a field is not the string it should be"))
		return ""
	}
	n := t.uvarint()
	if n > most && n <= uint64(len(t.b)-t.pos) {
		t.fail(fmt.Errorf("a name is %d bytes, more than %d", n, most))
	}
	return string(t.take(n))
}

// skip reads past a field's value. Every element of a list or map takes at
// least one byte, so the bytes bound the loops.
func (t *thrift) skip(typ byte, depth int) {
	if depth > maxThriftDepth {
		t.fail(errors.New("it nests too deep"))
	}
	if t.err != nil {
		return
	}
	element := func(typ byte) {
		if typ == tTrue || typ == tFalse {
			t.byte()
			return
		}
		t.skip(typ, depth+1)
	}
	switch typ {
	case tTrue, tFalse: // the type is the value
	case tI8:
		t.byte()
	case tI16, tI32, tI64:
		t.uvarint()
	case tDouble:
		t.take(8)
	case tUUID:
		t.take(16)
	case tBinary:
		t.take(t.uvarint())
	case tList, tSet:
		h := t.byte()
		n := uint64(h >> 4)
		if n == 15 {
			n = t.uvarint()
		}
		for ; n > 0 && t.err == nil; n-- {
			element(h & 0x0f)
		}
	case tMap:
		n := t.uvarint()
		if n == 0 {
			return
		}
		h := t.byte()
		for ; n > 0 && t.err == nil; n-- {
			element(h >> 4)
			element(h & 0x0f)
		}
	case tStruct:
		for t.err == nil {
			h := t.byte()
			if h == 0 {
				return
			}
			if h>>4 == 0 {
				t.varint() // the field's id
			}
			t.skip(h&0x0f, depth+1)
		}
	default:
		t.fail(fmt.Errorf("it holds a value of an unknown type (%d)", typ))
	}
}
