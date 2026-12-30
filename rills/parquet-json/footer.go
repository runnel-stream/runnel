package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/parquet-go/parquet-go/format"
)

const (
	magic          = "PAR1"
	magicEncrypted = "PARE"
	// tailBytes end a file: the footer's length and the magic.
	tailBytes = 8
	// maxFooterBytes bounds a file's footer, which is held in memory.
	maxFooterBytes = 64 << 20
	// maxGroups and maxChunks bound the row groups of a file, and the
	// columns of all of them. Real ones take so many bytes that a footer of
	// maxFooterBytes does not hold more.
	maxGroups = 1 << 20
	maxChunks = 2 << 20
	// probeBytes of a page's header are read to see whether there is one,
	// firstProbeBytes at first.
	probeBytes      = 64 << 10
	firstProbeBytes = 4 << 10
)

// maxProbedBytes bounds what the search for the starts of the files reads of
// page headers, beyond as many bytes as the input has. A variable for the
// tests.
var maxProbedBytes int64 = 1 << 30

// extent is where one of the joined files is in the input.
type extent struct{ start, end int64 }

// footer is what this rill needs of a file's metadata.
type footer struct {
	schema    []element
	groups    []rowGroup
	chunks    int // in all groups
	encrypted bool
	// end is where the last thing the footer names ends, counted from the
	// file's start.
	end int64
	// first is where the first page that holds values is; 0: there is none.
	first int64
}

// element is one entry of the schema, a column or a group of columns.
type element struct {
	name       string
	typ        format.Type // -1: a group
	typeLength int32
	repetition format.FieldRepetitionType
	children   int32
	converted  int32 // -1: none
	scale      int32
	precision  int32
	logical    logical
}

// logical is a LogicalType: the id of its member of the union, and the
// parameters of those that have some.
type logical struct {
	id               int64
	scale, precision int32
	unit             int64
	bits             int64
	signed           bool
}

type rowGroup struct {
	rows   int64
	chunks []chunk
}

// chunk is one column's values within a row group.
type chunk struct {
	start  int64 // of its first page, from the file's start
	values int64
	typ    format.Type
	codec  format.CompressionCodec
}

// split finds the files joined in the input. Only a file's end says where
// it is, so it walks back from the end of the input. It reads every footer,
// so that nothing is written before all of them are known to be whole.
func split(ctx context.Context, f io.ReaderAt, size int64) ([]extent, error) {
	s := &search{ctx: ctx, f: f, left: size + maxProbedBytes}
	var files []extent
	for end := size; end > 0; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		start, err := s.findStart(end)
		if err != nil {
			switch len(files) {
			case 0:
				return nil, err
			case 1:
				return nil, fmt.Errorf("the last file of the input is whole, but not what is before it (bytes 0 to %d): %w", end, err)
			}
			return nil, fmt.Errorf("the last %d files of the input are whole, but not what is before them (bytes 0 to %d): %w", len(files), end, err)
		}
		files = append(files, extent{start, end})
		end = start
	}
	for i, j := 0, len(files)-1; i < j; i, j = i+1, j-1 {
		files[i], files[j] = files[j], files[i]
	}
	return files, nil
}

// search looks for the starts of the files of one input.
type search struct {
	ctx  context.Context
	f    io.ReaderAt
	left int64 // bytes that may still be read of page headers
	scan []byte
	head []byte
}

// findStart is where the file that ends at end starts.
func (s *search) findStart(end int64) (int64, error) {
	f := s.f
	b, err := readFooter(f, end)
	if err != nil {
		return 0, err
	}
	meta, err := parseFooter(b)
	if err != nil {
		return 0, err
	}
	dataEnd := end - tailBytes - int64(len(b)) // where the footer starts
	at := func(off int64, want string) bool {
		var m [4]byte
		if off < 0 {
			return false
		}
		_, err := f.ReadAt(m[:], off)
		return err == nil && string(m[:]) == want
	}
	// The footer follows the last thing it names, in nearly every file.
	// In others there is more between them, so the file starts sooner: look
	// for the nearest start that has the first page the footer names at its
	// place.
	start := dataEnd - meta.end
	if !at(start, magic) {
		if start, err = s.lastStart(start, dataEnd, meta.first); err != nil {
			return 0, err
		}
	}
	if start > 0 && !at(start-4, magic) {
		return 0, fmt.Errorf("the file starts at byte %d, but what is before it is not the end of a Parquet file", start)
	}
	return start, nil
}

// lastStart is the last place before latest where a file starts whose first
// page is first bytes after it (0: the file has no pages) and whose data
// ends at end.
func (s *search) lastStart(latest, end, first int64) (int64, error) {
	const window = 1 << 20
	if s.scan == nil {
		s.scan = make([]byte, window)
	}
	for hi := latest + int64(len(magic)) - 1; hi >= int64(len(magic)); {
		if err := s.ctx.Err(); err != nil {
			return 0, err
		}
		lo := max(hi-window, 0)
		b := s.scan[:hi-lo]
		if _, err := s.f.ReadAt(b, lo); err != nil {
			return 0, fmt.Errorf("reading the spooled input: %w", err)
		}
		for i := len(b) - len(magic); i >= 0; i-- {
			if b[i] != 'P' || string(b[i:i+len(magic)]) != magic {
				continue
			}
			start := lo + int64(i)
			if first == 0 {
				return start, nil
			}
			ok, err := s.probe(start+first, end)
			if err != nil {
				return 0, err
			}
			if ok {
				return start, nil
			}
		}
		if lo == 0 {
			break
		}
		hi = lo + int64(len(magic)) - 1
	}
	return 0, errors.New("no PAR1 is where it should start, so it is not a whole Parquet file")
}

// probe tells whether a page's header seems to be at pos, in a file whose
// data ends at end.
func (s *search) probe(pos, end int64) (bool, error) {
	for size := int64(firstProbeBytes); ; size = probeBytes {
		if err := s.ctx.Err(); err != nil {
			return false, err
		}
		n := min(size, end-pos)
		if pos < 0 || n <= 0 { // below 0: the footer's place is absurd
			return false, nil
		}
		// Each try costs something, however few bytes it reads.
		if s.left -= max(n, firstProbeBytes); s.left < 0 {
			return false, errors.New("the file's footer does not say where it starts, and too many places look like its start")
		}
		if s.head == nil {
			s.head = make([]byte, probeBytes)
		}
		if _, err := s.f.ReadAt(s.head[:n], pos); err != nil {
			return false, fmt.Errorf("reading the spooled input: %w", err)
		}
		t := &thrift{b: s.head[:n]}
		h := parsePageHeader(t)
		ok := h.typ >= 0 && h.compressed >= 0 && h.uncompressed >= 0
		switch {
		case t.err == nil:
			return ok, nil
		case !errors.Is(t.err, errShort) || n < size:
			return false, nil
		case size == probeBytes:
			// A long header, with the page's smallest and largest value: the
			// kind and sizes come first.
			return ok, nil
		}
	}
}

// readFooter reads the footer of the file that ends at end.
func readFooter(f io.ReaderAt, end int64) ([]byte, error) {
	if end < int64(len(magic))+tailBytes {
		return nil, fmt.Errorf("%d bytes are too few for a Parquet file", end)
	}
	var tail [tailBytes]byte
	if _, err := f.ReadAt(tail[:], end-tailBytes); err != nil {
		return nil, fmt.Errorf("reading the spooled input: %w", err)
	}
	switch string(tail[4:]) {
	case magic:
	case magicEncrypted:
		return nil, errors.New("the file is encrypted, which is not supported")
	default:
		return nil, errors.New("it does not end with PAR1: it is not Parquet, is cut short, or has other bytes after its end")
	}
	n := int64(binary.LittleEndian.Uint32(tail[:4]))
	if n > end-tailBytes-int64(len(magic)) {
		return nil, fmt.Errorf("the footer claims %d bytes, more than there are before it", n)
	}
	if n > maxFooterBytes {
		return nil, fmt.Errorf("the footer is %d bytes, more than the %d this rill reads", n, maxFooterBytes)
	}
	b := make([]byte, n)
	if _, err := f.ReadAt(b, end-tailBytes-n); err != nil {
		return nil, fmt.Errorf("reading the spooled input: %w", err)
	}
	return b, nil
}

// parseFooter reads a FileMetaData.
func parseFooter(b []byte) (*footer, error) {
	t := &thrift{b: b}
	m := &footer{end: int64(len(magic))}
	t.fields(func(id int64, typ byte) bool {
		switch id {
		case 2:
			t.list(typ, tStruct, func() {
				if len(m.schema) == maxNodes {
					t.fail(fmt.Errorf("its schema has more than %d columns and groups", maxNodes))
				}
				if e := parseElement(t); t.err == nil {
					m.schema = append(m.schema, e)
				}
			})
		case 4:
			t.list(typ, tStruct, func() {
				if len(m.groups) == maxGroups {
					t.fail(fmt.Errorf("it has more than %d row groups", maxGroups))
				}
				if g := m.parseGroup(t); t.err == nil {
					m.groups = append(m.groups, g)
				}
			})
		case 8:
			m.encrypted = true
			return false
		default:
			return false
		}
		return true
	})
	switch {
	case t.err != nil:
		return nil, fmt.Errorf("the footer is damaged: %w", t.err)
	case m.encrypted:
		return nil, errors.New("the file is encrypted, which is not supported")
	case t.pos != len(b):
		return nil, errors.New("the footer is damaged: it holds more than the file's metadata")
	case len(m.schema) == 0:
		return nil, errors.New("the footer is damaged: it has no schema")
	}
	return m, nil
}

func parseElement(t *thrift) element {
	e := element{typ: -1, converted: -1}
	named, group := false, false
	t.fields(func(id int64, typ byte) bool {
		switch id {
		case 1:
			e.typ = format.Type(t.int32(typ))
			if e.typ < 0 {
				t.fail(errors.New("a column has an unknown type"))
			}
		case 2:
			e.typeLength = t.int32(typ)
		case 3:
			e.repetition = format.FieldRepetitionType(t.int32(typ))
			if e.repetition < format.Required || e.repetition > format.Repeated {
				t.fail(errors.New("a column has an unknown repetition"))
			}
		case 4:
			e.name, named = t.string(typ, maxNameBytes), true
		case 5:
			e.children, group = t.int32(typ), true
		case 6:
			e.converted = t.int32(typ)
		case 7:
			e.scale = t.int32(typ)
		case 8:
			e.precision = t.int32(typ)
		case 10:
			if typ != tStruct {
				return false
			}
			t.fields(func(id int64, typ byte) bool {
				if typ != tStruct {
					return false
				}
				e.logical = parseLogical(t, id)
				return true
			})
		default:
			return false
		}
		return true
	})
	switch {
	case !named:
		t.fail(errors.New("a column has no name"))
	case e.typ < 0 && !group:
		t.fail(errors.New("a column has neither a type nor columns of its own"))
	}
	return e
}

// The members of LogicalType that change how a value is written.
const (
	logicalString    = 1
	logicalMap       = 2
	logicalList      = 3
	logicalEnum      = 4
	logicalDecimal   = 5
	logicalDate      = 6
	logicalTime      = 7
	logicalTimestamp = 8
	logicalInteger   = 10
	logicalJSON      = 12
	logicalUUID      = 14
	logicalFloat16   = 15
)

// The members of TimeUnit.
const (
	unitMillis = 1
	unitMicros = 2
	unitNanos  = 3
)

func parseLogical(t *thrift, member int64) logical {
	l := logical{id: member}
	t.fields(func(id int64, typ byte) bool {
		switch {
		case member == logicalDecimal && id == 1:
			l.scale = t.int32(typ)
		case member == logicalDecimal && id == 2:
			l.precision = t.int32(typ)
		case (member == logicalTime || member == logicalTimestamp) && id == 2 && typ == tStruct:
			t.fields(func(id int64, _ byte) bool {
				l.unit = id
				return false
			})
		case member == logicalInteger && id == 1:
			l.bits = t.int(typ)
		case member == logicalInteger && id == 2:
			l.signed = t.bool(typ)
		default:
			return false
		}
		return true
	})
	return l
}

func (m *footer) parseGroup(t *thrift) rowGroup {
	g := rowGroup{rows: -1}
	t.fields(func(id int64, typ byte) bool {
		switch id {
		case 1:
			t.list(typ, tStruct, func() {
				if m.chunks++; m.chunks > maxChunks {
					t.fail(fmt.Errorf("its row groups have more than %d columns together", maxChunks))
				}
				if c := m.parseChunk(t); t.err == nil {
					g.chunks = append(g.chunks, c)
				}
			})
		case 3:
			g.rows = t.int(typ)
		default:
			return false
		}
		return true
	})
	if t.err == nil && g.rows < 0 {
		t.fail(errors.New("a row group has no number of rows"))
	}
	return g
}

func (m *footer) parseChunk(t *thrift) chunk {
	var c chunk
	var hasMeta bool
	var offsetIndex, columnIndex, bloom struct{ off, n int64 }
	var size, dataPage, dictPage int64
	t.fields(func(id int64, typ byte) bool {
		switch id {
		case 1:
			if t.string(typ, math.MaxInt32) != "" {
				t.fail(errors.New("a column's values are in another file"))
			}
		case 3:
			if typ != tStruct {
				return false
			}
			hasMeta = true
			t.fields(func(id int64, typ byte) bool {
				switch id {
				case 1:
					c.typ = format.Type(t.int32(typ))
				case 4:
					c.codec = format.CompressionCodec(t.int32(typ))
				case 5:
					c.values = t.int(typ)
				case 7:
					size = t.int(typ)
				case 9:
					dataPage = t.int(typ)
				case 11:
					dictPage = t.int(typ)
				case 14:
					bloom.off = t.int(typ)
				case 15:
					bloom.n = t.int(typ)
				default:
					return false
				}
				return true
			})
		case 4:
			offsetIndex.off = t.int(typ)
		case 5:
			offsetIndex.n = t.int(typ)
		case 6:
			columnIndex.off = t.int(typ)
		case 7:
			columnIndex.n = t.int(typ)
		case 8, 9:
			m.encrypted = true
			return false
		default:
			return false
		}
		return true
	})
	if t.err != nil || m.encrypted {
		return c
	}
	c.start = dataPage
	if dictPage > 0 && dictPage < dataPage {
		c.start = dictPage
	}
	if !hasMeta || c.values < 0 || size < 0 || c.start < int64(len(magic)) {
		t.fail(errors.New("a column's place in the file is missing or wrong"))
		return c
	}
	if m.first == 0 && c.values > 0 {
		m.first = c.start
	}
	for _, s := range []struct{ off, n int64 }{{c.start, size}, offsetIndex, columnIndex, bloom} {
		if e := s.off + s.n; s.off > 0 && s.n >= 0 && e > m.end {
			m.end = e
		}
	}
	return c
}
