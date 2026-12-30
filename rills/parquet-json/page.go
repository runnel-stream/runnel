package main

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/parquet-go/parquet-go/format"
	"github.com/pierrec/lz4/v4"
)

const (
	// maxPageBytes bounds one page, compressed and decompressed.
	maxPageBytes = 256 << 20
	// maxPageHeaderBytes bounds a page's header, which may hold the
	// smallest and largest value of the page.
	maxPageHeaderBytes = 16 << 20
)

// maxOpenBytes bounds the pages held at once: a data page and a dictionary,
// with the index of its values, of each column that is read. A variable for the tests.
var maxOpenBytes int64 = 2 << 30

// pages reads the pages of a file. Its buffers are shared by the columns.
type pages struct {
	f    io.ReaderAt
	file extent
	open int64 // bytes held in the columns' pages
	head []byte
	comp []byte

	src    bytes.Reader
	gzip   *gzip.Reader
	brotli *brotli.Reader
	zstd   *zstd.Decoder
}

func (p *pages) close() {
	if p.zstd != nil {
		p.zstd.Close()
	}
}

// pageHeader is what this rill needs of a PageHeader.
type pageHeader struct {
	typ                      format.PageType
	uncompressed, compressed int32
	crc                      *int32
	values                   int32
	encoding                 format.Encoding
	defEncoding, repEncoding format.Encoding
	defBytes, repBytes       int32
	stored                   bool // v2: the values are not compressed
	hasV1, hasV2, hasDict    bool
}

// column is the state of reading one column of a row group: the levels and
// the value it stands at.
type column struct {
	*leaf
	p     *pages
	codec format.CompressionCodec
	pos   int64 // of the next page, from the file's start
	left  int64 // values in the pages not read yet
	page  []byte
	dbuf  []byte
	dict  *dictionary
	dicts dictionary

	inPage     int64 // entries left in the page
	reps, defs hybrid
	vals       values

	rep, def int
	end      bool // past the last entry; rep is 0 then
}

// start puts the column at the first entry of a chunk.
func (c *column) start(ch chunk) error {
	if ch.typ != c.typ {
		return c.wrap(fmt.Errorf("a row group holds %s values, the schema says %s", ch.typ, c.typ))
	}
	c.codec, c.pos, c.left = ch.codec, ch.start, ch.values
	c.dict, c.vals, c.inPage, c.end = nil, nil, 0, false
	return c.advance()
}

func (c *column) wrap(err error) error {
	return fmt.Errorf("column %q: %w", c.path(), err)
}

// advance goes to the next entry.
func (c *column) advance() error {
	for c.inPage == 0 {
		if c.left == 0 {
			c.end, c.rep, c.def = true, 0, -1
			return nil
		}
		if err := c.nextPage(); err != nil {
			return c.wrap(fmt.Errorf("the page at byte %d: %w", c.pos, err))
		}
	}
	c.inPage--
	c.rep, c.def = 0, c.maxDef
	if c.maxRep > 0 {
		v, err := c.reps.next()
		if err == nil && int64(v) > int64(c.maxRep) {
			err = fmt.Errorf("a repetition level is more than %d", c.maxRep)
		}
		if err != nil {
			return c.wrap(err)
		}
		c.rep = int(v)
	}
	if c.maxDef > 0 {
		v, err := c.defs.next()
		if err == nil && int64(v) > int64(c.maxDef) {
			err = fmt.Errorf("a definition level is more than %d", c.maxDef)
		}
		if err != nil {
			return c.wrap(err)
		}
		c.def = int(v)
	}
	return nil
}

// nextPage reads the page at c.pos and leaves c.pos after it.
func (c *column) nextPage() error {
	h, n, err := c.p.header(c.pos)
	if err != nil {
		return err
	}
	if h.uncompressed < 0 || h.compressed < 0 || h.values < 0 || h.defBytes < 0 || h.repBytes < 0 {
		return errors.New("its header holds a negative size")
	}
	if h.uncompressed > maxPageBytes || h.compressed > maxPageBytes {
		return fmt.Errorf("it is %d bytes (%d compressed), more than the %d this rill reads", h.uncompressed, h.compressed, maxPageBytes)
	}
	body := c.pos + n
	next := body + int64(h.compressed)
	if next > c.p.file.end-c.p.file.start {
		return fmt.Errorf("it claims %d bytes, more than the file has left", h.compressed)
	}
	switch {
	case h.typ == format.DataPage && h.hasV1, h.typ == format.DataPageV2 && h.hasV2:
		if int64(h.values) > c.left {
			return fmt.Errorf("the column has more values than the footer says (%d too many)", int64(h.values)-c.left)
		}
	case h.typ == format.DictionaryPage && h.hasDict:
		if c.dict != nil {
			return errors.New("it is a second dictionary")
		}
	case h.typ == format.IndexPage:
		c.pos = next
		return nil
	default:
		return fmt.Errorf("it is of an unknown kind (%d)", h.typ)
	}
	if h.typ == format.DictionaryPage {
		if h.encoding != format.Plain && h.encoding != format.PlainDictionary {
			return fmt.Errorf("the encoding %s of a dictionary is not supported", h.encoding)
		}
		if err := c.p.body(&c.dbuf, body, h, c.codec, 0); err != nil {
			return err
		}
		if err := c.dicts.load(c.p, c.typ, c.width, h.values, c.dbuf); err != nil {
			return err
		}
		c.dict = &c.dicts
		c.pos = next
		return nil
	}
	levels := int64(h.repBytes) + int64(h.defBytes) // 0 in a v1 page
	if levels > int64(h.compressed) || levels > int64(h.uncompressed) {
		return errors.New("its levels claim more bytes than it has")
	}
	if err := c.p.body(&c.page, body, h, c.codec, int(levels)); err != nil {
		return err
	}
	b := c.page
	level := func(limit int, enc format.Encoding, size int32) (hybrid, error) {
		if h.typ == format.DataPageV2 {
			l := b[:size]
			b = b[size:]
			return hybrid{b: l, w: levelBits(limit)}, nil
		}
		if limit == 0 {
			return hybrid{}, nil
		}
		if enc != format.RLE {
			return hybrid{}, fmt.Errorf("its levels are in the encoding %s, which is not supported", enc)
		}
		l, rest, err := prefixed(b)
		b = rest
		return hybrid{b: l, w: levelBits(limit)}, err
	}
	if c.reps, err = level(c.maxRep, h.repEncoding, h.repBytes); err != nil {
		return err
	}
	if c.defs, err = level(c.maxDef, h.defEncoding, h.defBytes); err != nil {
		return err
	}
	if len(b) == 0 && h.values > 0 {
		c.vals = none{} // every value is NULL
	} else if h.values > 0 {
		if c.vals, err = newValues(h.encoding, c.typ, c.width, b, c.dict); err != nil {
			return err
		}
	}
	c.inPage = int64(h.values)
	c.left -= c.inPage
	c.pos = next
	return nil
}

// none is a page without values.
type none struct{}

func (none) next() ([]byte, error) { return nil, errPageShort }

// header reads the page header at pos and how many bytes it takes.
func (p *pages) header(pos int64) (pageHeader, int64, error) {
	left := p.file.end - p.file.start - pos
	if left <= 0 {
		return pageHeader{}, 0, errors.New("it is past the end of the file")
	}
	for size := int64(4 << 10); ; size *= 8 {
		n := min(size, left, maxPageHeaderBytes)
		if int64(cap(p.head)) < n {
			p.head = make([]byte, n)
		}
		b := p.head[:n]
		if _, err := p.f.ReadAt(b, p.file.start+pos); err != nil {
			return pageHeader{}, 0, fmt.Errorf("reading the spooled input: %w", err)
		}
		t := &thrift{b: b}
		h := parsePageHeader(t)
		if t.err == nil {
			return h, int64(t.pos), nil
		}
		if n < size || !errors.Is(t.err, errShort) {
			return pageHeader{}, 0, fmt.Errorf("its header is damaged: %w", t.err)
		}
	}
}

func parsePageHeader(t *thrift) pageHeader {
	h := pageHeader{typ: -1, uncompressed: -1, compressed: -1}
	t.fields(func(id int64, typ byte) bool {
		switch id {
		case 1:
			h.typ = format.PageType(t.int32(typ))
		case 2:
			h.uncompressed = t.int32(typ)
		case 3:
			h.compressed = t.int32(typ)
		case 4:
			crc := t.int32(typ)
			h.crc = &crc
		case 5, 7, 8:
			if typ != tStruct {
				return false
			}
			t.fields(func(field int64, typ byte) bool {
				switch {
				case field == 1:
					h.values = t.int32(typ)
				case id == 8 && field == 4, id != 8 && field == 2:
					h.encoding = format.Encoding(t.int32(typ))
				case id == 5 && field == 3:
					h.defEncoding = format.Encoding(t.int32(typ))
				case id == 5 && field == 4:
					h.repEncoding = format.Encoding(t.int32(typ))
				case id == 8 && field == 5:
					h.defBytes = t.int32(typ)
				case id == 8 && field == 6:
					h.repBytes = t.int32(typ)
				case id == 8 && field == 7:
					h.stored = !t.bool(typ)
				default:
					return false
				}
				return true
			})
			h.hasV1 = h.hasV1 || id == 5
			h.hasDict = h.hasDict || id == 7
			h.hasV2 = h.hasV2 || id == 8
		default:
			return false
		}
		return true
	})
	return h
}

// hold counts n more bytes that the columns are about to keep.
func (p *pages) hold(n int64) error {
	if p.open += n; p.open > maxOpenBytes {
		return fmt.Errorf("the columns' pages take more than %d bytes together: read fewer columns with columns in the config", maxOpenBytes)
	}
	return nil
}

// body reads a page into *buf, decompressed. Its first levels bytes are
// never compressed.
func (p *pages) body(buf *[]byte, pos int64, h pageHeader, codec format.CompressionCodec, levels int) error {
	size := int(h.uncompressed)
	if cap(*buf) < size {
		if err := p.hold(int64(size - cap(*buf))); err != nil {
			return err
		}
		*buf = make([]byte, size)
	}
	dst := (*buf)[:size]
	*buf = dst
	stored := codec == format.Uncompressed || h.stored
	src := dst
	if !stored {
		if cap(p.comp) < int(h.compressed) {
			p.comp = make([]byte, h.compressed)
		}
		src = p.comp[:h.compressed]
	} else if h.compressed != h.uncompressed {
		return fmt.Errorf("it is not compressed, but its sizes differ (%d and %d)", h.compressed, h.uncompressed)
	}
	if _, err := p.f.ReadAt(src, p.file.start+pos); err != nil {
		return fmt.Errorf("reading the spooled input: %w", err)
	}
	if h.crc != nil && crc32.ChecksumIEEE(src) != uint32(*h.crc) {
		return errors.New("its checksum is wrong: it is damaged")
	}
	if stored {
		return nil
	}
	copy(dst, src[:levels])
	if err := p.decompress(codec, dst[levels:], src[levels:]); err != nil {
		return fmt.Errorf("decompressing it: %w", err)
	}
	return nil
}

// decompress fills dst from src, which must decompress to exactly len(dst)
// bytes: no more is ever decompressed, except by zstd, which stops at
// maxPageBytes.
func (p *pages) decompress(codec format.CompressionCodec, dst, src []byte) error {
	wrong := fmt.Errorf("it is not the %d bytes its header says", len(dst))
	if len(src) == 0 && len(dst) == 0 {
		return nil // a v2 page of NULLs
	}
	p.src.Reset(src)
	fill := func(r io.Reader) error {
		if _, err := io.ReadFull(r, dst); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return wrong
			}
			return err
		}
		var more [1]byte
		if n, err := io.ReadFull(r, more[:]); n > 0 {
			return wrong
		} else if !errors.Is(err, io.EOF) {
			return err
		}
		return nil
	}
	switch codec {
	case format.Snappy:
		n, err := snappy.DecodedLen(src)
		if err != nil {
			return err
		}
		if n != len(dst) {
			return wrong
		}
		_, err = snappy.Decode(dst, src)
		return err
	case format.Gzip:
		var err error
		if p.gzip == nil {
			p.gzip, err = gzip.NewReader(&p.src)
		} else {
			err = p.gzip.Reset(&p.src)
		}
		if err != nil {
			p.gzip = nil
			return err
		}
		return fill(p.gzip)
	case format.Brotli:
		if p.brotli == nil {
			p.brotli = brotli.NewReader(nil)
		}
		if err := p.brotli.Reset(&p.src); err != nil {
			return err
		}
		return fill(p.brotli)
	case format.Zstd:
		if p.zstd == nil {
			var err error
			if p.zstd, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxPageBytes)); err != nil {
				return err
			}
		}
		out, err := p.zstd.DecodeAll(src, dst[:0])
		if err != nil {
			return err
		}
		if len(out) != len(dst) {
			return wrong
		}
		copy(dst, out) // out is dst, unless DecodeAll grew it
		return nil
	case format.Lz4Raw:
		n, err := lz4.UncompressBlock(src, dst)
		if err != nil || n != len(dst) {
			return wrong
		}
		return nil
	}
	return fmt.Errorf("the compression %s is not supported", codec)
}
