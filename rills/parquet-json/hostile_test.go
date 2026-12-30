package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"

	"runnel.stream/runnel/rills/internal/rill"
)

// allocated is how many bytes f takes from the heap, in all.
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func group(name string, children int32) format.SchemaElement {
	e := format.SchemaElement{Name: name}
	e.NumChildren.V, e.NumChildren.Valid = children, true
	return e
}

func int64Column(name string) format.SchemaElement {
	e := format.SchemaElement{Name: name}
	e.Type.V, e.Type.Valid = format.Int64, true
	return e
}

// rawFile is a file with a footer the test wrote byte by byte.
func rawFile(footer []byte) []byte {
	return slicesJoin([]byte("PAR1"), footer, binary.LittleEndian.AppendUint32(nil, uint32(len(footer))), []byte("PAR1"))
}

// Long names of nested groups are not repeated for each column under them.
func TestLongPathsTakeNoMemory(t *testing.T) {
	const columns = 2000
	var elems []format.SchemaElement
	for range 20 {
		elems = append(elems, group(strings.Repeat("g", 4000), 1))
	}
	elems[len(elems)-1].NumChildren.V = columns
	for i := range columns {
		elems = append(elems, int64Column(fmt.Sprint("c", i)))
	}
	in := crafted(t, format.FileMetaData{Schema: elems, RowGroups: []format.RowGroup{}}, nil)
	var code int
	var errb string
	if d := allocated(func() { code, _, errb = runJSON(t, `{}`, in) }); d > 20<<20 {
		t.Errorf("%d MiB allocated for a file of %d KiB", d>>20, len(in)>>10)
	}
	if code != 0 {
		t.Errorf("exit %d, stderr %s", code, errb)
	}
}

// An error names a nested column with its groups, but not at any length.
func TestErrorPath(t *testing.T) {
	long := strings.Repeat("é", 1000)
	for name, c := range map[string]struct{ group, want string }{
		"short": {"in", `column "in.v": `},
		"long":  {long, `column "` + strings.Repeat("é", 100) + `...": `},
	} {
		col := int64Column("v")
		chunk := format.ColumnChunk{MetaData: format.ColumnMetaData{Type: format.Int32, NumValues: 1, DataPageOffset: 4}}
		in := crafted(t, format.FileMetaData{Schema: []format.SchemaElement{group("s", 1), group(c.group, 1), col},
			RowGroups: []format.RowGroup{{NumRows: 1, Columns: []format.ColumnChunk{chunk}}}}, nil)
		code, _, errb := runJSON(t, `{}`, in)
		if code != 1 || !strings.Contains(errb, c.want) {
			t.Errorf("%s: exit %d, stderr %.600q, want %q", name, code, errb, c.want)
		}
	}
	col := int64Column(long)
	in := crafted(t, format.FileMetaData{Schema: []format.SchemaElement{group("s", 1), col}, RowGroups: []format.RowGroup{}}, nil)
	if code, _, errb := runJSON(t, `{"columns":["nope"]}`, in); code != 1 || len(errb) > 500 || !strings.Contains(errb, "it has ") {
		t.Errorf("columns: exit %d, %d bytes in stderr", code, len(errb))
	}
}

// What a footer decodes to is bounded, not only its own size.
func TestFooterCounts(t *testing.T) {
	list := func(field byte, n int, item ...byte) []byte { // of structs
		return append(binary.AppendUvarint([]byte{field<<4 | tList, 0xf0 | tStruct}, uint64(n)), bytes.Repeat(item, n)...)
	}
	leaf := []byte{1<<4 | tI32, 4, 3<<4 | tBinary, 1, 'c', 0} // INT64, the name c
	root := []byte{4<<4 | tBinary, 1, 's', 1<<4 | tI32, 2, 0} // 1 child
	schema := slicesJoin([]byte{2<<4 | tList, 2<<4 | tStruct}, root, leaf)
	// Metadata with only the page's offset.
	chunk := []byte{3<<4 | tStruct, 9<<4 | tI64, 8, 0, 0}
	for name, c := range map[string]struct {
		footer []byte
		want   string
	}{
		"empty elements":    {append(list(2, 20<<20, 0), 0), "a column has no name"},
		"no type":           {append(list(2, 5<<20, 4<<4|tBinary, 0, 0), 0), "neither a type nor columns"},
		"elements":          {append(list(2, 2<<20, leaf...), 0), "more than 100000 columns and groups"},
		"row groups":        {slicesJoin(schema, list(2, 5<<20, 3<<4|tI64, 0, 0), []byte{0}), "more than 1048576 row groups"},
		"columns of groups": {slicesJoin(schema, []byte{2<<4 | tList, 1<<4 | tStruct}, list(1, 5<<20, chunk...), []byte{2<<4 | tI64, 0, 0, 0}), "more than 2097152 columns together"},
		"long name": {slicesJoin([]byte{2<<4 | tList, 1<<4 | tStruct, 4<<4 | tBinary}, binary.AppendUvarint(nil, 20<<20), make([]byte, 20<<20),
			[]byte{1<<4 | tI32, 2, 0, 0}), "a name is 20971520 bytes, more than 4096"},
	} {
		t.Run(name, func(t *testing.T) {
			in := rawFile(c.footer)
			t.Logf("a footer of %d MiB", len(c.footer)>>20)
			var code int
			var errb string
			// The footer itself, and slices that grew to the limit.
			most := uint64(len(c.footer)) + 300<<20
			if d := allocated(func() { code, _, errb = runJSON(t, `{}`, in) }); d > most {
				t.Errorf("%d MiB allocated", d>>20)
			}
			if code != 1 || !strings.Contains(errb, c.want) {
				t.Errorf("exit %d, stderr %.300q, want %q", code, errb, c.want)
			}
		})
	}
}

// counted counts what is read, and may cancel after so many reads.
type counted struct {
	r      io.ReaderAt
	bytes  int64
	reads  int
	after  int
	cancel func()
}

func (c *counted) ReadAt(p []byte, off int64) (int, error) {
	c.bytes += int64(len(p))
	if c.reads++; c.reads == c.after {
		c.cancel()
	}
	return c.r.ReadAt(p, off)
}

// padded is the file a with extra bytes between its data and its footer, so
// that the footer does not say where the file starts.
func padded(a, extra []byte) []byte {
	at := len(a) - 8 - int(binary.LittleEndian.Uint32(a[len(a)-8:]))
	return slicesJoin(a[:at], extra, a[at:])
}

// The search for a file's start is bounded, however many places look like
// one: here each has a header that goes on past what is read of it.
func TestStartSearchBounded(t *testing.T) {
	a, _ := smallFile(t, 0, 1)
	candidate := append([]byte("PAR1"), 9<<4|tBinary)
	candidate = binary.AppendUvarint(candidate, 100_000)
	in := padded(append([]byte("PARX"), a[4:]...), bytes.Repeat(candidate, 50_000))
	src := &counted{r: bytes.NewReader(in)}
	_, err := split(context.Background(), src, int64(len(in)))
	if err == nil || !strings.Contains(err.Error(), "too many places look like its start") {
		t.Errorf("error %v", err)
	}
	if most := maxProbedBytes + 3*int64(len(in)); src.bytes > most {
		t.Errorf("%d MiB read, more than %d", src.bytes>>20, most>>20)
	}
	// It ends when the node is stopped.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src = &counted{r: bytes.NewReader(in), after: 20, cancel: cancel}
	if _, err := split(ctx, src, int64(len(in))); !errors.Is(err, context.Canceled) || src.reads > 21 {
		t.Errorf("stopped: %d reads, error %v", src.reads, err)
	}
}

// What the search bounds does not refuse real inputs.
func TestManyJoinedFiles(t *testing.T) {
	var plain, gaps [][]byte
	var want strings.Builder
	for i := range 1000 {
		a, rows := smallFile(t, 3*i, 3)
		plain = append(plain, a)
		gaps = append(gaps, padded(a, []byte("PAR1 PAR1PAR1 in the gap")))
		want.WriteString(rows)
	}
	for name, in := range map[string][][]byte{"plain": plain, "gaps": gaps} {
		code, out, errb := runJSON(t, `{}`, slicesJoin(in...))
		if code != 0 || out != want.String() || !strings.Contains(errb, "read 1000 files, wrote 3000 rows") {
			t.Errorf("%s: exit %d, stderr %s\n%s", name, code, errb, firstDiff(out, want.String()))
		}
	}
}

func TestMagicInValues(t *testing.T) {
	var rows []small
	var want strings.Builder
	for i := range 20_000 {
		rows = append(rows, small{int64(i), "PAR1PAR1" + strings.Repeat("PAR1", i%5)})
		fmt.Fprintf(&want, `{"a":%d,"b":%q}`+"\n", i, rows[i].B)
	}
	schema := parquet.NewSchema("s", parquet.Group{"a": parquet.Leaf(parquet.Int64Type), "b": parquet.Encoded(parquet.String(), &parquet.Plain)})
	a := write(t, rows, schema, parquet.Compression(&parquet.Uncompressed), parquet.PageBufferSize(4000))
	if n := bytes.Count(a, []byte("PAR1")); n < 80_000 {
		t.Fatalf("PAR1 is in the file %d times", n)
	}
	gap := padded(a, make([]byte, 100))
	code, out, errb := runJSON(t, `{}`, slicesJoin(a, gap, a, gap))
	if code != 0 || out != strings.Repeat(want.String(), 4) || !strings.Contains(errb, "read 4 files") {
		t.Errorf("exit %d, stderr %s", code, errb)
	}
}

// A page header longer than what the search reads of it is still found.
func TestLongPageHeaderInSearch(t *testing.T) {
	h := pageV1(1, 8, 8, format.Plain)
	h.DataPageHeader.V.Statistics.MinValue = bytes.Repeat([]byte("m"), 3*probeBytes)
	in := oneColumn(t, format.Int64, format.Required, format.Uncompressed, 1, 1, page(t, h, make([]byte, 8)))
	code, out, errb := runJSON(t, `{}`, slicesJoin(padded(in, make([]byte, 10)), padded(in, make([]byte, 10))))
	if code != 0 || out != "{\"v\":0}\n{\"v\":0}\n" {
		t.Errorf("exit %d, stdout %q, stderr %s", code, out, errb)
	}
}

// A value that would make the row too long is not written into it first.
func TestRowLimitBeforeWriting(t *testing.T) {
	defer func(n int) { maxRowBytes = n }(maxRowBytes)
	maxRowBytes = 1 << 20
	const size = 900 << 10 // below the limit, and above it once escaped
	control := bytes.Repeat([]byte{1}, size)
	quotes := append(append([]byte{'['}, bytes.Repeat([]byte(`"",`), size/3)...), '1', ']')
	for name, c := range map[string]struct {
		node parquet.Node
		v    []byte
	}{
		"string":  {parquet.String(), control},
		"base64":  {parquet.Leaf(parquet.ByteArrayType), control},
		"json":    {parquet.JSON(), append(append([]byte{'"'}, bytes.Repeat([]byte("j"), 1100<<10)...), '"')},
		"map key": {parquet.Map(parquet.JSON(), parquet.Leaf(parquet.Int64Type)), quotes},
	} {
		t.Run(name, func(t *testing.T) {
			var b bytes.Buffer
			w := parquet.NewWriter(&b, parquet.NewSchema("s", parquet.Group{"v": c.node}), parquet.Compression(&parquet.Uncompressed))
			row := parquet.Row{parquet.ByteArrayValue(c.v).Level(0, 0, 0)}
			if name == "map key" {
				row = parquet.Row{parquet.ByteArrayValue(c.v).Level(0, 1, 0), parquet.Int64Value(1).Level(0, 1, 1)}
			}
			if _, err := w.WriteRows([]parquet.Row{row}); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			f := bytes.NewReader(b.Bytes())
			files, err := split(context.Background(), f, f.Size())
			if err != nil {
				t.Fatal(err)
			}
			// The page, and its header and the footer, which hold the value
			// too. A string that is escaped first takes 20 MiB more.
			most := uint64(16 << 20)
			d := allocated(func() { _, err = writeFile(context.Background(), f, files[0], nil, io.Discard) })
			if err == nil || !strings.Contains(err.Error(), "the row is more than 1048576 bytes of JSON") {
				t.Errorf("error %v", err)
			}
			if d > most {
				t.Errorf("%d KiB allocated, more than %d", d>>10, most>>10)
			}
		})
	}
}

// The limit is on what is written, not on spaces a JSON value has.
func TestRowLimitIsExact(t *testing.T) {
	defer func(n int) { maxRowBytes = n }(maxRowBytes)
	maxRowBytes = 7
	if got, err := writeJSON([]byte("12"), []byte("[ 1 ,\n \t 2 ]          ")); err != nil || string(got) != "12[1,2]" {
		t.Errorf("%s, %v", got, err)
	}
	if _, err := writeJSON([]byte("123"), []byte("[ 1 , 2 ]")); err == nil {
		t.Error("one byte too long: no error")
	}
	if got, err := writeString([]byte("1"), []byte("a\nb")); err != nil || string(got) != `1"a\nb"` {
		t.Errorf("%s, %v", got, err)
	}
	if _, err := writeString([]byte("12"), []byte("a\nb")); err == nil {
		t.Error("one byte too long: no error")
	}
}

// Strings and JSON are written as encoding/json does.
func TestQuotingMatchesMarshal(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 12))
	parts := []string{"a", "é", "世", "🎉", "\u2028", "\u2029", "\u2027", "\u202a", "\"", "\\", "\x00", "\b", "\f", "\n", "\r", "\t", "\x1f", "\x7f", "<", "&", " ", "\uFFFD"}
	for range 20_000 {
		var s string
		for range r.IntN(8) {
			s += parts[r.IntN(len(parts))]
		}
		want, err := rill.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := writeString([]byte("x"), []byte(s)); err != nil || string(got) != "x"+string(want) {
			t.Fatalf("%q: %s %v, want %s", s, got, err, want)
		}
		spaced := fmt.Sprintf(" {\n%s\t: [ %s , 1.50,true ] } ", want, want)
		if got, err := writeJSON(nil, []byte(spaced)); err != nil || string(got) != fmt.Sprintf("{%s:[%s,1.50,true]}", want, want) {
			t.Fatalf("%s: %s %v", spaced, got, err)
		}
	}
}

// The places of a dictionary's values count as what a column holds: here
// they take as much as the page.
func TestDictionaryIndexCounted(t *testing.T) {
	defer func(n int64) { maxOpenBytes = n }(maxOpenBytes)
	const n = 1 << 20
	dict := format.PageHeader{Type: format.DictionaryPage, CompressedPageSize: 4 * n, UncompressedPageSize: 4 * n}
	dict.DictionaryPageHeader.Valid = true
	dict.DictionaryPageHeader.V = format.DictionaryPageHeader{NumValues: n, Encoding: format.Plain}
	body := slicesJoin(page(t, dict, make([]byte, 4*n)), page(t, pageV1(1, 3, 3, format.RLEDictionary), []byte{1, 2, 0}))
	in := oneColumn(t, format.ByteArray, format.Required, format.Uncompressed, 1, 1, body)
	maxOpenBytes = 8*n + 3
	if code, out, errb := runJSON(t, `{}`, in); code != 0 || out != "{\"v\":\"\"}\n" {
		t.Errorf("enough: exit %d, stdout %q, stderr %s", code, out, errb)
	}
	maxOpenBytes = 6 * n
	if code, _, errb := runJSON(t, `{}`, in); code != 1 || !strings.Contains(errb, "read fewer columns") {
		t.Errorf("too much: exit %d, stderr %s", code, errb)
	}
}

// The log says where a bad value is and what is wrong with it, not what it
// is.
func TestErrorsHoldNoValues(t *testing.T) {
	const secret = 0x32746e68 // "hnt2", as a number
	text := []byte("hnt2hnt2hnt2")
	for name, c := range map[string]struct {
		node parquet.Node
		v    parquet.Value
	}{
		"string": {parquet.String(), parquet.ByteArrayValue([]byte("hnt2\xff"))},
		"json":   {parquet.JSON(), parquet.ByteArrayValue([]byte(`{"a":Q}`))},
		"time":   {parquet.Time(parquet.Millisecond), parquet.Int32Value(secret)},
	} {
		var b bytes.Buffer
		w := parquet.NewWriter(&b, parquet.NewSchema("s", parquet.Group{"v": c.node}))
		if _, err := w.WriteRows([]parquet.Row{{c.v.Level(0, 0, 0)}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		code, _, errb := runJSON(t, `{}`, b.Bytes())
		if code != 1 || strings.Contains(errb, "hnt2") || strings.Contains(errb, "Q") || strings.Contains(errb, fmt.Sprint(secret)) || !strings.Contains(errb, `row 1: column "v": `) {
			t.Errorf("%s: exit %d, stderr %q", name, code, errb)
		}
	}
	// Text where a page should have a length, an index or a width.
	for _, enc := range []format.Encoding{format.Plain, format.DeltaBinaryPacked, format.DeltaLengthByteArray, format.DeltaByteArray, format.RLEDictionary} {
		in := oneColumn(t, format.ByteArray, format.Required, format.Uncompressed, 1, 1, page(t, pageV1(1, int32(len(text)), int32(len(text)), enc), text))
		code, _, errb := runJSON(t, `{}`, in)
		if code != 1 || strings.Contains(errb, fmt.Sprint(secret)) || strings.Contains(errb, "104") {
			t.Errorf("%s: exit %d, stderr %q", enc, code, errb)
		}
	}
}
