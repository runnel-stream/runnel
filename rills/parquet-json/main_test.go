package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/deprecated"
	libthrift "github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"

	"runnel.stream/runnel/rills/internal/rilltest"
)

func runJSON(t testing.TB, cfg string, in []byte) (int, string, string) {
	t.Helper()
	t.Setenv("TMPDIR", t.TempDir())
	var out, errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, cfg), bytes.NewReader(in), &out, &errb)
	if left, _ := os.ReadDir(os.Getenv("TMPDIR")); len(left) != 0 {
		t.Errorf("%d temporary files left", len(left))
	}
	return code, out.String(), errb.String()
}

func write[T any](t testing.TB, rows []T, opts ...parquet.WriterOption) []byte {
	t.Helper()
	var b bytes.Buffer
	w := parquet.NewGenericWriter[T](&b, opts...)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

type inner struct {
	X int32   `parquet:"x"`
	Y *string `parquet:"y,optional"`
}

type nested struct {
	ID    int64            `parquet:"id"`
	Name  *string          `parquet:"name,optional"`
	Tags  []string         `parquet:"tags,list"`
	In    inner            `parquet:"in"`
	Opt   *inner           `parquet:"opt,optional"`
	Items []inner          `parquet:"items,list"`
	Bare  []int32          `parquet:"bare"`
	Deep  [][]int64        `parquet:"deep,list"`
	Map   map[string]inner `parquet:"map"`
	Nums  map[int32]string `parquet:"nums"`
	F     float64          `parquet:"f"`
	OK    bool             `parquet:"ok"`
}

func ptr[T any](v T) *T { return &v }

func nestedRows(n int) ([]nested, string) {
	var rows []nested
	var want strings.Builder
	for i := range n {
		switch i % 3 {
		case 0:
			rows = append(rows, nested{
				ID: int64(i), Name: ptr("é\"\n<&>"), Tags: []string{"a", "", "c"}, In: inner{X: 1},
				Opt: &inner{X: 2, Y: ptr("y")}, Items: []inner{{X: 3}, {X: 4, Y: ptr("z")}}, Bare: []int32{5, 6},
				Map: map[string]inner{"k": {X: 7}}, Nums: map[int32]string{8: "e"}, F: 0.5, OK: true,
			})
			fmt.Fprintf(&want, `{"id":%d,"name":"é\"\n<&>","tags":["a","","c"],"in":{"x":1,"y":null},"opt":{"x":2,"y":"y"},"items":[{"x":3,"y":null},{"x":4,"y":"z"}],"bare":[5,6],"deep":[],"map":{"k":{"x":7,"y":null}},"nums":{"8":"e"},"f":0.5,"ok":true}`+"\n", i)
		case 1:
			rows = append(rows, nested{ID: int64(i), F: math.NaN()})
			fmt.Fprintf(&want, `{"id":%d,"name":null,"tags":[],"in":{"x":0,"y":null},"opt":null,"items":[],"bare":[],"deep":[],"map":{},"nums":{},"f":"NaN","ok":false}`+"\n", i)
		case 2:
			rows = append(rows, nested{ID: int64(i), F: math.Inf(-1), Tags: []string{"only"}})
			fmt.Fprintf(&want, `{"id":%d,"name":null,"tags":["only"],"in":{"x":0,"y":null},"opt":null,"items":[],"bare":[],"deep":[],"map":{},"nums":{},"f":"-Infinity","ok":false}`+"\n", i)
		}
	}
	return rows, want.String()
}

// Nested columns, in every compression, both kinds of pages, small and
// large pages, one and several row groups.
func TestNestedAndCompression(t *testing.T) {
	rows, want := nestedRows(500)
	for name, codec := range map[string]compress.Codec{
		"none": &parquet.Uncompressed, "snappy": &parquet.Snappy, "gzip": &parquet.Gzip,
		"zstd": &parquet.Zstd, "brotli": &parquet.Brotli, "lz4": &parquet.Lz4Raw,
	} {
		for version := 1; version <= 2; version++ {
			for _, page := range []int{64, 1 << 20} {
				t.Run(fmt.Sprintf("%s v%d %d", name, version, page), func(t *testing.T) {
					b := write(t, rows, parquet.Compression(codec), parquet.DataPageVersion(version), parquet.PageBufferSize(page), parquet.MaxRowsPerRowGroup(170))
					code, out, errb := runJSON(t, `{}`, b)
					if code != 0 || out != want {
						t.Fatalf("exit %d, stderr %s\n%s", code, errb, firstDiff(out, want))
					}
					if errb != "parquet-json: read 1 files, wrote 500 rows\n" {
						t.Errorf("stderr %q", errb)
					}
				})
			}
		}
	}
}

func firstDiff(got, want string) string {
	g, w := strings.Split(got, "\n"), strings.Split(want, "\n")
	for i := range min(len(g), len(w)) {
		if g[i] != w[i] {
			return fmt.Sprintf("line %d\n got %s\nwant %s", i+1, g[i], w[i])
		}
	}
	return fmt.Sprintf("%d lines, want %d", len(g), len(w))
}

type lists struct {
	L [][][]*int64 `parquet:"l"`
}

// Random lists of lists of lists, null ones included: the levels of
// every shape.
func TestRandomLists(t *testing.T) {
	list := func(n parquet.Node) parquet.Node { return parquet.Optional(parquet.List(n)) }
	schema := parquet.NewSchema("s", parquet.Group{"l": list(list(list(parquet.Optional(parquet.Int(64)))))})
	r := rand.New(rand.NewPCG(1, 2))
	var rows []parquet.Row
	var want strings.Builder
	for range 3000 {
		// def: 1 the outer list is there, 2 it has an element, 3 that is
		// not null, and so on to 7, the number.
		var row parquet.Row
		add := func(rep, def int, v int64) {
			val := parquet.Int64Value(v)
			if def < 7 {
				val = parquet.NullValue()
			}
			row = append(row, val.Level(rep, def, 0))
		}
		var gen func(depth, rep int)
		gen = func(depth, rep int) {
			if depth == 3 {
				if r.IntN(3) == 0 {
					want.WriteString("null")
					add(rep, 6, 0)
				} else {
					v := r.Int64N(1000)
					fmt.Fprint(&want, v)
					add(rep, 7, v)
				}
				return
			}
			switch r.IntN(5) {
			case 0:
				want.WriteString("null")
				add(rep, 2*depth, 0)
			case 1:
				want.WriteString("[]")
				add(rep, 2*depth+1, 0)
			default:
				want.WriteString("[")
				for i := range 1 + r.IntN(4) {
					if i > 0 {
						want.WriteString(",")
						rep = depth + 1
					}
					gen(depth+1, rep)
				}
				want.WriteString("]")
			}
		}
		want.WriteString(`{"l":`)
		gen(0, 0)
		want.WriteString("}\n")
		rows = append(rows, row)
	}
	for version := 1; version <= 2; version++ {
		var b bytes.Buffer
		w := parquet.NewWriter(&b, schema, parquet.DataPageVersion(version), parquet.PageBufferSize(512))
		if _, err := w.WriteRows(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		code, out, errb := runJSON(t, `{}`, b.Bytes())
		if code != 0 || out != want.String() {
			t.Fatalf("v%d: exit %d, stderr %s\n%s", version, code, errb, firstDiff(out, want.String()))
		}
	}
}

type numbers struct {
	Plain32  int32    `parquet:"plain32,plain"`
	Dict32   int32    `parquet:"dict32,dict"`
	Delta32  int32    `parquet:"delta32,delta"`
	Delta64  int64    `parquet:"delta64,delta"`
	Dict64   int64    `parquet:"dict64,dict"`
	Split32  float32  `parquet:"split32,split"`
	Split64  float64  `parquet:"split64,split"`
	DictF    float64  `parquet:"dictf,dict"`
	PlainS   string   `parquet:"plains,plain"`
	DictS    string   `parquet:"dicts,dict"`
	DeltaS   string   `parquet:"deltas,delta"`
	LengthS  []byte   `parquet:"lengths,delta"`
	OptDelta int64    `parquet:"optdelta,optional,delta"`
	Fixed    [5]byte  `parquet:"fixed,plain"`
	DictFix  [16]byte `parquet:"dictfix,dict"`
	Unsigned uint64   `parquet:"unsigned"`
	U32      uint32   `parquet:"u32"`
	B        bool     `parquet:"b"`
}

// Every encoding gives back what the library was given.
func TestEncodings(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	var rows []numbers
	for i := range 5000 {
		n := numbers{
			Plain32: r.Int32() - r.Int32(), Dict32: int32(r.IntN(300)), Delta32: int32(r.Uint32()), Delta64: int64(r.Uint64()),
			Dict64: int64(r.IntN(3)), Split32: r.Float32(), Split64: r.NormFloat64(), DictF: float64(r.IntN(9)) / 3,
			PlainS: strings.Repeat("p", r.IntN(20)), DictS: fmt.Sprint("d", r.IntN(70)), DeltaS: fmt.Sprintf("prefix/%06d/%d", i, r.IntN(9)),
			LengthS: []byte(strings.Repeat("l", r.IntN(9))), Unsigned: math.MaxUint64 - uint64(i), U32: math.MaxUint32 - uint32(i), B: r.IntN(2) == 0,
		}
		if i == 0 {
			n.Delta32, n.Delta64 = math.MinInt32, math.MinInt64
		}
		if i == 1 {
			n.Delta32, n.Delta64 = math.MaxInt32, math.MaxInt64
		}
		if r.IntN(2) == 0 {
			n.OptDelta = int64(i) // 0 is NULL
		}
		n.Fixed[2], n.DictFix[3] = byte(i), byte(i%7)
		rows = append(rows, n)
	}
	for version := 1; version <= 2; version++ {
		code, out, errb := runJSON(t, `{}`, write(t, rows, parquet.DataPageVersion(version), parquet.PageBufferSize(3000)))
		if code != 0 {
			t.Fatalf("v%d: exit %d, stderr %s", version, code, errb)
		}
		dec := json.NewDecoder(strings.NewReader(out))
		for i, want := range rows {
			var got struct {
				Plain32, Dict32, Delta32 int32
				Delta64, Dict64          int64
				Split32                  float32
				Split64, DictF           float64
				PlainS, DictS            string
				DeltaS                   string
				LengthS                  []byte
				OptDelta                 *int64
				Fixed, DictFix           []byte
				Unsigned                 uint64
				U32                      uint32
				B                        bool
			}
			if err := dec.Decode(&got); err != nil {
				t.Fatal(err)
			}
			w, g := reflect.ValueOf(want), reflect.ValueOf(got)
			for f := range w.NumField() {
				name := w.Type().Field(f).Name
				a, b := fmt.Sprint(w.Field(f)), fmt.Sprint(g.FieldByName(name))
				if name == "OptDelta" {
					b = "0"
					if got.OptDelta != nil {
						b = fmt.Sprint(*got.OptDelta)
					}
				}
				if a != b {
					t.Fatalf("v%d row %d: %s is %s, want %s", version, i, name, b, a)
				}
			}
		}
	}
}

// Each logical type is written as the docs say.
func TestLogicalTypes(t *testing.T) {
	at := time.Date(2026, 12, 30, 1, 2, 3, 456789123, time.UTC)
	fixed := func(b ...byte) parquet.Value { return parquet.FixedLenByteArrayValue(b) }
	for _, c := range []struct {
		name string
		node parquet.Node
		v    parquet.Value
		want string
	}{
		{"date", parquet.Date(), parquet.Int32Value(-1), `"1969-12-31"`},
		{"timestamp ms", parquet.Timestamp(parquet.Millisecond), parquet.Int64Value(at.UnixMilli()), `"2026-12-30T01:02:03.456Z"`},
		{"timestamp us", parquet.Timestamp(parquet.Microsecond), parquet.Int64Value(at.UnixMicro()), `"2026-12-30T01:02:03.456789Z"`},
		{"timestamp ns", parquet.Timestamp(parquet.Nanosecond), parquet.Int64Value(at.UnixNano()), `"2026-12-30T01:02:03.456789123Z"`},
		{"timestamp before 1970", parquet.Timestamp(parquet.Microsecond), parquet.Int64Value(-1), `"1969-12-31T23:59:59.999999Z"`},
		{"timestamp local", parquet.TimestampAdjusted(parquet.Millisecond, false), parquet.Int64Value(1000), `"1970-01-01T00:00:01Z"`},
		{"int96", parquet.Leaf(parquet.Int96Type), parquet.Int96Value(deprecated.Int96{0: 1_000_000_000, 2: 2440589}), `"1970-01-02T00:00:01Z"`},
		{"time ms", parquet.Time(parquet.Millisecond), parquet.Int32Value(3723004), `"01:02:03.004"`},
		{"time ns", parquet.Time(parquet.Nanosecond), parquet.Int64Value(1), `"00:00:00.000000001"`},
		{"decimal int32", parquet.Decimal(2, 9, parquet.Int32Type), parquet.Int32Value(-5), `-0.05`},
		{"decimal zeros", parquet.Decimal(2, 9, parquet.Int32Type), parquet.Int32Value(1250), `12.5`},
		{"decimal whole", parquet.Decimal(2, 9, parquet.Int32Type), parquet.Int32Value(1200), `12`},
		{"decimal zero", parquet.Decimal(2, 9, parquet.Int32Type), parquet.Int32Value(0), `0`},
		{"decimal int64", parquet.Decimal(0, 18, parquet.Int64Type), parquet.Int64Value(999999999999999999), `999999999999999999`},
		{"decimal fixed", parquet.Decimal(3, 38, parquet.FixedLenByteArrayType(16)), fixed(append(bytes.Repeat([]byte{0xff}, 15), 0xfe)...), `-0.002`},
		{"decimal bytes", parquet.Decimal(1, 38, parquet.ByteArrayType), parquet.ByteArrayValue([]byte{0x7f, 0xff}), `3276.7`},
		{"uuid", parquet.UUID(), fixed(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15), `"00010203-0405-0607-0809-0a0b0c0d0e0f"`},
		{"enum", parquet.Enum(), parquet.ByteArrayValue([]byte("RED")), `"RED"`},
		{"json", parquet.JSON(), parquet.ByteArrayValue([]byte("{\"a\": [1.50,\n \"<\"]}")), `{"a":[1.50,"<"]}`},
		{"bson", parquet.BSON(), parquet.ByteArrayValue([]byte{5}), `"BQ=="`},
		{"bytes", parquet.Leaf(parquet.ByteArrayType), parquet.ByteArrayValue([]byte{0xff, 0}), `"/wA="`},
		{"uint8", parquet.Uint(8), parquet.Int32Value(255), `255`},
		{"uint64", parquet.Uint(64), parquet.Int64Value(-1), `18446744073709551615`},
		{"int8", parquet.Int(8), parquet.Int32Value(-128), `-128`},
		{"float", parquet.Leaf(parquet.FloatType), parquet.FloatValue(0.1), `0.1`},
		{"double small", parquet.Leaf(parquet.DoubleType), parquet.DoubleValue(1e-9), `1e-09`},
		{"infinity", parquet.Leaf(parquet.DoubleType), parquet.DoubleValue(math.Inf(1)), `"Infinity"`},
		{"control", parquet.String(), parquet.ByteArrayValue([]byte("\x00\\")), `"\u0000\\"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			var b bytes.Buffer
			w := parquet.NewWriter(&b, parquet.NewSchema("s", parquet.Group{"v": c.node}))
			if _, err := w.WriteRows([]parquet.Row{{c.v.Level(0, 0, 0)}}); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			code, out, errb := runJSON(t, `{}`, b.Bytes())
			if want := `{"v":` + c.want + "}\n"; code != 0 || out != want {
				t.Errorf("exit %d, stderr %s\n got %s\nwant %s", code, errb, out, want)
			}
		})
	}
}

// FLOAT16 and INTERVAL, which the library does not write.
func TestTypesWithoutNode(t *testing.T) {
	f16 := element{typ: format.FixedLenByteArray, typeLength: 2, converted: -1, logical: logical{id: logicalFloat16}}
	interval := element{typ: format.FixedLenByteArray, typeLength: 12, converted: int32(deprecated.Interval)}
	for _, c := range []struct {
		e    element
		v    []byte
		want string
	}{
		{f16, []byte{0x00, 0x3c}, `1`},
		{f16, []byte{0x66, 0x2e}, `0.099975586`},
		{f16, []byte{0x01, 0x80}, `-5.9604645e-08`},
		{f16, []byte{0x00, 0xfc}, `"-Infinity"`},
		{f16, []byte{0x01, 0x7c}, `"NaN"`},
		{interval, []byte{1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0}, `{"days":2,"months":1,"micros":3000}`},
	} {
		w, err := renderer(c.e)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := w(nil, c.v); err != nil || string(got) != c.want {
			t.Errorf("%x: %s %v, want %s", c.v, got, err, c.want)
		}
	}
}

func TestBadValuesFail(t *testing.T) {
	for _, c := range []struct {
		node parquet.Node
		v    parquet.Value
		want string
	}{
		{parquet.String(), parquet.ByteArrayValue([]byte{0xff}), `row 1: column "v": a string of 1 bytes is not UTF-8`},
		{parquet.JSON(), parquet.ByteArrayValue([]byte("{")), `column "v": a JSON value of 1 bytes is not JSON`},
		{parquet.Time(parquet.Millisecond), parquet.Int32Value(86400000), "is not within a day"},
	} {
		var b bytes.Buffer
		w := parquet.NewWriter(&b, parquet.NewSchema("s", parquet.Group{"v": c.node}))
		if _, err := w.WriteRows([]parquet.Row{{c.v.Level(0, 0, 0)}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if code, out, errb := runJSON(t, `{}`, b.Bytes()); code != 1 || out != "" || !strings.Contains(errb, c.want) {
			t.Errorf("exit %d, stdout %q, stderr %q, want %q", code, out, errb, c.want)
		}
	}
}

type small struct {
	A int64  `parquet:"a"`
	B string `parquet:"b"`
}

func smallFile(t testing.TB, from, n int, opts ...parquet.WriterOption) ([]byte, string) {
	var rows []small
	var want strings.Builder
	for i := range n {
		rows = append(rows, small{int64(from + i), fmt.Sprint("row ", from+i)})
		fmt.Fprintf(&want, `{"a":%d,"b":"row %d"}`+"\n", from+i, from+i)
	}
	return write(t, rows, opts...), want.String()
}

func TestJoinedFiles(t *testing.T) {
	a, wantA := smallFile(t, 0, 10)
	empty, _ := smallFile(t, 0, 0)
	c, wantC := smallFile(t, 20, 3000, parquet.Compression(&parquet.Zstd), parquet.MaxRowsPerRowGroup(700))
	other := write(t, []struct{ Z int32 }{{7}})
	bloom, wantBloom := smallFile(t, 90, 5, parquet.BloomFilters(parquet.SplitBlockFilter(10, "b")))
	// A file held in a value of a file: its magic is no end of a file.
	holder := write(t, []struct{ F []byte }{{slicesJoin(a, a)}}, parquet.Compression(&parquet.Uncompressed))
	_, held, _ := runJSON(t, `{}`, holder)
	for name, c := range map[string]struct {
		in    [][]byte
		want  string
		files int
	}{
		"two":           {[][]byte{a, c}, wantA + wantC, 2},
		"three":         {[][]byte{c, a, other}, wantC + wantA + "{\"Z\":7}\n", 3},
		"with an empty": {[][]byte{empty, a, empty}, wantA, 3},
		"bloom filters": {[][]byte{bloom, bloom, a}, wantBloom + wantBloom + wantA, 3},
		"a file inside": {[][]byte{a, holder, a}, wantA + held + wantA, 3},
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runJSON(t, `{}`, slicesJoin(c.in...))
			if code != 0 || out != c.want {
				t.Fatalf("exit %d, stderr %s\n%s", code, errb, firstDiff(out, c.want))
			}
			if !strings.Contains(errb, fmt.Sprintf("read %d files", c.files)) {
				t.Errorf("stderr %q", errb)
			}
		})
	}
}

func slicesJoin(b ...[]byte) []byte { return bytes.Join(b, nil) }

// A file whose footer does not follow its last column directly is found by
// the ends of the files around it.
func TestJoinedWithPadding(t *testing.T) {
	a, wantA := smallFile(t, 0, 10)
	n := int(binary.LittleEndian.Uint32(a[len(a)-8:]))
	at := len(a) - 8 - n
	padded := slicesJoin(a[:at], make([]byte, 3<<20), a[at:])
	code, out, errb := runJSON(t, `{}`, slicesJoin(a, padded, padded))
	if code != 0 || out != wantA+wantA+wantA {
		t.Fatalf("exit %d, stderr %s", code, errb)
	}
	// A damaged file before it is not taken for a part of it.
	code, out, errb = runJSON(t, `{}`, slicesJoin(a[:len(a)-50], padded))
	if code != 1 || out != "" || !strings.Contains(errb, "what is before it is not the end of a Parquet file") {
		t.Fatalf("exit %d, %d bytes, stderr %s", code, len(out), errb)
	}
}

func TestEmptyInput(t *testing.T) {
	code, out, errb := runJSON(t, `{}`, nil)
	if code != 0 || out != "" || errb != "parquet-json: read 0 files, wrote 0 rows\n" {
		t.Errorf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
	empty, _ := smallFile(t, 0, 0)
	if code, out, errb := runJSON(t, `{}`, empty); code != 0 || out != "" {
		t.Errorf("no rows: exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestColumns(t *testing.T) {
	rows, _ := nestedRows(3)
	b := write(t, rows)
	code, out, errb := runJSON(t, `{"columns":["opt","id"]}`, b)
	// The file's order, not the config's.
	want := `{"id":0,"opt":{"x":2,"y":"y"}}` + "\n" + `{"id":1,"opt":null}` + "\n" + `{"id":2,"opt":null}` + "\n"
	if code != 0 || out != want {
		t.Errorf("exit %d, stdout %s, stderr %s", code, out, errb)
	}
	a, _ := smallFile(t, 0, 1)
	code, out, errb = runJSON(t, `{"columns":["a","nope"]}`, slicesJoin(a, a))
	if code != 1 || out != "" || errb != `parquet-json: file 1 of 2: columns: the file has no column "nope"; it has "a", "b"`+"\n" {
		t.Errorf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestConfigErrors(t *testing.T) {
	a, _ := smallFile(t, 0, 1)
	for cfg, want := range map[string]string{
		`{"columns":[]}`:        "columns is empty",
		`{"columns":[""]}`:      "columns[0] is empty",
		`{"columns":["a","a"]}`: `"a" is given twice`,
		`{"column":["a"]}`:      "unknown field",
		`{"columns":"a"}`:       "config",
	} {
		if code, out, errb := runJSON(t, cfg, a); code != 1 || out != "" || !strings.Contains(errb, want) {
			t.Errorf("%s: exit %d, stdout %q, stderr %q", cfg, code, out, errb)
		}
	}
}

func TestDamagedInput(t *testing.T) {
	a, _ := smallFile(t, 0, 100)
	encrypted := append([]byte{}, a...)
	copy(encrypted[len(a)-4:], "PARE")
	footer := func(n uint32) []byte {
		b := append([]byte{}, a...)
		binary.LittleEndian.PutUint32(b[len(b)-8:], n)
		return b
	}
	for name, c := range map[string]struct {
		in   []byte
		want string
	}{
		"garbage":            {[]byte("id,name\n1,Ann\n1,Ann\n"), "does not end with PAR1"},
		"tiny":               {[]byte("PAR1"), "too few"},
		"cut":                {a[:len(a)-5], "cut short"},
		"other bytes after":  {append(append([]byte{}, a...), '\n'), "other bytes after its end"},
		"other bytes before": {append([]byte("x"), a...), "the file starts at byte 1, but what is before it is not the end of a Parquet file"},
		"second cut":         {slicesJoin(a, a[:200]), "does not end with PAR1"},
		"first cut":          {slicesJoin(a[:len(a)-50], a), "what is before it is not the end of a Parquet file"},
		"between two":        {slicesJoin(a, []byte("\n"), a, a), "the last file of the input is whole, but not what is before it"},
		"no start":           {append([]byte("PARX"), a[4:]...), "no PAR1 is where it should start"},
		"encrypted":          {encrypted, "encrypted"},
		"footer too long":    {footer(math.MaxUint32), "claims 4294967295 bytes"},
		"footer empty":       {footer(0), "the footer is damaged"},
		"footer short":       {footer(10), "the footer is damaged"},
	} {
		t.Run(name, func(t *testing.T) {
			code, _, errb := runJSON(t, `{}`, c.in)
			if code != 1 || !strings.Contains(errb, c.want) || !strings.HasPrefix(errb, "parquet-json: ") {
				t.Errorf("exit %d, stderr %q, want %q", code, errb, c.want)
			}
		})
	}
}

// The error of a file says which one it is.
func TestErrorNamesFile(t *testing.T) {
	a, wantA := smallFile(t, 0, 10)
	bad := append([]byte{}, a...)
	bad[4] = 0xff // the first page's header
	code, out, errb := runJSON(t, `{}`, slicesJoin(a, bad, a))
	if code != 1 || out != wantA || !strings.Contains(errb, "file 2 of 3: row group 1: column ") {
		t.Errorf("exit %d, %d bytes, stderr %q", code, len(out), errb)
	}
}

// crafted is a file made of a footer and pages the test gives.
func crafted(t testing.TB, meta format.FileMetaData, body []byte) []byte {
	t.Helper()
	b := append([]byte("PAR1"), body...)
	f, err := libthrift.Marshal(new(libthrift.CompactProtocol), meta)
	if err != nil {
		t.Fatal(err)
	}
	b = append(b, f...)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(f)))
	return append(b, "PAR1"...)
}

func page(t testing.TB, h format.PageHeader, data []byte) []byte {
	t.Helper()
	b, err := libthrift.Marshal(new(libthrift.CompactProtocol), h)
	if err != nil {
		t.Fatal(err)
	}
	return append(b, data...)
}

// oneColumn is a file of one column v whose only chunk is body.
func oneColumn(t testing.TB, typ format.Type, rep format.FieldRepetitionType, codec format.CompressionCodec, values, rows int64, body []byte) []byte {
	leaf := format.SchemaElement{Name: "v"}
	leaf.Type.V, leaf.Type.Valid = typ, true
	leaf.RepetitionType.V, leaf.RepetitionType.Valid = rep, true
	root := format.SchemaElement{Name: "s"}
	root.NumChildren.V, root.NumChildren.Valid = 1, true
	return crafted(t, format.FileMetaData{
		Version: 1, NumRows: rows, Schema: []format.SchemaElement{root, leaf},
		RowGroups: []format.RowGroup{{NumRows: rows, Columns: []format.ColumnChunk{{MetaData: format.ColumnMetaData{
			Type: typ, Encoding: []format.Encoding{format.Plain}, PathInSchema: []string{"v"}, Codec: codec,
			NumValues: values, TotalCompressedSize: int64(len(body)), TotalUncompressedSize: int64(len(body)), DataPageOffset: 4,
		}}}}},
	}, body)
}

func pageV1(values, compressed, uncompressed int32, enc format.Encoding) format.PageHeader {
	h := format.PageHeader{Type: format.DataPage, CompressedPageSize: compressed, UncompressedPageSize: uncompressed}
	h.DataPageHeader.Valid = true
	h.DataPageHeader.V = format.DataPageHeader{NumValues: values, Encoding: enc, DefinitionLevelEncoding: format.RLE, RepetitionLevelEncoding: format.RLE}
	return h
}

func withCRC(h format.PageHeader, crc int32) format.PageHeader {
	h.CRC = crc
	return h
}

// Files made to take memory or time, or to be read wrong. None may take
// much memory.
func TestHostileFiles(t *testing.T) {
	zeros := func(codec compress.Codec, n int) []byte {
		b, err := codec.Encode(nil, make([]byte, n))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	bomb := func(codec compress.Codec, claimed int32) []byte {
		data := zeros(codec, 64<<20)
		return oneColumn(t, format.Int64, format.Required, codec.CompressionCodec(), 1, 1, page(t, pageV1(1, int32(len(data)), claimed, format.Plain), data))
	}
	snappyClaim := binary.AppendUvarint(nil, math.MaxUint32)
	deep := []format.SchemaElement{}
	for i := range 5000 {
		e := format.SchemaElement{Name: "g"}
		e.NumChildren.V, e.NumChildren.Valid = 1, true
		if i == 4999 {
			e.NumChildren.V = 0
		}
		deep = append(deep, e)
	}
	list := func(claim []byte) []byte { // a footer whose schema claims a long list
		f := slicesJoin([]byte{0x15, 2, 0x19, 0xfc}, claim)
		return slicesJoin([]byte("PAR1"), f, binary.LittleEndian.AppendUint32(nil, uint32(len(f))), []byte("PAR1"))
	}
	runs := func(n uint64) []byte { return append(binary.AppendUvarint(nil, n<<1), 1) }
	optional := func(levels, data []byte, values int32) []byte {
		b := slicesJoin(binary.LittleEndian.AppendUint32(nil, uint32(len(levels))), levels, data)
		return oneColumn(t, format.Int64, format.Optional, format.Uncompressed, int64(values), int64(values), page(t, pageV1(values, int32(len(b)), int32(len(b)), format.Plain), b))
	}
	for name, c := range map[string]struct {
		in   []byte
		want string
	}{
		"gzip bomb":         {bomb(&parquet.Gzip, 8), "it is not the 8 bytes its header says"},
		"zstd bomb":         {bomb(&parquet.Zstd, 8), "it is not the 8 bytes its header says"},
		"brotli bomb":       {bomb(&parquet.Brotli, 8), "it is not the 8 bytes its header says"},
		"snappy bomb":       {bomb(&parquet.Snappy, 8), "it is not the 8 bytes its header says"},
		"lz4 bomb":          {bomb(&parquet.Lz4Raw, 8), "it is not the 8 bytes its header says"},
		"snappy claim":      {oneColumn(t, format.Int64, format.Required, format.Snappy, 1, 1, page(t, pageV1(1, int32(len(snappyClaim)), 8, format.Plain), snappyClaim)), "it is not the 8 bytes"},
		"huge page":         {oneColumn(t, format.Int64, format.Required, format.Snappy, 1, 1, page(t, pageV1(1, 1, math.MaxInt32, format.Plain), []byte{0})), "it is 2147483647 bytes"},
		"page past the end": {oneColumn(t, format.Int64, format.Required, format.Snappy, 1, 1, page(t, pageV1(1, 1<<20, 8, format.Plain), []byte{0})), "more than the file has left"},
		"fewer values":      {oneColumn(t, format.Int64, format.Required, format.Uncompressed, 1000, 1000, page(t, pageV1(1000, 8, 8, format.Plain), make([]byte, 8))), "row 2: column \"v\": the page holds fewer values"},
		"more rows":         {oneColumn(t, format.Int64, format.Required, format.Uncompressed, 1, math.MaxInt64, page(t, pageV1(1, 8, 8, format.Plain), make([]byte, 8))), "row 2: its columns do not agree"},
		"fewer rows":        {oneColumn(t, format.Int64, format.Required, format.Uncompressed, 1, 0, page(t, pageV1(1, 8, 8, format.Plain), make([]byte, 8))), "more values than the row group has rows"},
		"wrong checksum":    {oneColumn(t, format.Int64, format.Required, format.Uncompressed, 1, 1, page(t, withCRC(pageV1(1, 8, 8, format.Plain), 5), make([]byte, 8))), "its checksum is wrong"},
		"no dictionary":     {oneColumn(t, format.Int64, format.Required, format.Uncompressed, 1, 1, page(t, pageV1(1, 2, 2, format.RLEDictionary), []byte{1, 2})), "there is none before it"},
		"LZO":               {oneColumn(t, format.Int64, format.Required, format.LZO, 1, 1, page(t, pageV1(1, 2, 8, format.Plain), []byte{1, 2})), "the compression LZO is not supported"},
		"old LZ4":           {oneColumn(t, format.Int64, format.Required, format.Lz4, 1, 1, page(t, pageV1(1, 2, 8, format.Plain), []byte{1, 2})), "is not supported"},
		"level too high":    {optional(append(binary.AppendUvarint(nil, 2<<1), 7), make([]byte, 16), 2), "a definition level is more than 1"},
		"levels cut":        {optional(runs(1), make([]byte, 16), 2), "the page holds fewer values"},
		"runs that claim":   {optional(runs(1<<60), make([]byte, 16), 3), "row 3: column \"v\": the page holds fewer values"},
		"delta block":       {oneColumn(t, format.Int64, format.Required, format.Uncompressed, 1, 1, page(t, pageV1(1, 11, 11, format.DeltaBinaryPacked), append(binary.AppendUvarint(nil, 1<<62), 1, 1))), "damaged"},
		"schema claims":     {list(binary.AppendUvarint(nil, math.MaxInt32)), "ends too early"},
		"deep schema":       {crafted(t, format.FileMetaData{Schema: deep, RowGroups: []format.RowGroup{}}, nil), "nest deeper than 64"},
		"no columns":        {crafted(t, format.FileMetaData{Schema: deep[4999:], NumRows: math.MaxInt64, RowGroups: []format.RowGroup{{NumRows: math.MaxInt64}}}, nil), "has no columns"},
	} {
		t.Run(name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			code, _, errb := runJSON(t, `{}`, c.in)
			runtime.ReadMemStats(&after)
			if name == "delta block" {
				c.want = "" // the file is cut within the page: any error will do
			}
			if code != 1 || !strings.Contains(errb, c.want) {
				t.Errorf("exit %d, stderr %q, want %q", code, errb, c.want)
			}
			most := uint64(20 << 20)
			if name == "zstd bomb" {
				most = 3 * maxPageBytes // the one that decompresses first
			}
			if d := after.TotalAlloc - before.TotalAlloc; d > most {
				t.Errorf("%d MiB allocated", d>>20)
			}
		})
	}
}

func TestDeltaChecks(t *testing.T) {
	uv := func(vs ...uint64) (b []byte) {
		for _, v := range vs {
			b = binary.AppendUvarint(b, v)
		}
		return b
	}
	for name, b := range map[string][]byte{
		"empty":      {},
		"zero block": uv(0, 1, 1, 0),
		"block":      uv(1<<62, 1, 1, 0),
		"miniblocks": uv(1<<20, 1<<20, 1, 0),
		"uneven":     uv(128, 3, 1, 0),
	} {
		if _, err := newDelta(b); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	// 2^40 values claimed: the end is not looked for past the bytes.
	if _, err := deltaEnd(uv(128, 4, 1<<40, 0)); err == nil {
		t.Error("claimed values: no error")
	}
	d, err := newDelta(append(uv(128, 4, 9, 0, 0), 65, 0, 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = d.next()
	if _, err := d.next(); err == nil || !strings.Contains(err.Error(), "more than 64 bits") {
		t.Errorf("65 bits: %v", err)
	}
}

// Damaged files end in rows or an error, never in a panic.
func TestMutatedFiles(t *testing.T) {
	rows, _ := nestedRows(60)
	r := rand.New(rand.NewPCG(5, 6))
	var files [][]byte
	for _, codec := range []compress.Codec{&parquet.Uncompressed, &parquet.Snappy, &parquet.Zstd} {
		for version := 1; version <= 2; version++ {
			files = append(files, write(t, rows, parquet.Compression(codec), parquet.DataPageVersion(version), parquet.PageBufferSize(200)))
		}
	}
	files = append(files, write(t, []numbers{{Delta32: 1, DeltaS: "ab"}, {Delta32: 5, DeltaS: "ac"}, {}}, parquet.Compression(&parquet.Uncompressed)))
	path := rilltest.Config(t, `{}`)
	t.Setenv("TMPDIR", t.TempDir())
	n := 20000
	if testing.Short() {
		n = 2000
	}
	for range n {
		b := append([]byte{}, files[r.IntN(len(files))]...)
		for range 1 + r.IntN(4) {
			b[r.IntN(len(b))] = byte(r.Uint32())
		}
		out := &limited{left: 50 << 20}
		if code := run(context.Background(), path, bytes.NewReader(b), out, io.Discard); code != 0 && code != 1 {
			t.Fatalf("exit %d", code)
		}
	}
}

// limited fails after left bytes: a damaged file may hold long lists.
type limited struct{ left int }

func (l *limited) Write(p []byte) (int, error) {
	if l.left -= len(p); l.left < 0 {
		return 0, io.ErrShortWrite
	}
	return len(p), nil
}

func TestRowAndPageLimits(t *testing.T) {
	defer func(r int, o int64) { maxRowBytes, maxOpenBytes = r, o }(maxRowBytes, maxOpenBytes)
	a, _ := smallFile(t, 0, 2)
	maxRowBytes = 5
	if code, _, errb := runJSON(t, `{}`, a); code != 1 || !strings.Contains(errb, "row 1: the row is more than 5 bytes of JSON") {
		t.Errorf("row: exit %d, stderr %q", code, errb)
	}
	maxRowBytes = 1 << 20
	maxOpenBytes = 20
	if code, _, errb := runJSON(t, `{}`, a); code != 1 || !strings.Contains(errb, "read fewer columns") {
		t.Errorf("pages: exit %d, stderr %q", code, errb)
	}
	if code, out, errb := runJSON(t, `{"columns":["a"]}`, a); code != 0 || out != "{\"a\":0}\n{\"a\":1}\n" {
		t.Errorf("one column: exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestStopped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	a, _ := smallFile(t, 0, 2)
	var errb bytes.Buffer
	if code := run(ctx, rilltest.Config(t, `{}`), bytes.NewReader(a), io.Discard, &errb); code != 0 || errb.Len() != 0 {
		t.Errorf("exit %d, stderr %q", code, errb.String())
	}
}

// A file of 400 MB is read in little memory.
func TestMemoryBounded(t *testing.T) {
	if testing.Short() {
		t.Skip("writes 400 MB")
	}
	path := filepath.Join(t.TempDir(), "big.parquet")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := parquet.NewGenericWriter[small](f, parquet.Compression(&parquet.Uncompressed), parquet.MaxRowsPerRowGroup(1000))
	r := rand.New(rand.NewPCG(7, 8))
	const rows = 4000
	for i := range rows {
		b := make([]byte, 100_000)
		for j := range b {
			b[j] = 'a' + byte(r.IntN(26))
		}
		if _, err := w.Write([]small{{int64(i), string(b)}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w = nil
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", t.TempDir())
	runtime.GC()
	runtime.GC() // the writer's pools
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	peak := &peakWriter{}
	var errb bytes.Buffer
	if code := run(context.Background(), rilltest.Config(t, `{}`), f, peak, &errb); code != 0 {
		t.Fatalf("exit %d, stderr %s", code, errb.String())
	}
	if peak.n < rows*100_000 {
		t.Errorf("%d bytes written", peak.n)
	}
	if grew := int64(peak.heap) - int64(before.HeapAlloc); grew > 20<<20 {
		t.Errorf("the heap grew by %d MiB", grew>>20)
	}
}

// peakWriter looks at the heap as it is written to.
type peakWriter struct {
	n, next int
	heap    uint64
}

func (p *peakWriter) Write(b []byte) (int, error) {
	if p.n += len(b); p.n >= p.next {
		p.next = p.n + 10<<20
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		p.heap = max(p.heap, m.HeapAlloc)
	}
	return len(b), nil
}
