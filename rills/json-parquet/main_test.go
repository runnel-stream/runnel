package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"

	"runnel.stream/runnel/rills/internal/rilltest"
)

func runParquet(t testing.TB, cfg, in string) (int, []byte, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, cfg), strings.NewReader(in), &out, &errb)
	return code, out.Bytes(), errb.String()
}

var parquetJSON string // the parquet-json rill, built once

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "json-parquet-test-")
	if err != nil {
		panic(err)
	}
	parquetJSON = filepath.Join(dir, "parquet-json")
	if out, err := exec.Command("go", "build", "-o", parquetJSON, "../parquet-json").CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "building parquet-json: %v\n%s", err, out)
		os.RemoveAll(dir)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// readBack is what the parquet-json rill makes of a file, without a config.
func readBack(t testing.TB, b []byte) string {
	t.Helper()
	cmd := exec.Command(parquetJSON)
	var out, errb bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(b), &out, &errb
	if err := cmd.Run(); err != nil {
		t.Fatalf("parquet-json: %v: %s", err, errb.String())
	}
	return out.String()
}

const allColumns = `{"name":"s","type":"string"},{"name":"i32","type":"int32"},{"name":"i64","type":"int64"},
	{"name":"f","type":"float"},{"name":"d","type":"double"},{"name":"b","type":"bool"},{"name":"day","type":"date"},
	{"name":"at","type":"timestamp"},{"name":"small","type":"decimal","precision":9,"scale":2},
	{"name":"mid","type":"decimal","precision":18,"scale":6},{"name":"big","type":"decimal","precision":38,"scale":10},
	{"name":"raw","type":"bytes"},{"name":"j","type":"json"}`

// Rows as parquet-json writes them: read back, they are the same bytes.
const allRows = `{"s":"plain","i32":1,"i64":2,"f":0.1,"d":0.1,"b":true,"day":"2026-12-30","at":"2026-12-30T12:00:00Z","small":1.5,"mid":-0.000001,"big":12345678901234567890.0123456789,"raw":"AP8=","j":{"b":[1,2.50],"a":null}}
{"s":"","i32":-2147483648,"i64":-9223372036854775808,"f":-3.4028235e+38,"d":-1.7976931348623157e+308,"b":false,"day":"0001-01-01","at":"0001-01-01T00:00:00Z","small":-9999999.99,"mid":-999999999999.999999,"big":-9999999999999999999999999999.9999999999,"raw":"","j":""}
{"s":"héllo 世界 🎉 \"q\" \\ \n <&>","i32":2147483647,"i64":9223372036854775807,"f":1e-45,"d":5e-324,"b":true,"day":"9999-12-31","at":"9999-12-31T23:59:59.999999Z","small":9999999.99,"mid":999999999999.999999,"big":9999999999999999999999999999.9999999999,"raw":"aGVsbG8=","j":[]}
{"s":null,"i32":null,"i64":null,"f":null,"d":null,"b":null,"day":null,"at":null,"small":null,"mid":null,"big":null,"raw":null,"j":null}
{"s":"NaN","i32":0,"i64":9007199254740993,"f":"NaN","d":"NaN","b":false,"day":"1969-12-31","at":"1969-12-31T23:59:59.999999Z","small":0,"mid":0,"big":0,"raw":"AA==","j":9007199254740993.10}
{"s":"Infinity","i32":0,"i64":0,"f":"Infinity","d":"-Infinity","b":false,"day":"1970-01-01","at":"1970-01-01T00:00:00.5Z","small":0.01,"mid":1,"big":0.0000000001,"raw":"/+8=","j":"text"}
`

func TestRoundTrip(t *testing.T) {
	for _, compression := range []string{"snappy", "zstd", "gzip", "none"} {
		for _, group := range []int{1, 4, 100} {
			t.Run(fmt.Sprint(compression, group), func(t *testing.T) {
				cfg := fmt.Sprintf(`{"columns":[%s],"compression":%q,"rowGroupRows":%d}`, allColumns, compression, group)
				code, b, errb := runParquet(t, cfg, allRows)
				if code != 0 {
					t.Fatalf("exit %d: %s", code, errb)
				}
				if got := readBack(t, b); got != allRows {
					t.Errorf("got\n%s\nwant\n%s", got, allRows)
				}
				want := fmt.Sprintf("json-parquet: wrote 6 rows in %d row groups, %d bytes\n", (6+group-1)/group, len(b))
				if errb != want {
					t.Errorf("stderr %q, want %q", errb, want)
				}
				// A replayed node must write the same bytes.
				if _, again, _ := runParquet(t, cfg, allRows); !bytes.Equal(b, again) {
					t.Error("the same input gave other bytes")
				}
			})
		}
	}
}

// The columns keep the config's order, and the file says what they are.
func TestSchema(t *testing.T) {
	code, b, errb := runParquet(t, `{"columns":[`+allColumns+`,{"name":"must","type":"string","optional":false}]}`, "")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	if f.NumRows() != 0 || len(f.RowGroups()) != 0 {
		t.Errorf("%d rows in %d row groups", f.NumRows(), len(f.RowGroups()))
	}
	want := `message schema {
	optional binary s (STRING);
	optional int32 i32 (INT(32,true));
	optional int64 i64 (INT(64,true));
	optional float f;
	optional double d;
	optional boolean b;
	optional int32 day (DATE);
	optional int64 at (TIMESTAMP(isAdjustedToUTC=true,unit=MICROS));
	optional int32 small (DECIMAL(9,2));
	optional int64 mid (DECIMAL(18,6));
	optional fixed_len_byte_array(16) big (DECIMAL(38,10));
	optional binary raw;
	optional binary j (JSON);
	required binary must (STRING);
}`
	if got := f.Schema().String(); got != want {
		t.Errorf("schema\n%s\nwant\n%s", got, want)
	}
	if got := f.Metadata().CreatedBy; !strings.HasPrefix(got, "runnel json-parquet version "+version) {
		t.Errorf("created by %q", got)
	}
	if out := readBack(t, b); out != "" {
		t.Errorf("rows %q", out)
	}
}

func TestCompressionAndPages(t *testing.T) {
	for name, want := range map[string]format.CompressionCodec{"": format.Snappy, "snappy": format.Snappy, "zstd": format.Zstd, "gzip": format.Gzip, "none": format.Uncompressed} {
		cfg := `{"columns":[{"name":"a","type":"string"}]}`
		if name != "" {
			cfg = `{"columns":[{"name":"a","type":"string"}],"compression":"` + name + `"}`
		}
		_, b, _ := runParquet(t, cfg, `{"a":"x"}`)
		f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
		if err != nil {
			t.Fatal(err)
		}
		if got := f.Metadata().RowGroups[0].Columns[0].MetaData.Codec; got != want {
			t.Errorf("%q: %s", name, got)
		}
	}
}

// Many distinct strings leave the dictionary, across row groups too.
func TestManyRows(t *testing.T) {
	var in strings.Builder
	for i := range 60_000 {
		fmt.Fprintf(&in, `{"id":%d,"s":"%0100d","few":"%d"}`+"\n", i, i, i%5)
	}
	code, b, errb := runParquet(t, `{"columns":[{"name":"id","type":"int64","optional":false},{"name":"s","type":"string"},{"name":"few","type":"string"}],"rowGroupRows":25000}`, in.String())
	if code != 0 || !strings.Contains(errb, "wrote 60000 rows in 3 row groups") {
		t.Fatalf("exit %d: %s", code, errb)
	}
	if got := readBack(t, b); got != in.String() {
		t.Error("the rows read back differ")
	}
}

// What a value may look like, and how it reads back.
func TestValues(t *testing.T) {
	for _, c := range []struct{ typ, in, want string }{
		{`"int64"`, `5.0`, `5`},
		{`"int64"`, `1e3`, `1000`},
		{`"int64"`, `-0`, `0`},
		{`"int64"`, `9.223372036854775807e18`, `9223372036854775807`},
		{`"int32"`, `120e-1`, `12`},
		{`"double"`, `1`, `1`},
		{`"timestamp"`, `"2026-12-30T14:00:00.000001+02:00"`, `"2026-12-30T12:00:00.000001Z"`},
		{`"timestamp"`, `"2026-12-30T14:00:00.100000000000Z"`, `"2026-12-30T14:00:00.1Z"`},
		{`"decimal","precision":5,"scale":2`, `"1.5"`, `1.5`},
		{`"decimal","precision":5,"scale":2`, `1.500`, `1.5`},
		{`"decimal","precision":5,"scale":2`, `"-012.30"`, `-12.3`},
		{`"decimal","precision":5,"scale":2`, `1.2e2`, `120`},
		{`"decimal","precision":5,"scale":0`, `0e99999999999999999999`, `0`},
		{`"json"`, `{ "a" : [ 1 , "<" ] }`, `{"a":[1,"<"]}`},
		{`"string"`, `"\ud83c\udf89 \ufffd"`, `"🎉 �"`},
	} {
		cfg := `{"columns":[{"name":"v","type":` + c.typ + `}]}`
		code, b, errb := runParquet(t, cfg, `{"v":`+c.in+`}`)
		if code != 0 {
			t.Errorf("%s %s: exit %d: %s", c.typ, c.in, code, errb)
			continue
		}
		if got := readBack(t, b); got != `{"v":`+c.want+"}\n" {
			t.Errorf("%s %s: got %s, want %s", c.typ, c.in, got, c.want)
		}
	}
}

func TestBadValuesFail(t *testing.T) {
	for _, c := range []struct{ typ, in, want string }{
		{`"int64"`, `"5"`, `a string, not a number`},
		{`"int64"`, `1.5`, `a number of 3 characters is not a whole number`},
		{`"int64"`, `9223372036854775808`, `a number of 19 characters does not fit in int64`},
		{`"int64"`, `1e19`, `a number of 4 characters does not fit in int64`},
		{`"int64"`, `1e999999999999999999999`, `does not fit in int64`},
		{`"int64"`, `true`, `a boolean, not a number`},
		{`"int32"`, `2147483648`, `does not fit in int32`},
		{`"int32"`, `[1]`, `an array, not a number`},
		{`"float"`, `1e39`, `a number of 4 characters is too large for a 32-bit float`},
		{`"double"`, `1e309`, `a number of 5 characters is too large for a 64-bit float`},
		{`"double"`, `"nan"`, `a string, not a number`},
		{`"bool"`, `1`, `a number, not true or false`},
		{`"bool"`, `"true"`, `a string, not true or false`},
		{`"string"`, `1`, `a number, not a string`},
		{`"string"`, `{}`, `an object, not a string`},
		{`"string"`, `"\ud800"`, `half of a character`},
		{`"date"`, `"2026-02-30"`, `a string of 10 bytes is not a date`},
		{`"date"`, `"2026-12-30T00:00:00Z"`, `is not a date`},
		{`"date"`, `20260101`, `a number, not a string`},
		{`"timestamp"`, `"2026-12-30 12:00:00"`, `is not a time like`},
		{`"timestamp"`, `"2026-12-30T12:00:00"`, `is not a time like`},
		{`"timestamp"`, `"2026-12-30T12:00:00.1234567Z"`, `is finer than a microsecond`},
		{`"timestamp"`, `"2026-12-30T12:00:00.0000000001Z"`, `is finer than a microsecond`},
		{`"timestamp"`, `1767096000`, `a number, not a string`},
		{`"decimal","precision":5,"scale":2`, `1.234`, `a number of 5 characters has more than 2 digits after the point`},
		{`"decimal","precision":5,"scale":2`, `1000`, `a number of 4 characters does not fit in decimal(5,2)`},
		{`"decimal","precision":5,"scale":2`, `1e-999999999999999999999`, `digits after the point`},
		{`"decimal","precision":5,"scale":2`, `"1,5"`, `a string of 3 bytes is not a number`},
		{`"decimal","precision":5,"scale":2`, `""`, `a string of 0 bytes is not a number`},
		{`"decimal","precision":5,"scale":2`, `"0x10"`, `is not a number`},
		{`"decimal","precision":5,"scale":2`, `"NaN"`, `is not a number`},
		{`"decimal","precision":5,"scale":2`, `false`, `a boolean, not a number`},
		{`"bytes"`, `"a-_="`, `is not base64`},
		{`"bytes"`, `"YQ"`, `is not base64`},
	} {
		cfg := `{"columns":[{"name":"v","type":` + c.typ + `}]}`
		code, _, errb := runParquet(t, cfg, "{\"v\":null}\n{\"v\":"+c.in+"}\n")
		if code != 1 || !strings.HasPrefix(errb, `json-parquet: line 2: column "v": `) || !strings.Contains(errb, c.want) {
			t.Errorf("%s %s: exit %d, stderr %q, want %q", c.typ, c.in, code, errb, c.want)
		}
	}
}

func TestBadLinesFail(t *testing.T) {
	for in, want := range map[string]string{
		"{\"a\":1}\n[1]\n":     "line 2: not a JSON object",
		"{\"a\":1}\n\n":        "line 2: not JSON",
		"{\"a\":1\n":           "line 1: not JSON",
		"{\"a\":1} {\"a\":2}":  "line 1: not JSON: there is more after the object",
		"{\"a\":1,\"a\":2}\n":  `line 1: field "a" is there twice`,
		"{\"b\":\"\xff\"}\n":   "line 1: not JSON: the line is not UTF-8",
		"{\"a\":1}\n{}\n":      `line 2: column "a": the value is missing or null`,
		"{\"a\":null}\n":       `line 1: column "a": the value is missing or null`,
		"{\"a\":1}\n{\"A\":1}": `line 2: column "a": the value is missing or null`,
	} {
		code, _, errb := runParquet(t, `{"columns":[{"name":"a","type":"int64","optional":false}]}`, in)
		if code != 1 || !strings.Contains(errb, want) {
			t.Errorf("%q: exit %d, stderr %q, want %q", in, code, errb, want)
		}
	}
}

// The log tells where a bad value is and what is wrong with it, not what it
// is: a node's log is read by more people than its data.
func TestErrorsHoldNoValues(t *testing.T) {
	const secret = "hunter2"
	for _, typ := range []string{`"string"`, `"int32"`, `"int64"`, `"float"`, `"double"`, `"bool"`, `"date"`, `"timestamp"`, `"decimal","precision":38,"scale":2`, `"bytes"`} {
		for _, v := range []string{`"hunter2"`, `"hunter2\ud800"`, `["hunter2"]`, `{"hunter2":1}`, `7313.7313e700`, `7313.7313`, `"7313.7313"`, `73137313731373137313731373137313731373137313`, `"2026-12-30T12:00:00.7313731373Z"`, `"2026-73-13"`} {
			code, _, errb := runParquet(t, `{"columns":[{"name":"v","type":`+typ+`}]}`, `{"v":`+v+`}`)
			if strings.Contains(errb, secret) || strings.Contains(errb, "7313") || strings.Contains(errb, "73-13") {
				t.Errorf("%s %s: exit %d, stderr %q", typ, v, code, errb)
			}
		}
	}
	for _, line := range []string{`{"v":hunter2}`, `{"v":"hunter2}`, `{"v":1}Q`, `{"v":1,Q}`, `{"v":1 Q}`, `{"v":tQue}`, `Q`, `"hunter2"`, `{"v" Q}`, `{"v":"\Q"}`, `{"v":1}{"v":Q}`} {
		code, _, errb := runParquet(t, `{"columns":[{"name":"v","type":"json"}]}`, line)
		if code != 1 || strings.Contains(errb, "hunter2") || strings.Contains(errb, "Q") || !strings.Contains(errb, "line 1: not ") {
			t.Errorf("%s: exit %d, stderr %q", line, code, errb)
		}
	}
	// A field's name is in the log, but not all of a long one.
	long := strings.Repeat("n", 100_000)
	for _, cfg := range []string{`"ignore"`, `"fail"`} {
		_, _, errb := runParquet(t, `{"columns":[{"name":"v","type":"json"}],"unknownFields":`+cfg+`}`, `{"`+long+`":1}`)
		if len(errb) > 400 || !strings.Contains(errb, "nnn...") {
			t.Errorf("%s: %d bytes in stderr", cfg, len(errb))
		}
	}
	if _, _, errb := runParquet(t, `{"columns":[{"name":"v","type":"json"}]}`, `{"`+long+`":1,"`+long+`":1}`); len(errb) > 600 {
		t.Errorf("twice: %d bytes in stderr", len(errb))
	}
}

func TestUnknownFields(t *testing.T) {
	in := "{\"a\":1}\n{\"z\":[1],\"a\":2}\n{\"z\":3}\n"
	code, b, errb := runParquet(t, `{"columns":[{"name":"a","type":"int32"}]}`, in)
	if code != 0 || strings.Count(errb, `field "z" (first on line 2) is not a column: dropped`) != 1 {
		t.Errorf("exit %d, stderr %q", code, errb)
	}
	if got := readBack(t, b); got != "{\"a\":1}\n{\"a\":2}\n{\"a\":null}\n" {
		t.Errorf("got %s", got)
	}
	code, _, errb = runParquet(t, `{"columns":[{"name":"a","type":"int32"}],"unknownFields":"fail"}`, in)
	if code != 1 || errb != `json-parquet: line 2: field "z" is not a column`+"\n" {
		t.Errorf("fail: exit %d, stderr %q", code, errb)
	}
}

func TestConfigErrors(t *testing.T) {
	col := func(s string) string { return `{"columns":[` + s + `]}` }
	for cfg, want := range map[string]string{
		`{}`:                              "columns is required",
		`{"columns":[]}`:                  "columns is required",
		col(`{}`):                         "columns[0] has no name",
		col(`{"name":"a"}`):               `columns[0] ("a"): type is missing`,
		col(`{"name":"a","type":"text"}`): `type "text" is not string, int32`,
		col(`{"name":"a","type":"bool"},{"name":"a","type":"bool"}`):       `"a" is given twice`,
		col(`{"name":"a","type":"int32","scale":1}`):                       "precision and scale are for the type decimal",
		col(`{"name":"a","type":"decimal"}`):                               "a decimal needs precision and scale",
		col(`{"name":"a","type":"decimal","precision":5}`):                 "a decimal needs precision and scale",
		col(`{"name":"a","type":"decimal","precision":39,"scale":0}`):      "precision 39 is not between 1 and 38",
		col(`{"name":"a","type":"decimal","precision":0,"scale":0}`):       "precision 0 is not between 1 and 38",
		col(`{"name":"a","type":"decimal","precision":3,"scale":4}`):       "scale 4 is not between 0 and the precision, 3",
		col(`{"name":"a","type":"decimal","precision":3,"scale":-1}`):      "scale -1 is not",
		col(`{"name":"a","type":"bool","nullable":true}`):                  "unknown field",
		`{"columns":[{"name":"a","type":"bool"}],"compression":"lz4"}`:     `compression "lz4" is not snappy, zstd, gzip or none`,
		`{"columns":[{"name":"a","type":"bool"}],"rowGroupRows":0}`:        "rowGroupRows 0 is not between 1 and 10000000",
		`{"columns":[{"name":"a","type":"bool"}],"rowGroupRows":10000001}`: "rowGroupRows 10000001 is not",
		`{"columns":[{"name":"a","type":"bool"}],"unknownFields":"drop"}`:  `unknownFields "drop" is not ignore or fail`,
		`{"columns":[{"name":"a","type":"bool"}],"strict":true}`:           "unknown field",
	} {
		if code, out, errb := runParquet(t, cfg, "{}\n"); code != 1 || len(out) != 0 || !strings.Contains(errb, want) {
			t.Errorf("%s: exit %d, %d bytes, stderr %q, want %q", cfg, code, len(out), errb, want)
		}
	}
}

func TestLimits(t *testing.T) {
	defer func(g, b int) { rowGroupBytes, maxBoundsBytes = g, b }(rowGroupBytes, maxBoundsBytes)
	cfg := `{"columns":[{"name":"a","type":"string"}]}`
	in := strings.Repeat(`{"a":"0123456789"}`+"\n", 10)
	rowGroupBytes = 60
	code, b, errb := runParquet(t, cfg, in)
	if code != 0 || !strings.Contains(errb, "10 rows in 3 row groups") || readBack(t, b) != in {
		t.Errorf("row group bytes: exit %d, stderr %q", code, errb)
	}
	maxBoundsBytes = 50 // each row group has two of 10
	if code, _, errb := runParquet(t, cfg, in); code != 1 || !strings.Contains(errb, "line 12") && !strings.Contains(errb, "the smallest and largest value of each column") {
		t.Errorf("bounds: exit %d, stderr %q", code, errb)
	}
}

func TestStopped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var errb bytes.Buffer
	if code := run(ctx, rilltest.Config(t, `{"columns":[{"name":"a","type":"int32"}]}`), strings.NewReader("{}\n"), io.Discard, &errb); code != 0 || errb.Len() != 0 {
		t.Errorf("exit %d, stderr %q", code, errb.String())
	}
}

type brokenPipe struct{}

func (brokenPipe) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestWriteErrorFails(t *testing.T) {
	var errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, `{"columns":[{"name":"a","type":"int32"}]}`), strings.NewReader("{}\n"), brokenPipe{}, &errb)
	if code != 1 || !strings.Contains(errb.String(), "writing: ") {
		t.Errorf("exit %d, stderr %q", code, errb.String())
	}
}

// generated is an input of n rows of about 1 KB.
type generated struct {
	n    int
	left []byte
	peak uint64
}

func (g *generated) Read(p []byte) (int, error) {
	if len(g.left) == 0 {
		if g.n == 0 {
			return 0, io.EOF
		}
		g.n--
		if g.n%20_000 == 0 {
			runtime.GC()
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			g.peak = max(g.peak, m.HeapAlloc)
		}
		g.left = fmt.Appendf(nil, `{"id":%d,"s":"%01000d"}`+"\n", g.n, g.n*7919)
	}
	n := copy(p, g.left)
	g.left = g.left[n:]
	return n, nil
}

// 600 MB of rows are written in the memory of a row group.
func TestMemoryBounded(t *testing.T) {
	if testing.Short() {
		t.Skip("writes 600 MB")
	}
	in := &generated{n: 600_000}
	var before runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	out := 0
	var errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, `{"columns":[{"name":"id","type":"int64"},{"name":"s","type":"string"}],"compression":"none","rowGroupRows":20000}`),
		in, writerFunc(func(p []byte) { out += len(p) }), &errb)
	if code != 0 || out < 500<<20 {
		t.Fatalf("exit %d, %d bytes, stderr %s", code, out, errb.String())
	}
	if grew := int64(in.peak) - int64(before.HeapAlloc); grew > 100<<20 {
		t.Errorf("the heap grew by %d MiB", grew>>20)
	}
}

type writerFunc func(p []byte)

func (w writerFunc) Write(p []byte) (int, error) { w(p); return len(p), nil }

// interopDir, when set, is where TestWriteForInterop leaves a file for the
// duckdb rill's TestJSONParquetInterop, which cannot import this package.
const interopDir = "RUNNEL_PARQUET_INTEROP_DIR"

func TestWriteForInterop(t *testing.T) {
	dir := os.Getenv(interopDir)
	if dir == "" {
		t.Skip("only for the duckdb rill's test")
	}
	for _, compression := range []string{"snappy", "zstd", "gzip", "none"} {
		code, b, errb := runParquet(t, `{"columns":[`+allColumns+`],"rowGroupRows":4,"compression":"`+compression+`"}`, allRows)
		if code != 0 {
			t.Fatal(errb)
		}
		if err := os.WriteFile(filepath.Join(dir, compression+".parquet"), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	rows, _ := json.Marshal(allRows)
	if err := os.WriteFile(filepath.Join(dir, "rows.json"), rows, 0o600); err != nil {
		t.Fatal(err)
	}
}
