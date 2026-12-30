//go:build cgo

package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"runnel.stream/runnel/rills/internal/rill"
)

// goAtRoot runs the go command in the repository's root module, where the
// parquet rills are: they are commands, which this module cannot import.
func goAtRoot(t *testing.T, env []string, args ...string) {
	t.Helper()
	cmd := exec.Command("go", args...)
	cmd.Dir = filepath.Join("..", "..")
	cmd.Env = append(os.Environ(), env...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}

// DuckDB reads what json-parquet writes: the same values, and the types the
// config named.
func TestJSONParquetInterop(t *testing.T) {
	if testing.Short() {
		t.Skip("builds another rill")
	}
	dir := t.TempDir()
	goAtRoot(t, []string{"RUNNEL_PARQUET_INTEROP_DIR=" + dir}, "test", "-count=1", "-run", "^TestWriteForInterop$", "./rills/json-parquet")
	b, err := os.ReadFile(filepath.Join(dir, "rows.json"))
	if err != nil {
		t.Fatal(err)
	}
	var want string
	if err := json.Unmarshal(b, &want); err != nil {
		t.Fatal(err)
	}
	for _, compression := range []string{"snappy", "zstd", "gzip", "none"} {
		from := "FROM read_parquet('" + filepath.Join(dir, compression+".parquet") + "')"
		// This rill prints a FLOAT with the digits of a DOUBLE, and rounds the
		// numbers in a JSON value: both are compared as text.
		code, out, errb := runQuery(t, testEnv(t, nil), configJSON(t, map[string]any{"sql": "SELECT * REPLACE (f::VARCHAR AS f, j::VARCHAR AS j) " + from}))
		if code != 0 {
			t.Fatalf("%s: exit %d: %s", compression, code, errb)
		}
		got, rows := strings.Split(out, "\n"), strings.Split(want, "\n")
		if len(got) != len(rows) {
			t.Fatalf("%s: %d rows, want %d", compression, len(got)-1, len(rows)-1)
		}
		for i := range rows {
			if g, w := sameForm(t, got[i], false), sameForm(t, rows[i], true); g != w {
				t.Errorf("%s: row %d\n got %s\nwant %s", compression, i+1, g, w)
			}
		}
		_, out, errb = runQuery(t, testEnv(t, nil), configJSON(t, map[string]any{"sql": "SELECT string_agg(column_type, ' ') AS types FROM (DESCRIBE SELECT * " + from + ")"}))
		if want := `{"types":"VARCHAR INTEGER BIGINT FLOAT DOUBLE BOOLEAN DATE TIMESTAMP WITH TIME ZONE DECIMAL(9,2) DECIMAL(18,6) DECIMAL(38,10) BLOB JSON"}` + "\n"; out != want {
			t.Errorf("%s: %s%s", compression, out, errb)
		}
		// The smallest and largest values in the file skip no row they
		// should not.
		for where, n := range map[string]int{
			"d > 0": 3, "s = ''": 1, "s > 'h'": 2, "i64 = 9007199254740993": 1, "\"at\" < TIMESTAMPTZ '1900-01-01 00:00:00Z'": 1,
			"big > 0": 3, "day = DATE '1970-01-01'": 1, "raw = '\\xFF\\xEF'::BLOB": 1, "small < 0": 1,
		} {
			_, out, errb = runQuery(t, testEnv(t, nil), configJSON(t, map[string]any{"sql": "SELECT count(*) AS n " + from + " WHERE " + where}))
			if out != fmt.Sprintf(`{"n":%d}`+"\n", n) {
				t.Errorf("%s: %s: %s%s, want %d", compression, where, out, errb, n)
			}
		}
	}
}

// sameForm is a row with its keys sorted, its field f as a number of 32
// bits and its field j, which is a JSON value when raw is set, as text.
func sameForm(t *testing.T, line string, raw bool) string {
	t.Helper()
	if line == "" {
		return ""
	}
	var row map[string]json.RawMessage
	if err := json.Unmarshal([]byte(line), &row); err != nil {
		t.Fatal(err)
	}
	if j := string(row["j"]); raw && j != "null" {
		b, err := rill.Marshal(j)
		if err != nil {
			t.Fatal(err)
		}
		row["j"] = b
	}
	if f := strings.ToLower(strings.Trim(string(row["f"]), `"`)); f != "null" {
		v, err := strconv.ParseFloat(f, 32)
		if err != nil {
			t.Fatal(err)
		}
		row["f"] = fmt.Appendf(nil, "%q", fmt.Sprint(float32(v)))
	}
	b, err := rill.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// parquet-json gives the rows of a file DuckDB wrote as this rill does.
func TestParquetJSONInterop(t *testing.T) {
	if testing.Short() {
		t.Skip("builds another rill")
	}
	bin := filepath.Join(t.TempDir(), "parquet-json")
	goAtRoot(t, nil, "build", "-o", bin, "./rills/parquet-json")
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Only values both write alike: see the docs of parquet-json.
	const query = `SELECT i AS id, 'name ' || (i %% 100) AS name, CASE WHEN i %% 7 = 0 THEN NULL ELSE i * 1000003 END AS n,
		(i %% 100)::TINYINT AS tiny, (i %% 60000)::USMALLINT AS ushort, 18446744073709551615::UBIGINT - i AS ulong,
		i / 7 AS d, (i / 8)::DECIMAL(9,3) AS dec, (i::DECIMAL(38,0) * 1000000007 * 1000000007)::DECIMAL(38,2) AS big,
		DATE '2026-12-30' - i::INTEGER AS day, TIMESTAMP '2026-12-30 01:02:03.456789' + to_seconds(i) AS at,
		TIMESTAMPTZ '2026-12-30 01:02:03Z' AS tz, TIME '01:02:03.5' AS clock, i %% 2 = 0 AS even, encode('b' || i) AS raw,
		'00010203-0405-0607-0809-0a0b0c0d0e0f'::UUID AS u, CASE i %% 4 WHEN 0 THEN NULL WHEN 1 THEN [] WHEN 2 THEN [NULL, i] ELSE [i] END AS list,
		[[i], [], NULL] AS deep, {'a': i, 'b': {'c': [{'d': 'x'}, NULL]}} AS st, MAP {'k': i} AS m, MAP {i: 'v'} AS nums,
		('a' || i %% 3)::ENUM ('a0', 'a1', 'a2') AS en, 'NaN'::DOUBLE AS nan
		FROM range(%d) t(i)`
	for _, opts := range []string{"COMPRESSION snappy", "COMPRESSION zstd", "COMPRESSION gzip", "COMPRESSION brotli", "COMPRESSION lz4_raw", "COMPRESSION uncompressed", "PARQUET_VERSION v2", "ROW_GROUP_SIZE 2048"} {
		var joined []byte
		var want string
		for i, n := range []int{5000, 3} {
			p := filepath.Join(t.TempDir(), fmt.Sprint(i, ".parquet"))
			if _, err := db.Exec("COPY (" + fmt.Sprintf(query, n) + ") TO '" + p + "' (FORMAT parquet, " + opts + ")"); err != nil {
				t.Fatalf("%s: %v", opts, err)
			}
			b, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			joined = append(joined, b...)
			code, out, errb := runQuery(t, testEnv(t, nil), configJSON(t, map[string]any{"sql": "SELECT * FROM read_parquet('" + p + "')"}))
			if code != 0 {
				t.Fatalf("%s: exit %d: %s", opts, code, errb)
			}
			want += out
		}
		cmd := exec.Command(bin)
		var out, errb bytes.Buffer
		cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(joined), &out, &errb
		if err := cmd.Run(); err != nil {
			t.Fatalf("%s: %v: %s", opts, err, errb.String())
		}
		got, rows := strings.Split(out.String(), "\n"), strings.Split(want, "\n")
		if len(got) != len(rows) {
			t.Fatalf("%s: %d rows, want %d", opts, len(got)-1, len(rows)-1)
		}
		for i := range rows {
			if got[i] != rows[i] {
				t.Errorf("%s: row %d\n got %s\nwant %s", opts, i+1, got[i], rows[i])
				break
			}
		}
	}
}
