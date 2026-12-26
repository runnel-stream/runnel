package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestPostgresValuesToJSON(t *testing.T) {
	for _, tc := range []struct {
		oid      uint32
		in, want string
	}{
		{pgtype.Int4OID, "-7", `-7`},
		{pgtype.Int8OID, "9007199254740992", `9007199254740992`},
		{pgtype.Int8OID, "9007199254740993", `"9007199254740993"`},
		{pgtype.Int8OID, "-9223372036854775808", `"-9223372036854775808"`},
		{pgtype.Float8OID, "1e+20", `1e+20`},
		{pgtype.Float8OID, "NaN", `"NaN"`},
		{pgtype.Float4OID, "-Infinity", `"-Infinity"`},
		{pgtype.NumericOID, "1.50", `"1.50"`},
		{pgtype.BoolOID, "t", `true`},
		{pgtype.BoolOID, "f", `false`},
		{pgtype.TextOID, "a<b\"\n", `"a<b\"\n"`},
		{pgtype.TextOID, "", `""`},
		{pgtype.UUIDOID, "0192d3a4-0000-7000-8000-000000000001", `"0192d3a4-0000-7000-8000-000000000001"`},
		{pgtype.TimestamptzOID, "2026-12-24 10:00:00.120+00", `"2026-12-24T10:00:00.12Z"`},
		{pgtype.TimestamptzOID, "2026-12-24 10:00:00+05:30", `"2026-12-24T04:30:00Z"`},
		{pgtype.TimestamptzOID, "infinity", `"infinity"`},
		{pgtype.TimestampOID, "2026-12-24 10:00:00", `"2026-12-24T10:00:00Z"`},
		{pgtype.DateOID, "2026-12-24", `"2026-12-24"`},
		{pgtype.ByteaOID, `\x00ff`, `"AP8="`},
		{pgtype.ByteaOID, `\x`, `""`},
		{pgtype.JSONOID, "{\n \"b\": 12345678901234567890,\n \"a\": \"<\"}", `{"b":12345678901234567890,"a":"<"}`},
		{pgtype.JSONBOID, `"x"`, `"x"`},
		{pgtype.Int4ArrayOID, `{1,NULL,3}`, `[1,null,3]`},
		{pgtype.Int4ArrayOID, `{}`, `[]`},
		{pgtype.Int4ArrayOID, `{{1,2},{3,4}}`, `[[1,2],[3,4]]`},
		{pgtype.Int4ArrayOID, `[2:3]={1,2}`, `[1,2]`},
		{pgtype.TextArrayOID, `{a,"b \"c\" \\ ,}","","NULL",NULL}`, `["a","b \"c\" \\ ,}","","NULL",null]`},
		{pgtype.NumericArrayOID, `{1.10}`, `["1.10"]`},
		{pgtype.JSONBArrayOID, `{"{\"a\": 1}"}`, `[{"a":1}]`},
		{999999, "(1,2)", `"(1,2)"`},
	} {
		got, err := pgJSON(tc.oid, []byte(tc.in))
		if err != nil || string(got) != tc.want {
			t.Errorf("%d %q: %s, %v; want %s", tc.oid, tc.in, got, err, tc.want)
		}
	}
	if got, _ := pgJSON(pgtype.TextOID, nil); string(got) != "null" {
		t.Errorf("NULL: %s", got)
	}
	for _, bad := range []string{"", "{", "{1", `{"a`, `{"a\`, "{1}x", "1", "{1,"} {
		if got, err := pgJSON(pgtype.Int4ArrayOID, []byte(bad)); err == nil {
			t.Errorf("array %q: %s, want an error", bad, got)
		}
	}
}

func TestPostgresParams(t *testing.T) {
	for _, tc := range []struct {
		oid      uint32
		in, want string
	}{
		{pgtype.TextOID, `"a\u00e9"`, "aé"},
		{pgtype.Int8OID, `9223372036854775807`, "9223372036854775807"},
		{pgtype.Int8OID, `"9223372036854775807"`, "9223372036854775807"},
		{pgtype.Int4OID, `5.0`, "5"},
		{pgtype.Int4OID, `1e3`, "1000"},
		{pgtype.Int4OID, `1.5`, "1.5"}, // the server refuses it
		{pgtype.NumericOID, `1.10`, "1.10"},
		{pgtype.BoolOID, `true`, "true"},
		{pgtype.JSONBOID, `"x"`, `"x"`},
		{pgtype.JSONBOID, `[1, 2]`, `[1, 2]`},
		{pgtype.TextOID, `{"a":1}`, `{"a":1}`},
		{pgtype.ByteaOID, `"AP8="`, `\x00ff`},
		{pgtype.Int4ArrayOID, `[1,null,3]`, `{"1",NULL,"3"}`},
		{pgtype.Int4ArrayOID, `[[1,2],[3,4]]`, `{{"1","2"},{"3","4"}}`},
		{pgtype.TextArrayOID, `["a\"\\", "NULL", ""]`, `{"a\"\\","NULL",""}`},
		{pgtype.TextArrayOID, `[]`, `{}`},
		{pgtype.JSONBArrayOID, `[[1],{"a":1}]`, `{"[1]","{\"a\":1}"}`},
	} {
		got, err := pgParam(tc.oid, json.RawMessage(tc.in))
		if err != nil || string(got) != tc.want {
			t.Errorf("%d %s: %s, %v; want %s", tc.oid, tc.in, got, err, tc.want)
		}
	}
	if got, err := pgParam(pgtype.JSONBOID, json.RawMessage("null")); got != nil || err != nil {
		t.Errorf("null: %q, %v", got, err)
	}
	if _, err := pgParam(pgtype.ByteaOID, json.RawMessage(`"not base64!"`)); err == nil {
		t.Error("bytea took a value that is not base64")
	}
}

func TestMySQLValuesToJSON(t *testing.T) {
	for _, tc := range []struct{ typ, in, want string }{
		{"INT", "-7", `-7`},
		{"UNSIGNED BIGINT", "18446744073709551615", `"18446744073709551615"`},
		{"YEAR", "2026", `2026`},
		{"DOUBLE", "1e-07", `1e-07`},
		{"DECIMAL", "1.50", `"1.50"`},
		{"BIT", "\x01\x02", `258`},
		{"BIT", "\xff\xff\xff\xff\xff\xff\xff\xff", `"18446744073709551615"`},
		{"JSON", `{"a": 1}`, `{"a":1}`},
		{"DATETIME", "2026-12-24 10:00:00.500000", `"2026-12-24T10:00:00.5Z"`},
		{"TIMESTAMP", "2026-12-24 10:00:00", `"2026-12-24T10:00:00Z"`},
		{"DATETIME", "0000-00-00 00:00:00", `"0000-00-00 00:00:00"`},
		{"DATE", "2026-12-24", `"2026-12-24"`},
		{"TIME", "-10:00:00", `"-10:00:00"`},
		{"BLOB", "\x00\xff", `"AP8="`},
		{"VARCHAR", "", `""`},
	} {
		if got := mysqlJSON(tc.typ, []byte(tc.in)); string(got) != tc.want {
			t.Errorf("%s %q: %s, want %s", tc.typ, tc.in, got, tc.want)
		}
	}
	if got := mysqlJSON("INT", nil); string(got) != "null" {
		t.Errorf("NULL: %s", got)
	}
}

func TestMySQLParams(t *testing.T) {
	for _, tc := range []struct{ typ, in, want string }{
		{"", `null`, "<nil> <nil>"},
		{"", `7`, "int64 7"},
		{"", `18446744073709551615`, "uint64 18446744073709551615"},
		{"DECIMAL", `1.10`, "string 1.10"},
		{"", `true`, "int64 1"},
		{"", `false`, "int64 0"},
		{"JSON", `"x"`, `string "x"`},
		{"JSON", `7`, `string 7`},
		{"TEXT", `{"a":1}`, `string {"a":1}`},
		{"BLOB", `"AP8="`, "[]uint8 [0 255]"},
		{"DATETIME", `"2026-12-24T10:00:00.5+02:00"`, "string 2026-12-24 08:00:00.5"},
		{"DATETIME", `"2026-12-24 10:00:00"`, "string 2026-12-24 10:00:00"},
		{"VARCHAR", `"2026-12-24T10:00:00Z"`, "string 2026-12-24T10:00:00Z"},
	} {
		got, err := mysqlParam(tc.typ, json.RawMessage(tc.in))
		if s := fmt.Sprintf("%T %v", got, got); err != nil || s != tc.want {
			t.Errorf("%s %s: %s, %v; want %s", tc.typ, tc.in, s, err, tc.want)
		}
	}
	if _, err := mysqlParam("BLOB", json.RawMessage(`"not base64!"`)); err == nil {
		t.Error("a blob took a value that is not base64")
	}
}

func TestParseRowAndPick(t *testing.T) {
	in, err := parseRow([]byte(`{"b":1.0,"a":{"l":[{"x":"y"}],"n":null},"b":12345678901234567890}` + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(appendObject(nil, in)); got != `{"b":12345678901234567890,"a":{"l":[{"x":"y"}],"n":null}}`+"\n" {
		t.Errorf("row %s", got)
	}
	for path, want := range map[string]string{"b": "12345678901234567890", "a.l.0.x": `"y"`, "a.n": "null", "a.l.1": "", "c": "", "a.n.x": "", "a.l.x": "", "b.x": ""} {
		got, ok := pick(in, strings.Split(path, "."))
		if ok != (want != "") || string(got) != want && ok {
			t.Errorf("%s: %s, %v; want %s", path, got, ok, want)
		}
	}
	for _, bad := range []string{"", "x", "[1]", "1", `{"a":1`, `{"a":1} {}`, `{"a":1}x`, `{"a" 1}`} {
		if _, err := parseRow([]byte(bad)); err == nil {
			t.Errorf("%q was read as a row", bad)
		}
	}
}
