package main

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

func raws(s ...string) (out []json.RawMessage) {
	for _, v := range s {
		out = append(out, json.RawMessage(v))
	}
	return out
}

// Messages as the servers write them, with SENTINEL in the place of values.
func TestPlainErrorHidesValues(t *testing.T) {
	pg := func(code, msg string) *pgconn.PgError { return &pgconn.PgError{Code: code, Message: msg} }
	my := func(number uint16, state, msg string) *mysqldriver.MySQLError {
		e := &mysqldriver.MySQLError{Number: number, Message: msg}
		copy(e.SQLState[:], state)
		return e
	}
	long := strings.Repeat("x", 480)
	for _, tc := range []struct {
		err    error
		params []json.RawMessage
		want   string // after "database error "
	}{
		// PostgreSQL
		{pg("22P02", `invalid input syntax for type integer: "SENTINEL"`), nil, `22P02: invalid input syntax for type integer: "…"`},
		{pg("22P02", `invalid input syntax for type integer: "SENTINEL"b" SENTINEL"`), nil, `22P02: invalid input syntax for type integer: "…"`},
		{pg("22P02", "invalid input syntax for type uuid: \"a\nSENTINEL\n\""), nil, `22P02: invalid input syntax for type uuid: "…"`},
		{pg("22P02", `malformed array literal: "{"SENTINEL",NULL}"`), raws(`["SENTINEL",null]`), `22P02: malformed array literal: "…"`},
		{pg("22P02", `invalid input value for enum color: "SENTINEL"`), nil, `22P02: invalid input value for enum color: "…"`},
		{pg("22003", `value "SENTINEL" is out of range for type integer`), nil, `22003: value "…" is out of range for type integer`},
		{pg("22007", `invalid value "SENTINEL" for "YYYY"`), nil, `22007: invalid value "…"`},
		{pg("22008", `date/time field value out of range: "SENTINEL"`), nil, `22008: date/time field value out of range: "…"`},
		{pg("22001", `value too long for type character varying(20)`), raws(`"SENTINEL"`), `22001: value too long for type character varying(…)`},
		{pg("22021", `invalid byte sequence for encoding "UTF8": 0xe2 0x28 0xa1`), nil, `22021: invalid byte sequence for encoding "…": … … …`},
		{pg("22003", `setval: value 4242424242 is out of bounds for sequence "s" (1..100)`), nil, `22003: setval: value … is out of bounds for sequence "…" (…)`},
		{pg("42601", `syntax error at or near "SENTINEL"`), nil, `42601: syntax error at or near "…"`},
		{&pgconn.PgError{Code: "42703", Message: `column "x" does not exist`, Position: 8}, nil, `42703: column "…" does not exist (at character 8 of the statement)`},
		{&pgconn.PgError{Code: "23505", Message: `duplicate key value violates unique constraint "t_pkey"`, Detail: "Key (id)=(SENTINEL) already exists.",
			Hint: "SENTINEL", Where: "SENTINEL", InternalQuery: "SENTINEL", TableName: "t", ConstraintName: "t_pkey"}, raws(`"SENTINEL"`),
			`23505: duplicate key value violates unique constraint "…" (table t, constraint t_pkey)`},
		{&pgconn.PgError{Code: "23502", Message: `null value in column "n" of relation "t" violates not-null constraint`, Detail: "Failing row contains (SENTINEL, null).",
			TableName: "t", ColumnName: "n"}, raws(`"SENTINEL"`, `null`), `23502: null value in column "…" violates not-null constraint (table t, column n)`},
		{pg("22P02", `неверный синтаксис для типа integer: «SENTINEL»`), nil, `22P02: неверный синтаксис для типа integer: «…»`},
		{pg("22P02", `ungültige Eingabesyntax für Typ integer: »SENTINEL«`), nil, `22P02: ungültige Eingabesyntax für Typ integer: »…«`},
		{pg("22P02", `never closed: "SENTINEL`), nil, `22P02: never closed: "…`},
		{pg("P0001", `no user SENTINEL`), nil, "P0001: " + notShown},
		{&pgconn.PgError{Code: "23505", Message: "user SENTINEL is there", ConstraintName: "SENTINEL", Routine: "exec_stmt_raise"}, nil, "23505: " + notShown},
		{&pgconn.PgError{Code: "22000", Message: "user SENTINEL", File: "plpy_elog.c"}, nil, "22000: " + notShown},
		{pg("XX000", `bad thing SENTINEL here`), raws(`null`, `""`, `"a"`, `{"k":["SENTINEL"]}`), "XX000: bad thing … here"},
		{pg("XX000", "got a\nSENTINEL b, a cat"), raws(`"a\nSENTINEL b"`, `"a"`), "XX000: got …, … cat"},
		// MySQL and MariaDB
		{my(1366, "HY000", "Incorrect integer value: 'SENTINEL' for column 'n' at row 1"), nil, "1366 (HY000): Incorrect integer value: '…' at row 1 (column n)"},
		{my(1366, "22007", "Incorrect integer value: 'SENTINEL' for column `d`.`t`.`n` at row 2"), nil, "1366 (22007): Incorrect integer value: '…' at row 2 (column n)"},
		{my(1366, "HY000", "Incorrect integer value: 'a' for column 'SENTINEL' at row 1"), nil, "1366 (HY000): Incorrect integer value: '…' at row 1"},
		{my(1366, "HY000", "Incorrect string value: '\\xF0\\x9F SENTINEL' for column 'n' at row 1"), nil, "1366 (HY000): Incorrect string value: '…' at row 1 (column n)"},
		{my(1292, "22007", "Incorrect datetime value: 'SENTINEL\nSENTINEL' for column 'n' at row 1"), nil, "1292 (22007): Incorrect datetime value: '…' at row 1 (column n)"},
		{my(1292, "22007", "Truncated incorrect DOUBLE value: 'SENTINEL'"), nil, "1292 (22007): Truncated incorrect DOUBLE value: '…'"},
		{my(1062, "23000", "Duplicate entry 'a'SENTINEL-1' for key 't.PRIMARY'"), nil, "1062 (23000): Duplicate entry '…'"},
		{my(1062, "23000", "Duplicate entry 'a'SENTINEL"+long), nil, "1062 (23000): Duplicate entry '…'"},
		{my(1062, "23000", "Duplicate entry 'a'b'SENTINEL"+long), nil, "1062 (23000): Duplicate entry '…'"},
		{my(1406, "22001", "Data too long for column 'n' at row 1"), raws(`"SENTINEL"`), "1406 (22001): Data too long for column '…' at row 1 (column n)"},
		{my(1264, "22003", "Out of range value for column 'n' at row 12"), nil, "1264 (22003): Out of range value for column '…' at row 12 (column n)"},
		{my(1690, "22003", "BIGINT UNSIGNED value is out of range in '(1 - SENTINEL)'"), nil, "1690 (22003): BIGINT UNSIGNED value is out of range in '…'"},
		{my(1367, "22007", "Illegal double '1e400SENTINEL' value found during parsing"), nil, "1367 (22007): Illegal double '…'"},
		{my(3140, "22032", `Invalid JSON text: "Invalid value." at position 0 in value for column 't.j'.`), nil, `3140 (22032): Invalid JSON text: "…"`},
		{my(1064, "42000", "You have an error in your SQL syntax; check the manual for the right syntax to use near 'SENTINEL' at line 3"), nil,
			"1064 (42000): You have an error in your SQL syntax; check the manual for the right syntax to use near '…' at line 3"},
		{my(1048, "23000", "Column 'n' cannot be null"), nil, "1048 (23000): Column '…' cannot be null (column n)"},
		{my(1146, "42S02", "Table 'd.t' doesn't exist"), nil, "1146 (42S02): Table '…' doesn't exist"},
		{my(1136, "21S01", "Column count doesn't match value count at row 1"), nil, "1136 (21S01): Column count doesn't match value count at row 1"},
		{my(1644, "45000", "refused SENTINEL"), nil, "1644 (45000): " + notShown},
		{my(1062, "45000", "refused SENTINEL"), nil, "1062 (45000): " + notShown},
		{my(1062, "23000", "refused SENTINEL"), raws(`"SENTINEL"`), "1062 (23000): refused …"},
	} {
		got := plainError(fmt.Errorf("w: %w", tc.err), tc.params, "id", "n").Error()
		if got != "database error "+tc.want || strings.Contains(got, "SENTINEL") {
			t.Errorf("%s\nwant %s", got, tc.want)
		}
	}
	if got := plainError(io.ErrUnexpectedEOF, nil); got != io.ErrUnexpectedEOF {
		t.Errorf("a connection's error became %v", got)
	}
}
