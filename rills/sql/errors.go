package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	mssql "github.com/microsoft/go-mssqldb"
)

const masked = "…"

// notShown stands for a message whose words the database's own code chose.
const notShown = "a message of the database's own code (a trigger or function), not shown because it may hold values"

// plainError is a database's error as its code and its message without
// values: everything from the message's first quote to its last is taken
// out, and so are numbers and the strings of params, the statement's
// values, outside the quotes. That takes out names too, so PostgreSQL's come
// from the error's own fields, and MySQL's and SQL Server's column only when it
// is one of columns, those the statement writes. PostgreSQL's detail, hint and
// context are left out. Any other error, of the connection, stays as it is.
func plainError(err error, params []json.RawMessage, columns ...string) error {
	var pe *pgconn.PgError
	var me *mysqldriver.MySQLError
	var se mssql.Error
	switch {
	case errors.As(err, &pe):
		return postgresError(pe, params)
	case errors.As(err, &me):
		return mysqlError(me, params, columns)
	case errors.As(err, &se):
		return sqlserverError(se, params, columns)
	}
	return err
}

func postgresError(pe *pgconn.PgError, params []json.RawMessage) error {
	if postgresRaised(pe) {
		return fmt.Errorf("database error %s: %s", pe.Code, notShown)
	}
	head, quoted, tail := cutQuoted(pe.Message)
	msg := maskWords(head, params) + quoted + maskWords(tail, params)
	var where []string
	for _, f := range []struct{ name, val string }{
		{"table", pe.TableName}, {"column", pe.ColumnName}, {"constraint", pe.ConstraintName}, {"type", pe.DataTypeName},
	} {
		if f.val != "" {
			where = append(where, f.name+" "+f.val)
		}
	}
	if pe.Position > 0 {
		where = append(where, "at character "+itoa(int(pe.Position))+" of the statement")
	}
	return databaseError(pe.Code, msg, where)
}

// postgresRaised reports whether the error was made by a function's code
// (RAISE, ASSERT and their like in other languages), which may put any text
// in any of its fields, under any code.
func postgresRaised(pe *pgconn.PgError) bool {
	switch pe.Code {
	case "P0001", "P0004":
		return true
	}
	switch pe.Routine {
	case "exec_stmt_raise", "exec_stmt_assert":
		return true
	}
	return slices.Contains([]string{"plperl.c", "plpy_elog.c", "plpy_plpymodule.c", "pltcl.c"}, pe.File)
}

// mysqlTailRE is how a message may go on after its last quote. MySQL cuts
// long messages, so the last quote may be one inside a value: any other end
// is taken out.
var mysqlTailRE = regexp.MustCompile(`( cannot be null| doesn't exist| doesn't have a default value)?( at (row|line) [0-9]+)?$`)

func mysqlError(me *mysqldriver.MySQLError, params []json.RawMessage, columns []string) error {
	code := itoa(int(me.Number))
	state := ""
	if me.SQLState[0] != 0 {
		state = string(me.SQLState[:])
		code += " (" + state + ")"
	}
	// SIGNAL's numbers, and the state it is mostly used with.
	if me.Number >= 1642 && me.Number <= 1645 || state == "45000" {
		return fmt.Errorf("database error %s: %s", code, notShown)
	}
	at := mysqlTailRE.FindStringIndex(me.Message)[0] // it matches the empty end too
	msg, tail := me.Message[:at], me.Message[at:]
	var where []string
	for _, c := range columns {
		for _, q := range []string{"'", "`"} {
			before, ok := strings.CutSuffix(msg, q+c+q)
			if ok && (strings.HasSuffix(strings.ToLower(before), "column ") || strings.HasSuffix(before, "field ") || strings.HasSuffix(before, "Field ") || strings.HasSuffix(before, "`.")) {
				where = []string{"column " + c}
			}
		}
	}
	head, quoted, _ := cutQuoted(msg)
	return databaseError(code, maskWords(head, params)+quoted+tail, where)
}

// sqlserverTailRE is how a message of SQL Server may go on after its last
// quote. A value may hold quotes, and a duplicate key's value stands without
// any, so any other end is taken out.
var sqlserverTailRE = regexp.MustCompile(`^(\.| to data type [a-z0-9_]+\.| overflowed an? [a-z0-9_]+ column\.|; column does not allow nulls\. (INSERT|UPDATE) fails\.)`)

// sqlserverColumnRE finds the column in the messages of the errors 515 (NULL
// not allowed) and 2628 (too long), which name it before any value.
var sqlserverColumnRE = regexp.MustCompile(`column '([^']*)'`)

func sqlserverError(se mssql.Error, params []json.RawMessage, columns []string) error {
	if len(se.All) > 0 {
		se = se.All[0] // the cause; the others follow from it
	}
	code := itoa(int(se.Number))
	if se.Number == 0 {
		// The driver's own: the server gave no reason, or ended the transaction.
		return errors.New(se.Message)
	}
	if se.Number >= 50000 { // RAISERROR and THROW
		return fmt.Errorf("database error %s: %s", code, notShown)
	}
	var where []string
	if m := sqlserverColumnRE.FindStringSubmatch(se.Message); m != nil && (se.Number == 515 || se.Number == 2628) && slices.Contains(columns, m[1]) {
		where = []string{"column " + m[1]}
	}
	head, quoted, tail := cutQuoted(se.Message)
	if t := sqlserverTailRE.FindString(tail); t != tail {
		tail = t + " " + masked
	}
	// A value in brackets with no quote before it.
	if i := strings.IndexByte(head, '('); i >= 0 {
		head, quoted, tail = head[:i]+"("+masked+")", "", ""
	}
	return databaseError(code, maskWords(head, params)+quoted+tail, where)
}

func databaseError(code, msg string, where []string) error {
	if len(where) > 0 {
		msg += " (" + strings.Join(where, ", ") + ")"
	}
	return fmt.Errorf("database error %s: %s", code, msg)
}

// quotes are what the databases put around a value or name, in the
// languages PostgreSQL's messages are translated to.
const quotes = "\"'`«»‹›“”„‟‘’‚‛「」『』"

// contractionRE is an apostrophe that quotes nothing, as in "doesn't" and
// "table's".
var contractionRE = regexp.MustCompile(`(n['’]t|\pL['’]s)( |$)`)

// cutQuoted cuts msg into what is before its first quote, the masked quote,
// and what is after its last quote. A value may hold quotes itself, so no
// quote in between says where a value ends. After a quote that is not
// closed nothing is left.
func cutQuoted(msg string) (head, quoted, tail string) {
	// Contractions are found by a text of the same length without them.
	plain := contractionRE.ReplaceAllStringFunc(msg, func(s string) string {
		return strings.NewReplacer("'", "x", "’", "xxx").Replace(s)
	})
	first := strings.IndexAny(plain, quotes)
	if first < 0 {
		return msg, "", ""
	}
	_, n := utf8.DecodeRuneInString(msg[first:])
	open := msg[first : first+n]
	last := strings.LastIndexAny(plain, quotes)
	if last == first {
		return msg[:first], open + masked, ""
	}
	_, n = utf8.DecodeRuneInString(msg[last:])
	end := msg[last : last+n]
	if len(open) == 1 { // a plain quote closes itself
		end = open
	}
	return msg[:first], open + masked + end, msg[last+n:]
}

// numberWordRE is a word with a digit in it: a number, a date, a byte.
var numberWordRE = regexp.MustCompile(`[\pL\pN_.:+\\-]*\pN[\pL\pN_.:+\\-]*`)

// maskWords takes params' strings, where they stand as whole words, and
// numbers out of the unquoted text.
func maskWords(text string, params []json.RawMessage) string {
	if text == "" {
		return ""
	}
	var found []string
	for _, p := range params {
		found = stringsIn(found, p, text)
	}
	// Longest first: a value inside another must not break that one up.
	slices.SortFunc(found, func(a, b string) int { return len(b) - len(a) })
	for _, v := range slices.Compact(found) {
		text = replaceWord(text, v)
	}
	return numberWordRE.ReplaceAllString(text, masked)
}

// stringsIn appends the strings anywhere in the JSON value raw that text
// contains.
func stringsIn(found []string, raw json.RawMessage, text string) []string {
	if len(raw) == 0 || !strings.ContainsRune(`"[{`, rune(raw[0])) {
		return found
	}
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return found
	}
	var walk func(any)
	walk = func(v any) {
		switch v := v.(type) {
		case string:
			if v = strings.TrimSpace(v); v != "" && strings.Contains(text, v) {
				found = append(found, v)
			}
		case []any:
			for _, e := range v {
				walk(e)
			}
		case map[string]any:
			for k, e := range v {
				walk(k)
				walk(e)
			}
		}
	}
	walk(v)
	return found
}

// replaceWord masks v in text where no letter or digit goes on with it: a
// value "a" does not take the a's out of the message.
func replaceWord(text, v string) string {
	word := func(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) }
	var b strings.Builder
	from := 0
	for {
		i := strings.Index(text[from:], v)
		if i < 0 {
			break
		}
		i += from
		end := i + len(v)
		before, _ := utf8.DecodeLastRuneInString(text[:i])
		after, _ := utf8.DecodeRuneInString(text[end:])
		if word(before) || word(after) {
			_, n := utf8.DecodeRuneInString(text[i:])
			b.WriteString(text[from : i+n])
			from = i + n
			continue
		}
		b.WriteString(text[from:i] + masked)
		from = end
	}
	return b.String() + text[from:]
}
