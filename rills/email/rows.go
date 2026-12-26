package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

var errAttachment = fmt.Errorf("attachRows: the rows are more than %d MiB, too much for an email: write them to a file or a bucket and send a link", maxAttachment>>20)

// lines calls f for each line of r that is not blank, LF included (a last
// line without one gets one), with its number. A line of more than limit
// bytes is an error, found before the rest of it is read. f must not keep
// the line. Like rill.Lines it calls flush before each read that may block,
// and returns nil at the end of r or when ctx ends.
func lines(ctx context.Context, r io.Reader, limit int, flush func() error, f func(n int, line []byte) error) error {
	br := bufio.NewReaderSize(r, 64<<10)
	var line []byte
	for n := 1; ctx.Err() == nil; n++ {
		line = line[:0]
		var err error
		for more := true; more; {
			if br.Buffered() == 0 {
				if err := flush(); err != nil {
					return err
				}
			}
			var part []byte
			part, err = br.ReadSlice('\n')
			if len(line)+len(bytes.TrimSuffix(part, []byte{'\n'})) > limit {
				return fmt.Errorf("line %d: the row is more than %d MiB", n, limit>>20)
			}
			line = append(line, part...)
			more = errors.Is(err, bufio.ErrBufferFull)
		}
		if err != nil && err != io.EOF {
			return fmt.Errorf("reading stdin: %w", err)
		}
		if len(bytes.TrimSpace(line)) > 0 {
			if line[len(line)-1] != '\n' {
				line = append(line, '\n')
			}
			if err := f(n, line); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
	}
	return nil
}

// attachment is the file of rows, lines that each end in LF.
func attachment(a *attachRows, rows []byte) (data []byte, contentType string, err error) {
	if a.Format == formatCSV {
		data, err = csvFile(rows, a.EscapeFormulas == nil || *a.EscapeFormulas)
		return data, "text/csv; charset=utf-8", err
	}
	return rows, "application/x-ndjson", nil
}

// csvFile is rows, JSON objects, as CSV with a header line. The columns are
// the fields of all rows, in the order they first come up. It goes through
// the rows twice, since holding them decoded takes many times their size.
func csvFile(rows []byte, escape bool) ([]byte, error) {
	each := func(f func(name string, value json.RawMessage) error, after func() error) error {
		n := 0
		for line := range bytes.Lines(rows) {
			n++
			if err := object(line, f); err != nil {
				return fmt.Errorf("row %d: attachRows with format csv: %w", n, err)
			}
			if err := after(); err != nil {
				return err
			}
		}
		return nil
	}
	var cols []string
	index := map[string]int{}
	err := each(func(name string, _ json.RawMessage) error {
		if _, ok := index[name]; !ok {
			if len(cols) == maxColumns {
				return fmt.Errorf("the rows have more than %d different fields", maxColumns)
			}
			index[name] = len(cols)
			cols = append(cols, name)
		}
		return nil
	}, func() error { return nil })
	if err != nil || len(cols) == 0 {
		return nil, err
	}
	var b bytes.Buffer
	w := csv.NewWriter(&b)
	// write writes a record, with escape one of cells as safeCell has them.
	write := func(rec []string) error {
		switch {
		case len(rec) == 1 && rec[0] == "":
			// encoding/csv writes an empty line, which readers skip.
			w.Flush()
			b.WriteString("\"\"\n")
		case escape:
			for i, c := range rec {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteString(c)
			}
			b.WriteByte('\n')
		default:
			if err := w.Write(rec); err != nil {
				return err
			}
		}
		// Many different fields make many empty cells.
		if b.Len() > maxAttachment {
			return errAttachment
		}
		return nil
	}
	rec := make([]string, len(cols))
	for i, c := range cols {
		if rec[i] = c; escape {
			rec[i] = quoteCell(noFormula(c))
		}
	}
	if err := write(rec); err != nil {
		return nil, err
	}
	clear(rec)
	err = each(func(name string, v json.RawMessage) error {
		s, err := cell(v)
		if escape {
			s = safeCell(v[0], s)
		}
		rec[index[name]] = s
		return err
	}, func() error {
		defer clear(rec)
		return write(rec)
	})
	if err != nil {
		return nil, err
	}
	w.Flush()
	if b.Len() > maxAttachment {
		return nil, errAttachment
	}
	return b.Bytes(), w.Error()
}

// safeCell is s, a JSON value that begins with kind as cell has it, as the
// file has it so that no spreadsheet runs a part of it as a formula. Numbers
// are no formulas, and -5 with a mark before it is no number.
func safeCell(kind byte, s string) string {
	switch kind {
	case '"':
		return quoteCell(noFormula(s))
	case '{', '[':
		return quoteCell(noFormulaJSON(s))
	}
	return s
}

func quoteCell(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// formulaStart are the characters that begin a formula, the last four in
// their full-width forms.
const formulaStart = "=+-@\uff1d\uff0b\uff0d\uff20"

func startsFormula(s string) bool {
	r, _ := utf8.DecodeRuneInString(s)
	return s != "" && strings.ContainsRune(formulaStart, r)
}

// noFormula is s with a ' before what a spreadsheet could take for a
// formula: at its start, and after each separator in it, since a program that
// splits lines at another character than the comma makes a cell begin there.
func noFormula(s string) string {
	var b strings.Builder
	if startsFormula(s) || s != "" && strings.IndexByte("\t\r\n", s[0]) >= 0 {
		b.WriteByte('\'')
	}
	for i := range len(s) {
		b.WriteByte(s[i])
		// Quotes there may be taken for those around a cell.
		if strings.IndexByte(";,\t\r\n", s[i]) >= 0 && startsFormula(strings.TrimLeft(s[i+1:], `"`)) {
			b.WriteByte('\'')
		}
	}
	return b.String()
}

// noFormulaJSON is s, compact JSON, with such characters after a separator
// inside its strings written as \u escapes, which leaves the value the same.
// Tabs and line ends are escaped in it already.
func noFormulaJSON(s string) string {
	var b strings.Builder
	inString := false
	for i := 0; i < len(s); i++ {
		b.WriteByte(s[i])
		switch s[i] {
		case '"':
			inString = !inString
		case '\\':
			i++
			b.WriteByte(s[i])
		case ';', ',':
			if inString && startsFormula(s[i+1:]) {
				r, size := utf8.DecodeRuneInString(s[i+1:])
				fmt.Fprintf(&b, `\u%04x`, r)
				i += size
			}
		}
	}
	return b.String()
}

// object calls f for each field of a JSON object, in their order, its value
// as JSON.
func object(line []byte, f func(name string, value json.RawMessage) error) error {
	notObject := errors.New("it is not a JSON object")
	if !json.Valid(line) {
		return notObject
	}
	dec := json.NewDecoder(bytes.NewReader(line))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return notObject
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return notObject
		}
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return notObject
		}
		if err := f(tok.(string), v); err != nil {
			return err
		}
	}
	return nil
}

// cell is a value as the json-csv rill writes it: a string as it is, null as
// empty, a number or boolean as written, an object or array as compact JSON.
func cell(v json.RawMessage) (string, error) {
	switch v[0] {
	case '"':
		var s string
		err := json.Unmarshal(v, &s)
		return s, err
	case 'n':
		return "", nil
	case '{', '[':
		var b bytes.Buffer
		err := json.Compact(&b, v)
		return b.String(), err
	}
	return string(v), nil
}
