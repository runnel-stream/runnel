package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"unicode/utf8"
)

func (j *job) query(ctx context.Context) error {
	// The input's rows are not used, but its end is: this node may follow the
	// one that writes what it reads.
	if _, err := io.Copy(io.Discard, j.stdin); err != nil {
		return fmt.Errorf("reading stdin: %w", err)
	}
	c := j.cfg
	q := url.Values{}
	if c.Database != "" {
		q.Set("database", c.Database)
	}
	for k, v := range c.settings {
		q.Set(k, v)
	}
	for k, v := range c.params {
		q.Set("param_"+k, v)
	}
	// An error in the middle of the rows is to be a text, which no row can be
	// taken for. From 23.9 to 25.10 the server writes it as a row by default.
	q.Set(writesException, "0")
	err := j.client.send(ctx, q, []byte(c.statement), j.result)
	var r *refused
	if errors.As(err, &r) && (r.code == codeUnknownSetting || r.code == codeReadonly || r.code == codeConstraint) && strings.Contains(r.serverError.text, writesException) {
		// Before 23.9 there is no such setting, and a user with readonly = 1
		// may change none. An error that is a row is found below.
		q.Del(writesException)
		err = j.client.send(ctx, q, []byte(c.statement), j.result)
	}
	if err != nil {
		return err
	}
	if err := j.w.Flush(); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	j.log("read %d rows", j.rows)
	return nil
}

// streamError is an error in the middle of the rows.
type streamError struct {
	cfg  *config
	e    *serverError
	rows int64
	id   string
	note string
}

func (s *streamError) Error() string {
	// Only the code: the text may begin with the start of a row.
	bare := &serverError{code: s.e.code, name: s.e.name}
	return fmt.Sprintf("the query failed after %d rows: %s%s", s.rows, s.cfg.describe(bare, s.id), s.note)
}

// result writes the rows of an answer. The status was 200 before the server
// had them all, so an error comes as part of the body, in one of these forms:
//
//   - the message as a text, right after a row or in the middle of one, and a
//     proper end of the body (before 24.11);
//   - the same with a line __exception__ before it, and since 25.11 a tag, and
//     a body that is cut off;
//   - a last row {"exception": "Code: ..."}, with writesException.
//
// So each line must be a whole JSON object with a line end, and the last must
// not be the third form.
func (j *job) result(body io.Reader) error {
	br := bufio.NewReaderSize(body, 64<<10)
	var line, held []byte // held may be an error, if no row comes after it
	for {
		var err error
		line, err = readLine(br, line[:0], maxResultRow)
		if errors.Is(err, errTooLong) {
			return fmt.Errorf("a row of the result is more than %d MiB", maxResultRow>>20)
		}
		row := bytes.TrimSpace(line)
		if len(row) == 0 {
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			continue
		}
		if err != nil || row[0] != '{' || !json.Valid(row) {
			return j.notRow(row, br, err)
		}
		if !utf8.Valid(row) {
			return fmt.Errorf("row %d of the result has a text that is not UTF-8: use base64Encode or hex on the column, or set output_format_json_validate_utf8 to true in settings, which replaces such bytes", j.rows+1)
		}
		if held != nil {
			if err := j.write(held); err != nil {
				return err
			}
			held = nil
		}
		if j.rows == 0 {
			if name, ok := repeated(row); ok {
				return fmt.Errorf("the result has two columns named %q: name one with AS", name)
			}
		}
		if _, ok := isException(row); ok {
			held = bytes.Clone(line)
			continue
		}
		if err := j.write(line); err != nil {
			return err
		}
	}
	if held != nil {
		text, _ := isException(bytes.TrimSpace(held))
		return &streamError{cfg: j.cfg, e: parseError("", text), rows: j.rows, note: "; if this is a row of yours, give its column exception another name with AS"}
	}
	return nil
}

func (j *job) write(line []byte) error {
	if _, err := j.w.Write(line); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	j.rows++
	return nil
}

// notRow is the error for a line of a result that is no row: start is it, br
// has what comes after, and err is that of reading the line.
func (j *job) notRow(start []byte, br *bufio.Reader, err error) error {
	// The end of a long line is where the error is.
	text := bytes.Clone(start[max(0, len(start)-maxErrorBody):])
	if err == nil {
		var rest []byte
		rest, err = io.ReadAll(io.LimitReader(br, maxErrorBody))
		text = append(append(text, '\n'), rest...)
	}
	s := string(text)
	if _, after, ok := strings.Cut(s, "__exception__"); ok {
		s = after
	}
	if e := parseError("", s); e.code != 0 {
		return &streamError{cfg: j.cfg, e: e, rows: j.rows}
	}
	switch {
	case strings.Contains(string(text), "__exception__"):
		return &streamError{cfg: j.cfg, e: &serverError{}, rows: j.rows}
	case err != nil && err != io.EOF:
		return err
	case start[0] == '{':
		return fmt.Errorf("the result ended in the middle of row %d", j.rows+1)
	}
	return fmt.Errorf("the answer is not the rows of a query: is %s the HTTP port of a ClickHouse server?", j.cfg.addr())
}

var errTooLong = errors.New("the line is too long")

// readLine appends a line of br to line, its line end included. err is that
// of the read which ended the line early; io.EOF with a line is one without a
// line end.
func readLine(br *bufio.Reader, line []byte, limit int) ([]byte, error) {
	for {
		part, err := br.ReadSlice('\n')
		if len(line)+len(bytes.TrimSuffix(part, []byte{'\n'})) > limit {
			return line, errTooLong
		}
		line = append(line, part...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, err
		}
	}
}

// repeated is a name that the JSON object row has twice: a reader would keep
// only one of the values.
func repeated(row []byte) (string, bool) {
	dec := json.NewDecoder(bytes.NewReader(row))
	_, _ = dec.Token() // {
	seen := map[string]bool{}
	for dec.More() {
		t, err := dec.Token()
		name, ok := t.(string)
		if err != nil || !ok {
			return "", false
		}
		if seen[name] {
			return name, true
		}
		seen[name] = true
		var v json.RawMessage
		if dec.Decode(&v) != nil {
			return "", false
		}
	}
	return "", false
}
