package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"unicode/utf8"

	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/rowtemplate"
)

// lines calls f for each line of r that is not blank, without its line end,
// with its number. A line over maxRow is an error, found before the rest of
// it is read. f may keep the line. Before each read that may block, and at
// the end, it calls flush, so that rows are passed on while the input
// pauses.
func lines(ctx context.Context, r io.Reader, flush func() error, f func(n int, line []byte) error) error {
	br := bufio.NewReaderSize(&input{ctx: ctx, r: r}, 64<<10)
	for n := 1; ; n++ {
		var line []byte
		for {
			if br.Buffered() == 0 {
				if err := flush(); err != nil {
					return err
				}
			}
			part, err := br.ReadSlice('\n')
			if len(line)+len(bytes.TrimSuffix(part, []byte{'\n'})) > maxRow {
				return fmt.Errorf("line %d: the row is more than %d MiB", n, maxRow>>20)
			}
			line = append(line, part...)
			if err == nil {
				break
			}
			if err == io.EOF {
				if len(bytes.TrimSpace(line)) > 0 {
					if err := f(n, line); err != nil {
						return err
					}
				}
				return flush()
			}
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			if !errors.Is(err, bufio.ErrBufferFull) {
				return fmt.Errorf("reading stdin: %w", err)
			}
		}
		if line = bytes.TrimSuffix(line, []byte{'\n'}); len(bytes.TrimSpace(line)) > 0 {
			if err := f(n, line); err != nil {
				return err
			}
		}
	}
}

// entry is an input row and what is to be done with it.
type entry struct {
	line int
	row  []byte // as it was read
	key  string // or channel
	// data is what set, publish and push send; a part of row, or a string.
	data any
	hash []any // fields and values in turn, with hashFields
	// open is the row for get up to where the value is added: a JSON object
	// without its end, with a comma if it has fields.
	open []byte
	held int // bytes of what is not a part of row
}

func (e *entry) size() int { return len(e.row) + e.held }

// entry reads a row. Its errors name the line and quote nothing of the row.
func (c *config) entry(n int, line []byte) (*entry, error) {
	e := &entry{line: n, row: line}
	if err := c.fill(e); err != nil {
		return nil, fmt.Errorf("line %d: %w", n, err)
	}
	return e, nil
}

var errHalf = errors.New(`has a \u escape that is half a character`)

func (c *config) fill(e *entry) error {
	if !utf8.Valid(e.row) {
		return errors.New("the row is not valid UTF-8")
	}
	if c.HashFields && loneSurrogate(e.row) {
		return fmt.Errorf("the row %w", errHalf)
	}
	// Only the fields that are used are decoded: a decoded row can take many
	// times its size.
	reads := map[string]bool{}
	for _, root := range c.target.Roots() {
		reads[root] = true
	}
	fields := map[string]any{}
	var data json.RawMessage
	hasInto, empty := false, true
	err := object(e.row, func(name string, v json.RawMessage) error {
		empty = false
		hasInto = hasInto || name == c.Into
		if reads[name] {
			if len(v) > maxField {
				return fmt.Errorf("the field %s, which %s reads, is more than %d MiB", quoteKey(name), c.targetName(), maxField>>20)
			}
			if loneSurrogate(v) {
				return fmt.Errorf("the field %s %w", quoteKey(name), errHalf)
			}
			var err error
			if fields[name], err = rowtemplate.ParseRow(v); err != nil {
				return errNotObject
			}
		}
		if c.ValueField != "" && name == c.ValueField {
			data = bytes.Clone(v)
		}
		if c.HashFields {
			if len(e.hash) == 2*maxFields {
				return fmt.Errorf("the row has more than %d fields", maxFields)
			}
			s, err := plain(v)
			if err != nil {
				return err
			}
			e.hash = append(e.hash, name, s)
			e.held += len(name) + len(s)
		}
		return nil
	})
	if err != nil {
		return err
	}
	e.key, err = c.target.RenderMax(fields, nil, maxKey)
	switch {
	case errors.Is(err, rowtemplate.ErrTooLong):
		return fmt.Errorf("the %s is more than %d KiB", c.targetName(), maxKey>>10)
	case err != nil:
		return fmt.Errorf("%s: %w", c.targetName(), err)
	case e.key == "":
		return fmt.Errorf("the %s is empty", c.targetName())
	}
	e.held += len(e.key)
	switch {
	case c.Mode == modeGet:
		e.open, err = c.openRow(e, hasInto, empty)
		return err
	case c.Mode == modeDelete:
	case c.HashFields:
		if len(e.hash) == 0 {
			return errors.New("the row has no fields, and Redis has no empty hashes")
		}
	case c.ValueField == "":
		e.data = bytes.TrimSpace(e.row)
	case data == nil:
		return fmt.Errorf("the row has no field %s (valueField)", quoteKey(c.ValueField))
	case string(data) == "null":
		return fmt.Errorf("the field %s (valueField) is null, which Redis cannot hold", quoteKey(c.ValueField))
	case loneSurrogate(data):
		return fmt.Errorf("the field %s (valueField) %w", quoteKey(c.ValueField), errHalf)
	default:
		s, err := plain(data)
		if err != nil {
			return err
		}
		e.data = s
		e.held += len(s)
	}
	return nil
}

// openRow is e's row without its end. A field that has the name of into is
// left out.
func (c *config) openRow(e *entry, hasInto, empty bool) ([]byte, error) {
	if !hasInto {
		open := bytes.TrimSuffix(bytes.TrimSpace(e.row), []byte{'}'})
		if empty {
			return []byte{'{'}, nil
		}
		// The rest of the row is not used any more, so its end can be.
		return append(open, ','), nil
	}
	var b bytes.Buffer
	b.WriteByte('{')
	err := object(e.row, func(name string, v json.RawMessage) error {
		if name == c.Into {
			return nil
		}
		k, err := rill.Marshal(name)
		if err != nil {
			return err
		}
		b.Write(k)
		b.WriteByte(':')
		b.Write(v)
		b.WriteByte(',')
		return nil
	})
	e.held += b.Len()
	return b.Bytes(), err
}

var errNotObject = errors.New("the row is not a JSON object")

// object calls f for each field of a JSON object, in their order, its value
// as JSON.
func object(line []byte, f func(name string, value json.RawMessage) error) error {
	if !json.Valid(line) {
		return errNotObject
	}
	dec := json.NewDecoder(bytes.NewReader(line))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return errNotObject
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return errNotObject
		}
		name, ok := tok.(string)
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil || !ok {
			return errNotObject
		}
		if err := f(name, v); err != nil {
			return err
		}
	}
	return nil
}

// plain is a field's value as Redis holds it: a string's text, nothing for
// null, and the JSON of anything else.
func plain(v json.RawMessage) (string, error) {
	switch v[0] {
	case 'n':
		return "", nil
	case '"':
		var s string
		if err := json.Unmarshal(v, &s); err != nil {
			return "", errNotObject
		}
		return s, nil
	}
	var b bytes.Buffer
	if err := json.Compact(&b, v); err != nil {
		return "", errNotObject
	}
	return b.String(), nil
}

// loneSurrogate tells whether the strings in the JSON raw have an escape
// such as \ud800 without its other half, which Go would read as U+FFFD: two
// different keys could become one.
func loneSurrogate(raw []byte) bool {
	unit := func(at int) (uint64, bool) { // the escape at raw[at:]
		if at+6 > len(raw) || raw[at] != '\\' || raw[at+1] != 'u' {
			return 0, false
		}
		n, err := strconv.ParseUint(string(raw[at+2:at+6]), 16, 16)
		return n, err == nil
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		n, ok := unit(i)
		switch {
		case !ok:
			i++ // the character after the backslash
		case n >= 0xdc00 && n <= 0xdfff:
			return true
		case n >= 0xd800 && n <= 0xdbff:
			if low, ok := unit(i + 6); !ok || low < 0xdc00 || low > 0xdfff {
				return true
			}
			i += 11
		default:
			i += 5
		}
	}
	return false
}
