package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"slices"
	"strconv"
)

// The functions here go through JSON that json.Valid has accepted without
// decoding it: decoded values take many times the memory of their text, and
// both rows and pages of hits are large.

// member is a field of an object: its name as written, quotes included, and
// where it is in the text it was found in.
type member struct {
	name                 []byte
	value                []byte
	start, valueAt, stop int // the name's start, the value's start and end
}

// is reports whether the member's name is name.
func (m *member) is(name string) bool {
	// Escapes make a character of a name at most 6 long: a longer one is
	// another, and is not decoded to see that.
	if len(m.name) > 6*len(name)+2 {
		return false
	}
	if bytes.IndexByte(m.name, '\\') < 0 {
		return string(m.name[1:len(m.name)-1]) == name
	}
	var s string
	return json.Unmarshal(m.name, &s) == nil && s == name
}

// members calls f for each field of the object that begins at b[at].
func members(b []byte, at int, f func(m *member) error) error {
	at = space(b, at)
	if at >= len(b) || b[at] != '{' {
		return errNotObject
	}
	var m member
	for at = space(b, at+1); b[at] != '}'; {
		m.start = at
		at = valueEnd(b, at)
		m.name = b[m.start:at]
		m.valueAt = space(b, space(b, at)+1) // past the colon
		m.stop = valueEnd(b, m.valueAt)
		m.value = b[m.valueAt:m.stop]
		if err := f(&m); err != nil {
			return err
		}
		if at = space(b, m.stop); b[at] == ',' {
			at = space(b, at+1)
		}
	}
	return nil
}

var (
	errNotObject = errors.New("it is not a JSON object")
	errNotArray  = errors.New("it is not a JSON array")
)

// elements calls f for each value of the array b.
func elements(b []byte, f func(value []byte) error) error {
	if len(b) == 0 || b[0] != '[' {
		return errNotArray
	}
	for at := space(b, 1); b[at] != ']'; {
		end := valueEnd(b, at)
		if err := f(b[at:end]); err != nil {
			return err
		}
		if at = space(b, end); b[at] == ',' {
			at = space(b, at+1)
		}
	}
	return nil
}

// space is the first place from at on that is no white space.
func space(b []byte, at int) int {
	for at < len(b) && (b[at] == ' ' || b[at] == '\t' || b[at] == '\n' || b[at] == '\r') {
		at++
	}
	return at
}

// valueEnd is where the value that begins at b[at] ends.
func valueEnd(b []byte, at int) int {
	switch b[at] {
	case '"':
		for at++; b[at] != '"'; at++ {
			if b[at] == '\\' {
				at++
			}
		}
		return at + 1
	case '{', '[':
		for depth := 0; ; at++ {
			switch b[at] {
			case '"':
				at = valueEnd(b, at) - 1
			case '{', '[':
				depth++
			case '}', ']':
				if depth--; depth == 0 {
					return at + 1
				}
			}
		}
	}
	for at < len(b) && bytes.IndexByte([]byte(",]} \t\r\n"), b[at]) < 0 {
		at++
	}
	return at
}

// find is the field at path of the object row. cutFrom and cutTo are what to
// take out of row to remove the field, with one comma beside it.
func find(row []byte, path []string) (value []byte, cutFrom, cutTo int, err error) {
	at := 0
	for i, step := range path {
		var found member
		n, before := 0, -1 // before: the end of the field before the found one
		last, next := -1, -1
		err := members(row, at, func(m *member) error {
			if n > 0 && next < 0 {
				next = m.start
			}
			if m.is(step) {
				if n++; n == 1 {
					found, before = *m, last
				}
			}
			last = m.stop
			return nil
		})
		switch {
		case err != nil && i == 0:
			return nil, 0, 0, err
		case err != nil || n == 0:
			return nil, 0, 0, errors.New("the row does not have it")
		case n > 1:
			return nil, 0, 0, errors.New("the row has it more than once")
		}
		value, at = found.value, found.valueAt
		switch {
		case before >= 0:
			cutFrom, cutTo = before, found.stop
		case next >= 0:
			cutFrom, cutTo = found.start, next
		default:
			cutFrom, cutTo = found.start, found.stop
		}
	}
	return value, cutFrom, cutTo, nil
}

// repeatsField tells whether the object row has two fields of one name. It
// compares hashes, since a row can have millions of names.
func repeatsField(row []byte) bool {
	seed := maphash.MakeSeed()
	var hashes []uint64
	_ = members(row, 0, func(m *member) error {
		name := m.name[1 : len(m.name)-1]
		if bytes.IndexByte(name, '\\') >= 0 {
			var s string
			if json.Unmarshal(m.name, &s) == nil {
				name = []byte(s)
			}
		}
		hashes = append(hashes, maphash.Bytes(seed, name))
		return nil
	})
	slices.Sort(hashes)
	for i := 1; i < len(hashes); i++ {
		if hashes[i] == hashes[i-1] {
			return true
		}
	}
	return false
}

// keyText is value, a JSON value, as the text of an _id or a routing: a
// string's text, or a number as it is written.
func keyText(value []byte) (string, error) {
	switch c := value[0]; {
	case c == '"':
		if len(value) > 6*maxID+2 {
			return "", fmt.Errorf("it has more than %d bytes", maxID)
		}
		if loneSurrogate(value) {
			return "", errors.New("it has a \\u escape that is half a character")
		}
		var s string
		if err := json.Unmarshal(value, &s); err != nil {
			return "", errors.New("it cannot be read")
		}
		if s == "" {
			return "", errors.New("it is empty")
		}
		if len(s) > maxID {
			return "", fmt.Errorf("it has more than %d bytes", maxID)
		}
		return s, nil
	case c == '-' || c >= '0' && c <= '9':
		if len(value) > maxID {
			return "", fmt.Errorf("it has more than %d bytes", maxID)
		}
		return string(value), nil
	}
	return "", errors.New("it is not a string or a number")
}

// loneSurrogate tells whether the JSON string raw has an escape such as
// \ud800 without its other half, which Go would read as U+FFFD: two
// different _ids could become one.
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
