package main

import (
	"bytes"
	"encoding/json"
	"strconv"
)

// The functions here read values out of a page's body without decoding it: a
// server chooses the body, and decoded, one of many small values takes many
// times its size in memory. They take valid JSON only (json.Valid).

// find follows path through objects (by key) and arrays (by index) of b, as
// the dot paths of the other rills do; ok is false when a step does not exist.
// Of a key given twice the last one counts, as in encoding/json.
func find(b []byte, path []string) (v []byte, ok bool) {
	v = bytes.TrimSpace(b)
	for _, step := range path {
		if v, ok = child(v, step); !ok {
			return nil, false
		}
	}
	return v, true
}

func child(v []byte, step string) (found []byte, ok bool) {
	object := v[0] == '{'
	index := -1
	if !object {
		var err error
		if index, err = strconv.Atoi(step); err != nil || index < 0 || v[0] != '[' {
			return nil, false
		}
	}
	members(v, func(n int, key, value []byte) bool {
		if object && sameKey(key, step) || !object && n == index {
			found, ok = value, true
			return object // an object may have the key again
		}
		return true
	})
	return found, ok
}

// count is the number of items of the array v.
func count(v []byte) int {
	n := 0
	members(v, func(int, []byte, []byte) bool { n++; return true })
	return n
}

// sameKey reports whether key, a JSON string, is s.
func sameKey(key []byte, s string) bool {
	if bytes.IndexByte(key, '\\') < 0 {
		return string(key[1:len(key)-1]) == s
	}
	var k string
	return json.Unmarshal(key, &k) == nil && k == s
}

// members calls f for each member of the object, or item of the array, v,
// until f returns false. key is nil for an array.
func members(v []byte, f func(n int, key, value []byte) bool) {
	object := v[0] == '{'
	i := space(v, 1)
	if v[i] == '}' || v[i] == ']' {
		return
	}
	for n := 0; ; n++ {
		var key []byte
		if object {
			end := valueEnd(v, i)
			key = v[i:end]
			i = space(v, space(v, end)+1) // after the colon
		}
		end := valueEnd(v, i)
		if !f(n, key, v[i:end]) {
			return
		}
		if i = space(v, end); v[i] != ',' {
			return
		}
		i = space(v, i+1)
	}
}

// space is the index of the first byte of b from i on that is not a blank.
func space(b []byte, i int) int {
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\n' || b[i] == '\r') {
		i++
	}
	return i
}

// valueEnd is the index after the value that starts at b[i].
func valueEnd(b []byte, i int) int {
	depth := 0
	for i < len(b) {
		switch b[i] {
		case '"':
			for i++; b[i] != '"'; i++ {
				if b[i] == '\\' {
					i++
				}
			}
			i++
		case '{', '[':
			depth++
			i++
			continue
		case '}', ']':
			depth--
			i++
		case ' ', '\t', '\n', '\r', ',', ':':
			i++
			continue // only inside an object or array
		default: // a number, true, false or null
			for i < len(b) && bytes.IndexByte([]byte(" \t\r\n,]}"), b[i]) < 0 {
				i++
			}
		}
		if depth == 0 {
			return i
		}
	}
	return i
}
