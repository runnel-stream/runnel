package params

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
)

// Paths is a set of sensitive locations in a JSON document. A location is
// a list of tokens; the token "*" matches every array element. The empty
// location means the whole document.
//
// A schema may also name a property "*"; its location holds the token
// "*" as well. In a document, "*" matches every member of an object and
// every element of an array (RedactPaths), so it covers both, masking
// more than a property "*" alone.
type Paths [][]string

const (
	// MaxSensitivePaths is how many locations SensitivePaths and
	// PathsFromPointers give; past it, the whole document is sensitive.
	MaxSensitivePaths = 64
	// MaxSensitivePathBytes bounds one location's pointer text (Pointers);
	// past it, the whole document is sensitive.
	MaxSensitivePathBytes = 1024
)

// wildcard is the token that matches every array element and, in a
// document, every object member (see Paths).
const wildcard = "*"

// SensitivePaths is the locations of the values the schema marks with
// "x-sensitive": true (the JSON literal true only; spec section 2 and its
// Amendment 1). A marker is located through properties (the token is the
// property's name), items (the token "*") and oneOf members (the location
// of the schema holding the oneOf; what each member marks, together). The
// one place a marker has no location is at or below a schema-valued
// additionalProperties: it marks the location of the schema that holds
// that additionalProperties, whole (at the root, the whole document). A
// marker-looking key in an annotation or instance data (default,
// examples, an x- keyword) is not a marker.
//
// An empty, null or malformed schema gives nil. A schema CheckSchema
// refuses (outside the subset or over a limit) gives Paths{{}}: it fails
// closed. CheckSchema bounds the schema, so the walk needs no bounds of its
// own. The result is deduplicated, a location at or below another is
// dropped, and it is sorted; over MaxSensitivePaths locations or a pointer
// over MaxSensitivePathBytes, it is Paths{{}}.
func SensitivePaths(schema []byte) Paths {
	if len(bytes.TrimSpace(schema)) == 0 || !json.Valid(schema) {
		return nil
	}
	if CheckSchema(schema) != nil {
		return Paths{{}}
	}
	doc, err := decode(schema)
	if err != nil {
		return nil
	}
	var out Paths
	locateMarkers(doc, nil, &out)
	return normalize(out)
}

// locateMarkers adds to out the location of every marker in the schema v,
// which applies at loc.
func locateMarkers(v any, loc []string, out *Paths) {
	s, ok := v.(map[string]any)
	if !ok {
		return
	}
	if s["x-sensitive"] == true {
		*out = append(*out, slices.Clone(loc))
	}
	if props, ok := s["properties"].(map[string]any); ok {
		for _, k := range slices.Sorted(maps.Keys(props)) {
			locateMarkers(props[k], append(slices.Clip(loc), k), out)
		}
	}
	if items, ok := s["items"]; ok {
		locateMarkers(items, append(slices.Clip(loc), wildcard), out)
	}
	if members, ok := s["oneOf"].([]any); ok {
		for _, m := range members {
			locateMarkers(m, loc, out)
		}
	}
	if ap, ok := s["additionalProperties"]; ok && holdsMarker(ap) {
		*out = append(*out, slices.Clone(loc))
	}
}

// holdsMarker reports whether the schema v, or a schema below it, holds a
// marker.
func holdsMarker(v any) bool {
	s, ok := v.(map[string]any)
	if !ok {
		return false
	}
	if s["x-sensitive"] == true || holdsMarker(s["items"]) || holdsMarker(s["additionalProperties"]) {
		return true
	}
	if props, ok := s["properties"].(map[string]any); ok {
		for _, p := range props {
			if holdsMarker(p) {
				return true
			}
		}
	}
	if members, ok := s["oneOf"].([]any); ok {
		for _, m := range members {
			if holdsMarker(m) {
				return true
			}
		}
	}
	return false
}

// normalize is p deduplicated, without the locations at or below another,
// sorted; Paths{{}} when it holds the whole document or is over a cap, and
// nil when empty.
func normalize(p Paths) Paths {
	if len(p) == 0 {
		return nil
	}
	p = slices.Clone(p)
	// Sorted, a location comes right after the ones it is below or equal
	// to; each is kept unless the last kept one is a prefix of it.
	slices.SortFunc(p, slices.Compare)
	var out Paths
	for _, loc := range p {
		if n := len(out); n > 0 && isPrefix(out[n-1], loc) {
			continue
		}
		out = append(out, loc)
	}
	if len(out[0]) == 0 || len(out) > MaxSensitivePaths {
		return Paths{{}}
	}
	for _, loc := range out {
		if len(pointer(loc)) > MaxSensitivePathBytes {
			return Paths{{}}
		}
	}
	return out
}

// isPrefix reports whether a is a prefix of b, or equal to it.
func isPrefix(a, b []string) bool {
	return len(a) <= len(b) && slices.Equal(a, b[:len(a)])
}

// Pointers is p as JSON pointers (RFC 6901), "" for the whole document;
// the token "*" is written as "*" (see Paths: it stands for the key "*"
// as well, so no escape is needed for it). For ResolvedNode.
func (p Paths) Pointers() []string {
	if p == nil {
		return nil
	}
	out := make([]string, len(p))
	for i, loc := range p {
		out[i] = pointer(loc)
	}
	return out
}

// PathsFromPointers is the inverse of Pointers, normalized as
// SensitivePaths' result is. A token "~2" reads as "*" (the key "*" that
// the token "*" stands for). A malformed pointer (not empty and not
// starting with "/", a "~" not followed by 0 or 1, or a "~2" that is not
// a whole token) yields Paths{{}}.
func PathsFromPointers(s []string) Paths {
	if len(s) == 0 {
		return nil
	}
	p := make(Paths, 0, len(s))
	for _, ptr := range s {
		if ptr == "" {
			return Paths{{}}
		}
		rest, ok := strings.CutPrefix(ptr, "/")
		if !ok {
			return Paths{{}}
		}
		toks := strings.Split(rest, "/")
		for i, tok := range toks {
			tok, ok := unescapeToken(tok)
			if !ok {
				return Paths{{}}
			}
			toks[i] = tok
		}
		p = append(p, toks)
	}
	return normalize(p)
}

// unescapeToken is the pointer token t unescaped, and whether it is well
// formed.
func unescapeToken(t string) (string, bool) {
	if !strings.Contains(t, "~") {
		return t, true
	}
	var b strings.Builder
	for i := 0; i < len(t); i++ {
		if t[i] != '~' {
			b.WriteByte(t[i])
			continue
		}
		if i+1 == len(t) {
			return "", false
		}
		i++
		switch t[i] {
		case '0':
			b.WriteByte('~')
		case '1':
			b.WriteByte('/')
		case '2':
			if len(t) != 2 {
				return "", false
			}
			b.WriteByte('*')
		default:
			return "", false
		}
	}
	return b.String(), true
}

// TopLevel is the first tokens of p's locations: for params, the names of
// the top-level params holding a sensitive value. Nil when p is whole or
// empty.
func (p Paths) TopLevel() map[string]bool {
	if len(p) == 0 || p.Whole() {
		return nil
	}
	out := make(map[string]bool, len(p))
	for _, loc := range p {
		out[loc[0]] = true
	}
	return out
}

// Whole reports whether p holds the whole document.
func (p Paths) Whole() bool {
	return slices.ContainsFunc(p, func(loc []string) bool { return len(loc) == 0 })
}

// RedactPaths replaces every value at a path with Masked; keep, when not
// nil, is asked for each value's raw JSON and a true answer leaves it as
// written. Untouched values keep their bytes (numbers as written, key
// order as written). Whole: the result is the JSON string "***" (unless
// keep keeps the document). An empty doc, or one with no value at a path,
// is returned as it is; a doc that is not one JSON value is an error.
//
// A document need not have the schema's shape (a run's params or config
// that failed validation is stored too), and one that does not must not
// leak, so a path is matched failing closed (see valueSpans): in an
// object the token "*" matches every member; in an array every token
// matches every element; and a scalar met where the path has tokens left
// is a value at the path itself. A document of the schema's shape is
// masked as the paths say, no more.
func RedactPaths(doc json.RawMessage, p Paths, keep func(raw json.RawMessage) bool) (json.RawMessage, error) {
	if len(bytes.TrimSpace(doc)) == 0 {
		return doc, nil
	}
	spans, err := valueSpans(doc, p)
	if err != nil {
		return nil, err
	}
	masked, _ := json.Marshal(Masked)
	var out []byte
	last := 0
	for _, sp := range spans {
		if keep != nil && keep(doc[sp.start:sp.end]) {
			continue
		}
		out = append(out, doc[last:sp.start]...)
		out = append(out, masked...)
		last = sp.end
	}
	if out == nil {
		return doc, nil
	}
	if p.Whole() {
		return masked, nil
	}
	return append(out, doc[last:]...), nil
}

// ValuesAt is the raw JSON of every value at a path, in document order,
// matched failing closed as RedactPaths matches (a document that does not
// have the schema's shape must not leak): in an object "*" matches every
// member, in an array every token matches every element, and a scalar met
// where the path has tokens left is returned itself. Nil for a doc that is
// not one JSON value.
func ValuesAt(doc json.RawMessage, p Paths) []json.RawMessage {
	spans, err := valueSpans(doc, p)
	if err != nil {
		return nil
	}
	var out []json.RawMessage
	for _, sp := range spans {
		out = append(out, slices.Clone(doc[sp.start:sp.end]))
	}
	return out
}

// span is the bytes [start, end) of one value in a document.
type span struct{ start, end int }

// valueSpans is the spans of the values at p's locations in doc, in
// document order; none overlap, as a value at a location is not looked
// into. Matching fails closed (see RedactPaths): in an object a token
// matches the member of its name, and "*" every member; in an array every
// token matches every element; a scalar where a location has tokens left
// is at that location. An error when doc is not one JSON value.
func valueSpans(doc []byte, p Paths) ([]span, error) {
	if !json.Valid(doc) {
		return nil, errors.New("not a JSON value")
	}
	if len(p) == 0 {
		return nil, nil
	}
	start := len(doc) - len(bytes.TrimLeft(doc, " \t\r\n"))
	end := len(bytes.TrimRight(doc, " \t\r\n"))
	var out []span
	err := spansIn(doc[start:end], start, p, &out)
	return out, err
}

// spansIn adds to out the spans of the values at locs in the JSON value
// raw, which starts at offset base of the document: raw itself when a
// location is empty or raw is a scalar, else those below it.
func spansIn(raw []byte, base int, locs Paths, out *[]span) error {
	if len(locs) == 0 {
		return nil
	}
	if raw[0] != '{' && raw[0] != '[' || slices.ContainsFunc(locs, func(loc []string) bool { return len(loc) == 0 }) {
		*out = append(*out, span{base, base + len(raw)})
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if _, err := dec.Token(); err != nil {
		return err
	}
	for dec.More() {
		var next Paths
		if raw[0] == '{' {
			kt, err := dec.Token()
			if err != nil {
				return err
			}
			k, _ := kt.(string)
			next = below(locs, func(t string) bool { return t == k || t == wildcard })
		} else {
			next = below(locs, func(string) bool { return true })
		}
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return err
		}
		end := int(dec.InputOffset())
		if err := spansIn(v, base+end-len(v), next, out); err != nil {
			return err
		}
	}
	return nil
}

// below is the rest of each location in locs whose first token match
// accepts.
func below(locs Paths, match func(string) bool) Paths {
	var out Paths
	for _, loc := range locs {
		if match(loc[0]) {
			out = append(out, loc[1:])
		}
	}
	return out
}
