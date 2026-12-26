// Package rowtemplate fills {{dot.path}} placeholders from a row: in a text,
// in a URL (escaped) and in the string values of a JSON document. The http,
// slack, email and redis rills share it.
package rowtemplate

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"

	"runnel.stream/runnel/rills/internal/rill"
)

// Template is a string with {{dot.path}} placeholders filled from a row.
type Template struct {
	parts []part
}

type part struct {
	text string
	path []string // a placeholder when not nil
	raw  string   // the placeholder's path as written
}

// Escaper escapes a value put into a template; nil leaves it as it is.
type Escaper func(string) string

// Parse splits s into text and {{path}} placeholders.
func Parse(s string) (*Template, error) {
	t := &Template{}
	for {
		i := strings.Index(s, "{{")
		if i < 0 {
			if s != "" {
				t.parts = append(t.parts, part{text: s})
			}
			return t, nil
		}
		if i > 0 {
			t.parts = append(t.parts, part{text: s[:i]})
		}
		j := strings.Index(s[i:], "}}")
		if j < 0 {
			return nil, fmt.Errorf("%s: {{ without }}", quote(s))
		}
		raw := strings.TrimSpace(s[i+2 : i+j])
		if raw == "" {
			return nil, fmt.Errorf("%s: an empty {{}}", quote(s))
		}
		steps := strings.Split(raw, ".")
		for _, st := range steps {
			if st == "" {
				return nil, fmt.Errorf("%s: path %s has an empty step", quote(s), quote(raw))
			}
		}
		t.parts = append(t.parts, part{path: steps, raw: raw})
		s = s[i+j+2:]
	}
}

// quote is the start of s, quoted for an error: a template can be long.
func quote(s string) string {
	const most = 60 // characters
	n := 0
	for i := range s {
		if n == most {
			return strconv.Quote(s[:i]) + "…"
		}
		n++
	}
	return strconv.Quote(s)
}

// Fixed reports whether t has no placeholders.
func (t *Template) Fixed() bool {
	for _, p := range t.parts {
		if p.path != nil {
			return false
		}
	}
	return true
}

// Roots are the first steps of t's placeholders, in order: the top-level
// fields of the row it reads.
func (t *Template) Roots() []string {
	var out []string
	for _, p := range t.parts {
		if p.path != nil {
			out = append(out, p.path[0])
		}
	}
	return out
}

// Render fills t from row, each value escaped with esc unless it is nil.
func (t *Template) Render(row any, esc Escaper) (string, error) {
	return t.render(row, func(int) Escaper { return esc }, math.MaxInt)
}

// ErrTooLong is RenderMax's error for a text over its limit.
var ErrTooLong = errors.New("the text is too long")

// RenderMax is Render for a text of at most limit bytes. It gives up with
// ErrTooLong as soon as the text gets longer, so that a large value, or one
// put in many times, does not take memory for all of it.
func (t *Template) RenderMax(row any, esc Escaper, limit int) (string, error) {
	return t.render(row, func(int) Escaper { return esc }, limit)
}

// render fills t from row, escaping the value of part i with escAt(i).
func (t *Template) render(row any, escAt func(i int) Escaper, limit int) (string, error) {
	var b strings.Builder
	for i, p := range t.parts {
		if p.path == nil {
			if len(p.text) > limit-b.Len() {
				return "", ErrTooLong
			}
			b.WriteString(p.text)
			continue
		}
		v, ok := lookup(row, p.path)
		if !ok {
			return "", fmt.Errorf("{{%s}}: the row has no such field", p.raw)
		}
		s, err := valueText(v)
		if err != nil {
			return "", fmt.Errorf("{{%s}}: %v", p.raw, err)
		}
		if esc := escAt(i); esc != nil && len(s) <= limit-b.Len() {
			s = esc(s)
		}
		if len(s) > limit-b.Len() {
			return "", ErrTooLong
		}
		b.WriteString(s)
	}
	return b.String(), nil
}

// URL is a URL template: a value is path-escaped before the
// query and query-escaped after it.
type URL struct {
	t         *Template
	queryFrom int // index of the first part after '?'; len(parts) if none
}

// ParseURL is Parse for a URL.
func ParseURL(s string) (*URL, error) {
	t, err := Parse(s)
	if err != nil {
		return nil, err
	}
	u := &URL{t: t, queryFrom: len(t.parts)}
	for i, p := range t.parts {
		if p.path == nil && strings.Contains(p.text, "?") {
			u.queryFrom = i + 1
			break
		}
	}
	return u, nil
}

// Fixed reports whether u has no placeholders.
func (u *URL) Fixed() bool { return u.t.Fixed() }

// Render fills u from row.
func (u *URL) Render(row any) (string, error) {
	return u.t.render(row, func(i int) Escaper {
		if i >= u.queryFrom {
			return url.QueryEscape
		}
		return url.PathEscape
	}, math.MaxInt)
}

// valueText is a row's value as text: a string as it is, null as empty, a
// number or boolean as written, an object or array as compact JSON.
func valueText(v any) (string, error) {
	switch c := v.(type) {
	case nil:
		return "", nil
	case string:
		return c, nil
	case json.Number:
		return c.String(), nil
	case bool:
		return strconv.FormatBool(c), nil
	}
	b, err := rill.Marshal(v)
	return string(b), err
}

// lookup follows path through objects (by key) and arrays (by index).
func lookup(v any, path []string) (any, bool) {
	for _, step := range path {
		switch c := v.(type) {
		case map[string]any:
			var ok bool
			if v, ok = c[step]; !ok {
				return nil, false
			}
		case []any:
			i, err := strconv.Atoi(step)
			if err != nil || i < 0 || i >= len(c) {
				return nil, false
			}
			v = c[i]
		default:
			return nil, false
		}
	}
	return v, true
}

// ParseRow decodes a line as JSON, numbers kept as written.
func ParseRow(line []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, errors.New("not JSON, and the config's templates read fields of the row")
	}
	return v, nil
}

// JSON is a JSON document whose string values are templates.
type JSON struct {
	value any // decoded, strings replaced by leaf
	roots []string
}

// leaf is a string value of a JSON document.
type leaf struct {
	t   *Template
	esc Escaper
}

// ParseJSON compiles the string values of raw. escapeFor, unless it is nil,
// chooses how the values put into a string are escaped, from the object the
// string is a field of and its key there; strings in arrays are not escaped.
func ParseJSON(raw json.RawMessage, escapeFor func(object map[string]any, key string) Escaper) (*JSON, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	j := &JSON{}
	var err error
	j.value, err = replace(v, nil, "", func(v any, object map[string]any, key string) (any, error) {
		s, ok := v.(string)
		if !ok {
			return v, nil
		}
		t, err := Parse(s)
		if err != nil {
			return nil, err
		}
		j.roots = append(j.roots, t.Roots()...)
		l := leaf{t: t}
		if escapeFor != nil && object != nil {
			l.esc = escapeFor(object, key)
		}
		return l, nil
	})
	return j, err
}

// Fixed reports whether j has no placeholders.
func (j *JSON) Fixed() bool { return len(j.roots) == 0 }

// Roots are the top-level fields of the row j reads.
func (j *JSON) Roots() []string { return j.roots }

// Render fills j from row and encodes it.
func (j *JSON) Render(row any) ([]byte, error) {
	v, err := replace(j.value, nil, "", func(v any, _ map[string]any, _ string) (any, error) {
		if l, ok := v.(leaf); ok {
			return l.t.Render(row, l.esc)
		}
		return v, nil
	})
	if err != nil {
		return nil, err
	}
	return rill.Marshal(v)
}

// replace returns a copy of v with f applied to everything in it that is
// not an object or array. object and key are where v is, when it is an
// object's field.
func replace(v any, object map[string]any, key string, f func(v any, object map[string]any, key string) (any, error)) (any, error) {
	switch c := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(c))
		for k, e := range c {
			x, err := replace(e, c, k, f)
			if err != nil {
				return nil, err
			}
			out[k] = x
		}
		return out, nil
	case []any:
		out := make([]any, len(c))
		for i, e := range c {
			x, err := replace(e, nil, "", f)
			if err != nil {
				return nil, err
			}
			out[i] = x
		}
		return out, nil
	}
	return f(v, object, key)
}
