package main

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"runnel.stream/runnel/rills/internal/rill"
)

var jsonNull = json.RawMessage("null")

func itoa(i int) string { return strconv.Itoa(i) }

func isNull(raw json.RawMessage) bool { return len(raw) == 0 || string(raw) == "null" }

func jsonString(s string) json.RawMessage {
	b, _ := rill.Marshal(s) // a string always marshals
	return b
}

// jsonInt is an integer's text as a number, or as a string beyond ±2^53,
// where readers that keep numbers as doubles would change it.
func jsonInt(s string) json.RawMessage {
	if n, err := strconv.ParseInt(s, 10, 64); err == nil && n >= -1<<53 && n <= 1<<53 {
		return json.RawMessage(strconv.FormatInt(n, 10))
	}
	return jsonString(s)
}

// jsonNumber is a float's text as a number; NaN and infinities, which JSON
// has no number for, are strings.
func jsonNumber(s string) json.RawMessage {
	if json.Valid([]byte(s)) {
		return json.RawMessage(s)
	}
	return jsonString(s)
}

// jsonEmbedded is a json column's text on one line.
func jsonEmbedded(b []byte) json.RawMessage {
	var buf bytes.Buffer
	if err := json.Compact(&buf, b); err != nil {
		return jsonString(string(b))
	}
	return buf.Bytes()
}

// jsonTime is a timestamp's text, read by layout, as RFC 3339 in UTC.
// What time.Time cannot hold (infinity, BC, zero dates) stays as it is.
func jsonTime(s string, layouts ...string) json.RawMessage {
	for _, l := range layouts {
		if t, err := time.Parse(l, s); err == nil {
			return jsonString(t.UTC().Format(time.RFC3339Nano))
		}
	}
	return jsonString(s)
}

func jsonBase64(b []byte) json.RawMessage {
	return jsonString(base64.StdEncoding.EncodeToString(b))
}

// pgTypes knows PostgreSQL's built-in types, arrays among them.
var pgTypes = pgtype.NewMap()

// pgElement is the element type and delimiter of the array type oid.
func pgElement(oid uint32) (elem uint32, delim byte, ok bool) {
	t, found := pgTypes.TypeForOID(oid)
	if !found {
		return 0, 0, false
	}
	c, isArray := t.Codec.(*pgtype.ArrayCodec)
	if !isArray {
		return 0, 0, false
	}
	delim = ','
	if c.Delimiter != 0 {
		delim = c.Delimiter
	}
	if c.ElementType.OID == pgtype.BoxOID {
		delim = ';'
	}
	return c.ElementType.OID, delim, true
}

// pgJSON is a PostgreSQL value in text format (nil: NULL) as JSON.
func pgJSON(oid uint32, b []byte) (json.RawMessage, error) {
	if b == nil {
		return jsonNull, nil
	}
	s := string(b)
	switch oid {
	case pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID, pgtype.OIDOID:
		return jsonInt(s), nil
	case pgtype.Float4OID, pgtype.Float8OID:
		return jsonNumber(s), nil
	case pgtype.BoolOID:
		return json.RawMessage(strconv.FormatBool(s == "t")), nil
	case pgtype.JSONOID, pgtype.JSONBOID:
		return jsonEmbedded(b), nil
	case pgtype.TimestamptzOID:
		return jsonTime(s, "2006-01-02 15:04:05-07", "2006-01-02 15:04:05-07:00", "2006-01-02 15:04:05-07:00:00"), nil
	case pgtype.TimestampOID:
		return jsonTime(s, time.DateTime), nil
	case pgtype.ByteaOID:
		var raw []byte
		if err := pgTypes.Scan(oid, pgtype.TextFormatCode, b, &raw); err != nil {
			return nil, errors.New("a bytea value that cannot be read")
		}
		return jsonBase64(raw), nil
	}
	if elem, delim, ok := pgElement(oid); ok {
		p := &arrayParser{s: s, delim: delim, elem: elem}
		return p.parse()
	}
	return jsonString(s), nil
}

// arrayParser reads PostgreSQL's text form of an array:
// {1,NULL,"a \"b\""}, nested for more dimensions, with [2:4]= in front when
// an index does not start at 1 (which JSON cannot say; it is left out).
type arrayParser struct {
	s     string
	i     int
	delim byte
	elem  uint32
}

var errArray = errors.New("an array value that cannot be read")

func (p *arrayParser) parse() (json.RawMessage, error) {
	if strings.HasPrefix(p.s, "[") {
		p.i = strings.Index(p.s, "=") + 1
	}
	var out bytes.Buffer
	if err := p.array(&out); err != nil {
		return nil, err
	}
	if p.i != len(p.s) {
		return nil, errArray
	}
	return out.Bytes(), nil
}

func (p *arrayParser) array(out *bytes.Buffer) error {
	if p.i >= len(p.s) || p.s[p.i] != '{' {
		return errArray
	}
	p.i++
	out.WriteByte('[')
	if p.i < len(p.s) && p.s[p.i] == '}' {
		p.i++
		out.WriteByte(']')
		return nil
	}
	for {
		if err := p.element(out); err != nil {
			return err
		}
		if p.i >= len(p.s) {
			return errArray
		}
		c := p.s[p.i]
		p.i++
		switch c {
		case '}':
			out.WriteByte(']')
			return nil
		case p.delim:
			out.WriteByte(',')
		default:
			return errArray
		}
	}
}

func (p *arrayParser) element(out *bytes.Buffer) error {
	if p.i >= len(p.s) {
		return errArray
	}
	var text []byte
	switch p.s[p.i] {
	case '{':
		return p.array(out)
	case '"':
		text = []byte{} // "" is an empty string, not NULL
		for p.i++; ; p.i++ {
			if p.i >= len(p.s) {
				return errArray
			}
			if p.s[p.i] == '"' {
				p.i++
				break
			}
			if p.s[p.i] == '\\' {
				if p.i++; p.i >= len(p.s) {
					return errArray
				}
			}
			text = append(text, p.s[p.i])
		}
	default:
		start := p.i
		for p.i < len(p.s) && p.s[p.i] != p.delim && p.s[p.i] != '}' {
			p.i++
		}
		if t := p.s[start:p.i]; t != "NULL" {
			text = []byte(t)
		}
	}
	v, err := pgJSON(p.elem, text)
	if err != nil {
		return err
	}
	out.Write(v)
	return nil
}

// pgParam is a JSON value as the text of a PostgreSQL parameter of type
// oid, the reverse of pgJSON; nil is NULL. The server reads the text, so
// numbers keep every digit.
func pgParam(oid uint32, raw json.RawMessage) ([]byte, error) {
	if isNull(raw) {
		return nil, nil
	}
	if oid == pgtype.JSONOID || oid == pgtype.JSONBOID {
		return raw, nil
	}
	switch raw[0] {
	case '"':
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil, err
		}
		if oid == pgtype.ByteaOID {
			b, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return nil, errors.New("the value of a bytea must be base64")
			}
			return []byte(`\x` + hex.EncodeToString(b)), nil
		}
		return []byte(s), nil
	case '[':
		if elem, delim, ok := pgElement(oid); ok {
			return pgArray(elem, delim, raw)
		}
	default:
		switch oid {
		case pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID:
			// 5.0 and 1e3 are integers, which the server would refuse.
			if bytes.ContainsAny(raw, ".eE") {
				if f, err := strconv.ParseFloat(string(raw), 64); err == nil && f == math.Trunc(f) && math.Abs(f) <= 1<<53 {
					return strconv.AppendInt(nil, int64(f), 10), nil
				}
			}
		}
	}
	return raw, nil
}

// pgArray is a JSON array as PostgreSQL's text form of an array.
func pgArray(elem uint32, delim byte, raw json.RawMessage) ([]byte, error) {
	var vals []json.RawMessage
	if err := json.Unmarshal(raw, &vals); err != nil {
		return nil, err
	}
	out := []byte{'{'}
	for i, v := range vals {
		if i > 0 {
			out = append(out, delim)
		}
		if len(v) > 0 && v[0] == '[' && elem != pgtype.JSONOID && elem != pgtype.JSONBOID {
			b, err := pgArray(elem, delim, v)
			if err != nil {
				return nil, err
			}
			out = append(out, b...)
			continue
		}
		b, err := pgParam(elem, v)
		if err != nil {
			return nil, err
		}
		if b == nil {
			out = append(out, "NULL"...)
			continue
		}
		out = append(out, '"')
		for _, c := range b {
			if c == '"' || c == '\\' {
				out = append(out, '\\')
			}
			out = append(out, c)
		}
		out = append(out, '"')
	}
	return append(out, '}'), nil
}

// mysqlBinary reports whether columns of the driver's type name hold bytes
// and not text.
func mysqlBinary(typ string) bool {
	switch typ {
	case "BINARY", "VARBINARY", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB", "GEOMETRY", "VECTOR":
		return true
	}
	return false
}

// mysqlJSON is a MySQL value as text (nil: NULL) of the driver's type name
// as JSON.
func mysqlJSON(typ string, b []byte) json.RawMessage {
	if b == nil {
		return jsonNull
	}
	if mysqlBinary(typ) {
		return jsonBase64(b)
	}
	s := string(b)
	switch strings.TrimPrefix(typ, "UNSIGNED ") {
	case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "BIGINT", "YEAR":
		return jsonInt(s)
	case "FLOAT", "DOUBLE":
		return jsonNumber(s)
	case "BIT":
		var n uint64
		for _, c := range b {
			n = n<<8 | uint64(c)
		}
		return jsonInt(strconv.FormatUint(n, 10))
	case "JSON":
		return jsonEmbedded(b)
	case "DATETIME", "TIMESTAMP":
		return jsonTime(s, time.DateTime)
	}
	return jsonString(s)
}

// mysqlParam is a JSON value as a parameter for a column of the driver's
// type name ("" when it is not known), the reverse of mysqlJSON.
func mysqlParam(typ string, raw json.RawMessage) (any, error) {
	if isNull(raw) {
		return nil, nil
	}
	if typ == "JSON" {
		return string(raw), nil
	}
	switch raw[0] {
	case '"':
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil, err
		}
		switch {
		case mysqlBinary(typ):
			b, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return nil, fmt.Errorf("the value of a %s must be base64", strings.ToLower(typ))
			}
			return b, nil
		case typ == "DATETIME" || typ == "TIMESTAMP":
			// MySQL does not read RFC 3339. The session's zone is UTC.
			if t, err := time.Parse(time.RFC3339, s); err == nil {
				return t.UTC().Format("2006-01-02 15:04:05.999999"), nil
			}
		}
		return s, nil
	case 't':
		return int64(1), nil
	case 'f':
		return int64(0), nil
	case '{', '[':
		return string(raw), nil
	}
	if n, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
		return n, nil
	}
	if n, err := strconv.ParseUint(string(raw), 10, 64); err == nil {
		return n, nil
	}
	return string(raw), nil // the server reads it, every digit kept
}

// field is one member of an input row.
type field struct {
	key string
	val json.RawMessage
}

// parseRow reads a line that is one JSON object, its members in order and
// their values as written. A key given twice keeps its last value.
func parseRow(line []byte) ([]field, error) {
	dec := json.NewDecoder(bytes.NewReader(line))
	tok, err := dec.Token()
	if err != nil {
		return nil, errors.New("not JSON")
	}
	if tok != json.Delim('{') {
		return nil, errors.New("not a JSON object")
	}
	var row []field
	at := map[string]int{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, errors.New("not JSON")
		}
		key := tok.(string) // an object's member starts with its name
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, errors.New("not JSON")
		}
		if i, ok := at[key]; ok {
			row[i].val = val
			continue
		}
		at[key] = len(row)
		row = append(row, field{key, val})
	}
	if _, err := dec.Token(); err != nil {
		return nil, errors.New("not JSON")
	}
	if dec.More() {
		return nil, errors.New("more than one JSON value on the line")
	}
	return row, nil
}

// pick follows path through objects (by key) and arrays (by index).
func pick(row []field, path []string) (json.RawMessage, bool) {
	var v json.RawMessage
	found := false
	for _, f := range row {
		if f.key == path[0] {
			v, found = f.val, true
		}
	}
	for _, step := range path[1:] {
		if !found || len(v) == 0 {
			return nil, false
		}
		switch v[0] {
		case '{':
			var m map[string]json.RawMessage
			if json.Unmarshal(v, &m) != nil {
				return nil, false
			}
			v, found = m[step]
		case '[':
			var l []json.RawMessage
			i, err := strconv.Atoi(step)
			if err != nil || json.Unmarshal(v, &l) != nil || i < 0 || i >= len(l) {
				return nil, false
			}
			v = l[i]
		default:
			return nil, false
		}
	}
	return v, found
}

// appendObject appends the fields as one JSON object and a line end.
func appendObject(b []byte, fields []field) []byte {
	b = append(b, '{')
	for i, f := range fields {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, jsonString(f.key)...)
		b = append(b, ':')
		b = append(b, f.val...)
	}
	return append(b, '}', '\n')
}
