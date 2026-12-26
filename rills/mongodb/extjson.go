package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"

	"runnel.stream/runnel/rills/internal/rill"
)

// Bounds of a document.
const (
	// maxDocument is MongoDB's own limit.
	maxDocument = 16 << 20
	// maxRow is the most bytes of a row: Extended JSON takes more than BSON.
	maxRow = 32 << 20
	// maxValues and maxDepth are checked before a row is made BSON, where a
	// "0," can take 13 bytes.
	maxValues = 1_000_000
	maxDepth  = 190 // the driver's parser takes 200
)

var errDocument = fmt.Errorf("the document is more than %d MiB, MongoDB's limit", maxDocument>>20)

// toBSON is a JSON object, with the types of Extended JSON, as BSON. Its
// errors quote nothing of the object.
func toBSON(text []byte) (bson.Raw, error) {
	text = bytes.TrimSpace(text)
	if !utf8.Valid(text) {
		return nil, errors.New("not valid UTF-8")
	}
	if !json.Valid(text) || text[0] != '{' {
		return nil, errors.New("not a JSON object")
	}
	if err := checkShape(text); err != nil {
		return nil, err
	}
	var doc bson.Raw
	if err := bson.UnmarshalExtJSON(text, false, &doc); err != nil {
		return nil, errors.New("not valid Extended JSON: a value written as an object with $oid, $date, $numberLong or the like does not have the form that type needs, or a key holds a zero byte")
	}
	if len(doc) > maxDocument {
		return nil, errDocument
	}
	if err := uniqueFields(doc, false); err != nil {
		return nil, err
	}
	return doc, nil
}

// uniqueFields refuses an object that has a field twice, at any depth: MongoDB
// would store both, and which one counts depends on who reads it.
func uniqueFields(doc []byte, array bool) error {
	var keys [][]byte
	rest := doc[4 : len(doc)-1]
	for len(rest) > 0 {
		e, next, ok := bsoncore.ReadElement(rest)
		if !ok {
			return errors.New("not readable")
		}
		rest = next
		if !array {
			keys = append(keys, e.KeyBytes())
		}
		if v := e.Value(); v.Type == bsoncore.TypeEmbeddedDocument || v.Type == bsoncore.TypeArray {
			if err := uniqueFields(v.Data, v.Type == bsoncore.TypeArray); err != nil {
				return err
			}
		}
	}
	slices.SortFunc(keys, bytes.Compare)
	for i := 1; i < len(keys); i++ {
		if bytes.Equal(keys[i-1], keys[i]) {
			return errors.New("not clear: an object in it has the same field twice")
		}
	}
	return nil
}

// checkShape goes over valid JSON once and refuses what would take far more
// memory as BSON, and what the driver would change without a word.
func checkShape(text []byte) error {
	values, depth := 1, 0
	for i := 0; i < len(text); i++ {
		switch b := text[i]; {
		case b == '"':
			inside := text[i+1:]
			inside = inside[:stringEnd(inside)]
			if loneSurrogate(inside) {
				return errors.New(`a text has a \u escape that is half a character`)
			}
			i += 1 + len(inside)
		case b == '{' || b == '[':
			if depth++; depth > maxDepth {
				return fmt.Errorf("objects and arrays are nested more than %d deep", maxDepth)
			}
			values++
		case b == '}' || b == ']':
			depth--
		case b == ',':
			values++
		case b == '-' || b >= '0' && b <= '9':
			end := i + 1
			whole := true
			for end < len(text) && strings.IndexByte("0123456789+-.eE", text[end]) >= 0 {
				whole = whole && text[end] >= '0' && text[end] <= '9'
				end++
			}
			if whole && end-i > 18 {
				if _, err := strconv.ParseInt(string(text[i:end]), 10, 64); err != nil {
					return errors.New(`a whole number does not fit in 64 bits and would be rounded: write it as {"$numberDecimal": "…"} or as a text`)
				}
			}
			i = end - 1
		}
		if values > maxValues {
			return fmt.Errorf("the document has more than %d values", maxValues)
		}
	}
	return nil
}

// stringEnd is where the quote is that ends a JSON string, whose first quote
// is before s.
func stringEnd(s []byte) int {
	at, quote := 0, bytes.IndexByte(s, '"')
	for {
		escape := bytes.IndexByte(s[at:quote], '\\')
		if escape < 0 {
			return quote
		}
		// Only a quote that was escaped is looked for again, or a text of
		// many escapes would be gone through once for each.
		if at += escape + 2; at > quote {
			quote = at + bytes.IndexByte(s[at:], '"')
		}
	}
}

// loneSurrogate tells whether the inside of a JSON string has an escape such
// as \ud800 without its other half, which would be read as U+FFFD: two
// different keys could become one.
func loneSurrogate(s []byte) bool {
	unit := func(at int) (uint64, bool) { // the escape at s[at:]
		if at+6 > len(s) || s[at] != '\\' || s[at+1] != 'u' {
			return 0, false
		}
		n, err := strconv.ParseUint(string(s[at+2:at+6]), 16, 16)
		return n, err == nil
	}
	for i := bytes.IndexByte(s, '\\'); i >= 0 && i < len(s); i++ {
		if s[i] != '\\' {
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

var errBSON = errors.New("the server sent a document that is not valid BSON")

// writeRow writes doc as relaxed Extended JSON and a line end. It is what
// bson.MarshalExtJSON makes, but goes out in pieces: a byte of BSON can take
// six in JSON, and the driver makes the whole row in memory.
func writeRow(w *bufio.Writer, doc bson.Raw) error {
	if err := writeDocument(w, doc, false, 0); err != nil {
		return err
	}
	return w.WriteByte('\n')
}

// writeDocument writes an object or array. w keeps its first error, for the
// last write.
func writeDocument(w *bufio.Writer, doc []byte, array bool, depth int) error {
	length, rest, ok := bsoncore.ReadLength(doc)
	if !ok || int(length) != len(doc) || length < 5 || doc[length-1] != 0 || depth > 2*maxDepth {
		return errBSON
	}
	brackets := "{}"
	if array {
		brackets = "[]"
	}
	w.WriteByte(brackets[0])
	rest = rest[:len(rest)-1]
	for first := true; len(rest) > 0; first = false {
		var e bsoncore.Element
		if e, rest, ok = bsoncore.ReadElement(rest); !ok {
			return errBSON
		}
		v, err := e.ValueErr()
		if err != nil {
			return errBSON
		}
		if !first {
			w.WriteByte(',')
		}
		if !array {
			if err := writeString(w, e.KeyBytes()); err != nil {
				return err
			}
			w.WriteByte(':')
		}
		if err := writeValue(w, v, depth); err != nil {
			return err
		}
	}
	return w.WriteByte(brackets[1])
}

func writeValue(w *bufio.Writer, v bsoncore.Value, depth int) error {
	switch bson.Type(v.Type) {
	case bson.TypeEmbeddedDocument:
		return writeDocument(w, v.Data, false, depth+1)
	case bson.TypeArray:
		return writeDocument(w, v.Data, true, depth+1)
	case bson.TypeString:
		s, ok := stringData(v)
		if !ok {
			return errBSON
		}
		return writeString(w, s)
	case bson.TypeInt32:
		_, err := w.Write(strconv.AppendInt(w.AvailableBuffer(), int64(v.Int32()), 10))
		return err
	case bson.TypeInt64:
		_, err := w.Write(strconv.AppendInt(w.AvailableBuffer(), v.Int64(), 10))
		return err
	case bson.TypeDouble:
		return writeDouble(w, v.Double())
	case bson.TypeBoolean:
		_, err := w.Write(strconv.AppendBool(w.AvailableBuffer(), v.Boolean()))
		return err
	case bson.TypeNull:
		_, err := w.WriteString("null")
		return err
	case bson.TypeObjectID:
		id := v.ObjectID()
		w.WriteString(`{"$oid":"`)
		w.Write(hex.AppendEncode(w.AvailableBuffer(), id[:]))
		_, err := w.WriteString(`"}`)
		return err
	case bson.TypeDateTime:
		return writeDate(w, v.DateTime())
	case bson.TypeBinary:
		subtype, data, ok := v.BinaryOK()
		if !ok {
			return errBSON
		}
		w.WriteString(`{"$binary":{"base64":"`)
		enc := base64.NewEncoder(base64.StdEncoding, w)
		enc.Write(data)
		enc.Close()
		_, err := fmt.Fprintf(w, `","subType":"%02x"}}`, subtype)
		return err
	case bson.TypeJavaScript, bson.TypeSymbol:
		s, ok := stringData(v)
		if !ok {
			return errBSON
		}
		name := `{"$code":`
		if bson.Type(v.Type) == bson.TypeSymbol {
			name = `{"$symbol":`
		}
		w.WriteString(name)
		if err := writeString(w, s); err != nil {
			return err
		}
		return w.WriteByte('}')
	}
	// The rare types are the driver's.
	b, err := bson.MarshalExtJSON(bson.D{{Key: "v", Value: bson.RawValue{Type: bson.Type(v.Type), Value: v.Data}}}, false, false)
	if err != nil {
		return errBSON
	}
	_, err = w.Write(bytes.TrimSuffix(bytes.TrimPrefix(b, []byte(`{"v":`)), []byte("}")))
	return err
}

// stringData is the bytes of a string, without its length and final zero.
func stringData(v bsoncore.Value) (s []byte, ok bool) {
	if n := len(v.Data); n >= 5 && v.Data[n-1] == 0 {
		return v.Data[4 : n-1], true
	}
	return nil, false
}

func writeDouble(w *bufio.Writer, f float64) error {
	switch {
	case math.IsNaN(f):
		_, err := w.WriteString(`{"$numberDouble":"NaN"}`)
		return err
	case math.IsInf(f, 0):
		text := "Infinity"
		if f < 0 {
			text = "-Infinity"
		}
		_, err := w.WriteString(`{"$numberDouble":"` + text + `"}`)
		return err
	}
	s := strconv.FormatFloat(f, 'G', -1, 64)
	if !strings.ContainsAny(s, "E.") {
		s += ".0" // it stays a double when it is read again
	}
	_, err := w.WriteString(s)
	return err
}

func writeDate(w *bufio.Writer, ms int64) error {
	t := time.UnixMilli(ms).UTC()
	if t.Year() < 1970 || t.Year() > 9999 {
		_, err := fmt.Fprintf(w, `{"$date":{"$numberLong":"%d"}}`, ms)
		return err
	}
	w.WriteString(`{"$date":"`)
	w.Write(t.AppendFormat(w.AvailableBuffer(), "2006-01-02T15:04:05.999Z07:00"))
	_, err := w.WriteString(`"}`)
	return err
}

// pieceSize is how much of a string is made JSON at a time.
const pieceSize = 32 << 10

func writeString(w *bufio.Writer, s []byte) error {
	w.WriteByte('"')
	for len(s) > 0 {
		n := min(len(s), pieceSize)
		// A character stays whole; what is no character has no start.
		for back := 0; n < len(s) && back < utf8.UTFMax-1 && !utf8.RuneStart(s[n]); back++ {
			n--
		}
		if plain(s[:n]) {
			w.Write(s[:n])
		} else {
			b, err := rill.Marshal(string(s[:n]))
			if err != nil {
				return err
			}
			w.Write(b[1 : len(b)-1])
		}
		s = s[n:]
	}
	return w.WriteByte('"')
}

// plain tells whether JSON writes s as it is.
func plain(s []byte) bool {
	for _, b := range s {
		if b < ' ' || b == '"' || b == '\\' || b >= 0x7f {
			return false
		}
	}
	return true
}
