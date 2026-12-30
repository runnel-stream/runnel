package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/parquet-go/parquet-go"
)

// maxPrecision is how many digits a decimal in 16 bytes holds.
const maxPrecision = 38

// decimalBytes is the size of a decimal of more than 18 digits.
const decimalBytes = 16

// columnConfig is one entry of columns.
type columnConfig struct {
	Name string `json:"name"`
	Type string `json:"type"`
	// Optional: NULL is allowed, and a row may lack the field (default true).
	Optional *bool `json:"optional"`
	// Precision and Scale are a decimal's digits, in all and after the point.
	Precision *int `json:"precision"`
	Scale     *int `json:"scale"`
}

// column is a column of the file: how it is stored, and how a field's JSON
// becomes its value.
type column struct {
	name     string
	optional bool
	node     parquet.Node
	// parse reads a JSON value that is not null.
	parse func(raw json.RawMessage) (parquet.Value, error)
}

const types = "string, int32, int64, float, double, bool, date, timestamp, decimal, bytes or json"

// newColumn checks a column of the config.
func newColumn(c columnConfig) (*column, error) {
	if c.Type != "decimal" && (c.Precision != nil || c.Scale != nil) {
		return nil, fmt.Errorf("precision and scale are for the type decimal, not %q", c.Type)
	}
	col := &column{name: c.Name, optional: c.Optional == nil || *c.Optional}
	plain := func(n parquet.Node) parquet.Node { return parquet.Encoded(n, &parquet.Plain) }
	switch c.Type {
	case "string":
		col.node, col.parse = parquet.Encoded(parquet.String(), &parquet.RLEDictionary), parseString
	case "int32":
		col.node, col.parse = plain(parquet.Leaf(parquet.Int32Type)), parseInt32
	case "int64":
		col.node, col.parse = plain(parquet.Leaf(parquet.Int64Type)), parseInt64
	case "float":
		col.node, col.parse = plain(parquet.Leaf(parquet.FloatType)), parseFloat
	case "double":
		col.node, col.parse = plain(parquet.Leaf(parquet.DoubleType)), parseDouble
	case "bool":
		col.node, col.parse = plain(parquet.Leaf(parquet.BooleanType)), parseBool
	case "date":
		col.node, col.parse = plain(parquet.Date()), parseDate
	case "timestamp":
		col.node, col.parse = plain(parquet.Timestamp(parquet.Microsecond)), parseTimestamp
	case "bytes":
		col.node, col.parse = plain(parquet.Leaf(parquet.ByteArrayType)), parseBytes
	case "json":
		col.node, col.parse = plain(parquet.JSON()), parseJSON
	case "decimal":
		if c.Precision == nil || c.Scale == nil {
			return nil, errors.New("a decimal needs precision and scale")
		}
		precision, scale := *c.Precision, *c.Scale
		if precision < 1 || precision > maxPrecision {
			return nil, fmt.Errorf("precision %d is not between 1 and %d", precision, maxPrecision)
		}
		if scale < 0 || scale > precision {
			return nil, fmt.Errorf("scale %d is not between 0 and the precision, %d", scale, precision)
		}
		typ := parquet.FixedLenByteArrayType(decimalBytes)
		switch {
		case precision <= 9:
			typ = parquet.Int32Type
		case precision <= 18:
			typ = parquet.Int64Type
		}
		col.node = plain(parquet.Decimal(scale, precision, typ))
		col.parse = decimalParser(precision, scale)
	case "":
		return nil, fmt.Errorf("type is missing: it is %s", types)
	default:
		return nil, fmt.Errorf("type %q is not %s", c.Type, types)
	}
	if col.optional {
		col.node = parquet.Optional(col.node)
	}
	return col, nil
}

// schema is the file's schema, with the columns in their order.
func schema(cols []*column) *parquet.Schema {
	g := parquet.Group{}
	place := map[string]int{}
	for i, c := range cols {
		g[c.name] = c.node
		place[c.name] = i
	}
	fields := make([]parquet.Field, len(cols))
	for _, f := range g.Fields() {
		fields[place[f.Name()]] = f
	}
	return parquet.NewSchema("schema", ordered{g, fields})
}

// ordered is a group that keeps its fields in the order given: a
// parquet.Group sorts them by name.
type ordered struct {
	parquet.Group
	fields []parquet.Field
}

func (o ordered) Fields() []parquet.Field { return o.fields }

// kindOf names a JSON value for an error. An error says the kind of a value
// and how long it is, never the value: errors go to the node's log.
func kindOf(raw json.RawMessage) string {
	switch raw[0] {
	case '"':
		return "a string"
	case '{':
		return "an object"
	case '[':
		return "an array"
	case 't', 'f':
		return "a boolean"
	}
	return "a number"
}

// shown is a field's name for an error, cut when it is long.
func shown(name string) string {
	const most = 100
	if len(name) <= most {
		return name
	}
	cut := most
	for cut > 0 && !utf8.RuneStart(name[cut]) {
		cut--
	}
	return name[:cut] + "..."
}

// text is a JSON string's text.
func text(raw json.RawMessage) (string, error) {
	if raw[0] != '"' {
		return "", fmt.Errorf("%s, not a string", kindOf(raw))
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", errors.New("the string is not valid")
	}
	// encoding/json turns half of a surrogate pair into U+FFFD.
	if strings.ContainsRune(s, utf8.RuneError) {
		have := bytes.Count(raw, []byte("\uFFFD")) + bytes.Count(bytes.ToLower(raw), []byte(`\ufffd`))
		if strings.Count(s, "\uFFFD") > have {
			return "", errors.New(`the string has a \u escape that is half of a character`)
		}
	}
	return s, nil
}

// number is a JSON number as it is written.
func number(raw json.RawMessage) (string, error) {
	if raw[0] != '-' && (raw[0] < '0' || raw[0] > '9') {
		return "", fmt.Errorf("%s, not a number", kindOf(raw))
	}
	return string(raw), nil
}

func parseString(raw json.RawMessage) (parquet.Value, error) {
	s, err := text(raw)
	return parquet.ByteArrayValue([]byte(s)), err
}

func parseInt(raw json.RawMessage, bits int) (int64, error) {
	s, err := number(raw)
	if err != nil {
		return 0, err
	}
	if strings.ContainsAny(s, ".eE") {
		// 5.0 and 1e3 are whole numbers too.
		n, err := scaled(s, 19, 0)
		if errors.Is(err, errScale) {
			return 0, fmt.Errorf("a number of %d characters is not a whole number", len(raw))
		}
		if err != nil {
			return 0, fmt.Errorf("a number of %d characters does not fit in int%d", len(raw), bits)
		}
		s = n.String()
	}
	n, err := strconv.ParseInt(s, 10, bits)
	if err != nil {
		return 0, fmt.Errorf("a number of %d characters does not fit in int%d", len(raw), bits)
	}
	return n, nil
}

func parseInt32(raw json.RawMessage) (parquet.Value, error) {
	n, err := parseInt(raw, 32)
	return parquet.Int32Value(int32(n)), err
}

func parseInt64(raw json.RawMessage) (parquet.Value, error) {
	n, err := parseInt(raw, 64)
	return parquet.Int64Value(n), err
}

// parseReal reads a number, or the strings the duckdb and parquet-json rills
// write for what JSON has no number for.
func parseReal(raw json.RawMessage, bits int) (float64, error) {
	switch string(raw) {
	case `"NaN"`:
		return math.NaN(), nil
	case `"Infinity"`:
		return math.Inf(1), nil
	case `"-Infinity"`:
		return math.Inf(-1), nil
	}
	s, err := number(raw)
	if err != nil {
		return 0, err
	}
	f, err := strconv.ParseFloat(s, bits)
	if err != nil {
		return 0, fmt.Errorf("a number of %d characters is too large for a %d-bit float", len(raw), bits)
	}
	return f, nil
}

func parseFloat(raw json.RawMessage) (parquet.Value, error) {
	f, err := parseReal(raw, 32)
	return parquet.FloatValue(float32(f)), err
}

func parseDouble(raw json.RawMessage) (parquet.Value, error) {
	f, err := parseReal(raw, 64)
	return parquet.DoubleValue(f), err
}

func parseBool(raw json.RawMessage) (parquet.Value, error) {
	if raw[0] != 't' && raw[0] != 'f' {
		return parquet.Value{}, fmt.Errorf("%s, not true or false", kindOf(raw))
	}
	return parquet.BooleanValue(raw[0] == 't'), nil
}

func parseDate(raw json.RawMessage) (parquet.Value, error) {
	s, err := text(raw)
	if err != nil {
		return parquet.Value{}, err
	}
	t, err := time.Parse(time.DateOnly, s)
	if err != nil {
		return parquet.Value{}, fmt.Errorf("a string of %d bytes is not a date like 2026-12-30", len(s))
	}
	return parquet.Int32Value(int32(t.Unix() / 86400)), nil
}

func parseTimestamp(raw json.RawMessage) (parquet.Value, error) {
	s, err := text(raw)
	if err != nil {
		return parquet.Value{}, err
	}
	var t time.Time
	if err := t.UnmarshalText([]byte(s)); err != nil { // stricter than time.Parse
		return parquet.Value{}, fmt.Errorf("a string of %d bytes is not a time like 2026-12-30T12:00:00Z (RFC 3339)", len(s))
	}
	if t.Nanosecond()%1000 != 0 || moreThanNanos(s) {
		return parquet.Value{}, errors.New("a time is finer than a microsecond")
	}
	return parquet.Int64Value(t.UnixMicro()), nil
}

// moreThanNanos tells whether an RFC 3339 time has digits after its ninth
// decimal, which package time drops, other than 0.
func moreThanNanos(s string) bool {
	_, fraction, _ := strings.Cut(s, ".")
	for i := 0; i < len(fraction) && fraction[i] >= '0' && fraction[i] <= '9'; i++ {
		if i >= 9 && fraction[i] != '0' {
			return true
		}
	}
	return false
}

func parseBytes(raw json.RawMessage) (parquet.Value, error) {
	s, err := text(raw)
	if err != nil {
		return parquet.Value{}, err
	}
	b, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil {
		return parquet.Value{}, fmt.Errorf("a string of %d bytes is not base64", len(s))
	}
	return parquet.ByteArrayValue(b), nil
}

func parseJSON(raw json.RawMessage) (parquet.Value, error) {
	var b bytes.Buffer
	if err := json.Compact(&b, raw); err != nil {
		return parquet.Value{}, errors.New("the value is not JSON")
	}
	return parquet.ByteArrayValue(b.Bytes()), nil
}

func decimalParser(precision, scale int) func(json.RawMessage) (parquet.Value, error) {
	return func(raw json.RawMessage) (parquet.Value, error) {
		s := string(raw)
		if raw[0] == '"' {
			var err error
			if s, err = text(raw); err != nil {
				return parquet.Value{}, err
			}
		} else if _, err := number(raw); err != nil {
			return parquet.Value{}, err
		}
		n, err := scaled(s, precision, scale)
		switch {
		case errors.Is(err, errScale):
			return parquet.Value{}, fmt.Errorf("%s of %d characters has more than %d digits after the point", kindOf(raw), len(s), scale)
		case errors.Is(err, errPrecision):
			return parquet.Value{}, fmt.Errorf("%s of %d characters does not fit in decimal(%d,%d)", kindOf(raw), len(s), precision, scale)
		case err != nil:
			return parquet.Value{}, fmt.Errorf("a string of %d bytes is not a number", len(s))
		}
		switch {
		case precision <= 9:
			return parquet.Int32Value(int32(n.Int64())), nil
		case precision <= 18:
			return parquet.Int64Value(n.Int64()), nil
		}
		// Big-endian, two's complement.
		b := make([]byte, decimalBytes)
		if n.Sign() < 0 {
			n.Add(n, new(big.Int).Lsh(big.NewInt(1), 8*decimalBytes))
		}
		return parquet.FixedLenByteArrayValue(n.FillBytes(b)), nil
	}
}

var (
	errNumber    = errors.New("not a number")
	errScale     = errors.New("too many digits after the point")
	errPrecision = errors.New("too many digits")
)

// scaled is the number s times 10 to the power of scale, exactly: s must
// have no other digits than 0 after scale decimals, and at most precision
// digits in all. s is written as a JSON number, and may start with a plus
// or with zeros.
func scaled(s string, precision, scale int) (*big.Int, error) {
	negative := strings.HasPrefix(s, "-")
	if negative || strings.HasPrefix(s, "+") {
		s = s[1:]
	}
	mantissa, exponent := s, 0
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		mantissa = s[:i]
		n, err := strconv.Atoi(s[i+1:])
		if err != nil && !errors.Is(err, strconv.ErrRange) {
			return nil, errNumber
		}
		// Far outside of what fits, whatever the digits are.
		const far = 1 << 40
		exponent = min(max(n, -far), far)
	}
	whole, fraction, point := strings.Cut(mantissa, ".")
	if whole == "" || point && fraction == "" {
		return nil, errNumber
	}
	digits := whole + fraction
	for i := range len(digits) {
		if digits[i] < '0' || digits[i] > '9' {
			return nil, errNumber
		}
	}
	digits = strings.TrimLeft(digits, "0")
	significant := strings.TrimRight(digits, "0")
	if significant == "" {
		return new(big.Int), nil
	}
	shift := exponent - len(fraction) + scale + len(digits) - len(significant)
	if shift < 0 {
		return nil, errScale
	}
	if len(significant)+shift > precision {
		return nil, errPrecision
	}
	n, ok := new(big.Int).SetString(significant+strings.Repeat("0", shift), 10)
	if !ok {
		return nil, errNumber
	}
	if negative {
		n.Neg(n)
	}
	return n, nil
}
