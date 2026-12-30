package main

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"
)

const (
	// maxPrecision bounds a DECIMAL: 76 digits are what 256 bits hold.
	maxPrecision     = 76
	maxDecimalBytes  = 32
	secondsPerDay    = 86400
	julianUnixEpoch  = 2440588 // the Julian day of 1970-01-01
	intervalBytes    = 12
	uuidBytes        = 16
	float16Bytes     = 2
	timeOfDayPattern = "15:04:05.999999999"
)

// render appends a value, its bytes in the PLAIN encoding, as JSON.
type render = func(dst, v []byte) ([]byte, error)

// renderer picks how a column's values are written: by its logical type,
// else its converted type (its older form), else its physical type.
func renderer(e element) (render, error) {
	l := e.logical
	if l.id == 0 {
		l = fromConverted(e)
	}
	on := func(name string, types ...format.Type) error {
		for _, t := range types {
			if e.typ == t {
				return nil
			}
		}
		return fmt.Errorf("%s values are stored as %s, which is not valid", name, e.typ)
	}
	fixed := func(name string, n int32) error {
		if e.typ != format.FixedLenByteArray || e.typeLength != n {
			return fmt.Errorf("%s values are not stored in %d bytes, which is not valid", name, n)
		}
		return nil
	}
	switch l.id {
	case logicalString, logicalEnum:
		return writeString, on("string", format.ByteArray, format.FixedLenByteArray)
	case logicalJSON:
		return writeJSON, on("JSON", format.ByteArray)
	case logicalDecimal:
		if l.precision < 1 || l.precision > maxPrecision || l.scale < 0 || l.scale > l.precision {
			return nil, fmt.Errorf("the type DECIMAL(%d,%d) is not supported", l.precision, l.scale)
		}
		return decimalWriter(e.typ, int(l.scale)), on("DECIMAL", format.Int32, format.Int64, format.ByteArray, format.FixedLenByteArray)
	case logicalDate:
		return writeDate, on("DATE", format.Int32)
	case logicalTime:
		if l.unit == unitMillis {
			return timeWriter(e.typ, time.Millisecond), on("TIME", format.Int32)
		}
		unit, err := unitOf(l.unit)
		if err != nil {
			return nil, err
		}
		return timeWriter(e.typ, unit), on("TIME", format.Int64)
	case logicalTimestamp:
		unit, err := unitOf(l.unit)
		if err != nil {
			return nil, err
		}
		return timestampWriter(unit), on("TIMESTAMP", format.Int64)
	case logicalInteger:
		if !l.signed {
			return writeUnsigned, on("integer", format.Int32, format.Int64)
		}
		return writePhysical(e.typ), on("integer", format.Int32, format.Int64)
	case logicalUUID:
		return writeUUID, fixed("UUID", uuidBytes)
	case logicalFloat16:
		return writeFloat16, fixed("FLOAT16", float16Bytes)
	case logicalInterval:
		return writeInterval, fixed("INTERVAL", intervalBytes)
	}
	return writePhysical(e.typ), nil
}

// logicalInterval is not a member of LogicalType: INTERVAL is a converted
// type only.
const logicalInterval = -1

// fromConverted is the logical type a converted type stands for.
func fromConverted(e element) logical {
	integer := func(signed bool) logical { return logical{id: logicalInteger, signed: signed} }
	if e.converted < 0 {
		return logical{}
	}
	switch deprecated.ConvertedType(e.converted) {
	case deprecated.UTF8:
		return logical{id: logicalString}
	case deprecated.Enum:
		return logical{id: logicalEnum}
	case deprecated.Decimal:
		return logical{id: logicalDecimal, scale: e.scale, precision: e.precision}
	case deprecated.Date:
		return logical{id: logicalDate}
	case deprecated.TimeMillis:
		return logical{id: logicalTime, unit: unitMillis}
	case deprecated.TimeMicros:
		return logical{id: logicalTime, unit: unitMicros}
	case deprecated.TimestampMillis:
		return logical{id: logicalTimestamp, unit: unitMillis}
	case deprecated.TimestampMicros:
		return logical{id: logicalTimestamp, unit: unitMicros}
	case deprecated.Uint8, deprecated.Uint16, deprecated.Uint32, deprecated.Uint64:
		return integer(false)
	case deprecated.Int8, deprecated.Int16, deprecated.Int32, deprecated.Int64:
		return integer(true)
	case deprecated.Json:
		return logical{id: logicalJSON}
	case deprecated.Interval:
		return logical{id: logicalInterval}
	}
	return logical{}
}

func unitOf(member int64) (time.Duration, error) {
	switch member {
	case unitMillis:
		return time.Millisecond, nil
	case unitMicros:
		return time.Microsecond, nil
	case unitNanos:
		return time.Nanosecond, nil
	}
	return 0, errors.New("its times are in an unknown unit")
}

// integer is a 4 or 8 byte value.
func integer(v []byte) int64 {
	if len(v) == 4 {
		return int64(int32(binary.LittleEndian.Uint32(v)))
	}
	return int64(binary.LittleEndian.Uint64(v))
}

func writePhysical(typ format.Type) render {
	switch typ {
	case format.Boolean:
		return func(dst, v []byte) ([]byte, error) { return strconv.AppendBool(dst, v[0] != 0), nil }
	case format.Int32, format.Int64:
		return func(dst, v []byte) ([]byte, error) { return strconv.AppendInt(dst, integer(v), 10), nil }
	case format.Int96:
		return writeInt96
	case format.Float:
		return func(dst, v []byte) ([]byte, error) {
			return appendFloat(dst, float64(math.Float32frombits(binary.LittleEndian.Uint32(v))), 32), nil
		}
	case format.Double:
		return func(dst, v []byte) ([]byte, error) {
			return appendFloat(dst, math.Float64frombits(binary.LittleEndian.Uint64(v)), 64), nil
		}
	}
	return writeBase64
}

func writeUnsigned(dst, v []byte) ([]byte, error) {
	if len(v) == 4 {
		return strconv.AppendUint(dst, uint64(binary.LittleEndian.Uint32(v)), 10), nil
	}
	return strconv.AppendUint(dst, binary.LittleEndian.Uint64(v), 10), nil
}

func writeBase64(dst, v []byte) ([]byte, error) {
	if err := fits(dst, 2+base64.StdEncoding.EncodedLen(len(v))); err != nil {
		return nil, err
	}
	dst = append(dst, '"')
	dst = base64.StdEncoding.AppendEncode(dst, v)
	return append(dst, '"'), nil
}

// appendFloat writes the shortest number that reads back as f, in the form
// encoding/json gives it; NaN and the infinities, which JSON has no number
// for, as strings.
func appendFloat(dst []byte, f float64, bits int) []byte {
	switch {
	case math.IsNaN(f):
		return append(dst, `"NaN"`...)
	case math.IsInf(f, 1):
		return append(dst, `"Infinity"`...)
	case math.IsInf(f, -1):
		return append(dst, `"-Infinity"`...)
	}
	format := byte('f')
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	return strconv.AppendFloat(dst, f, format, -1, bits)
}

func writeFloat16(dst, v []byte) ([]byte, error) {
	h := binary.LittleEndian.Uint16(v)
	exp, frac := int(h>>10&0x1f), float64(h&0x3ff)
	var f float64
	switch exp {
	case 0:
		f = math.Ldexp(frac, -24)
	case 0x1f:
		f = math.Inf(1)
		if frac != 0 {
			f = math.NaN()
		}
	default:
		f = math.Ldexp(1024+frac, exp-25)
	}
	if h>>15 == 1 {
		f = -f
	}
	return appendFloat(dst, f, 32), nil
}

func writeString(dst, v []byte) ([]byte, error) {
	if !utf8.Valid(v) {
		return nil, fmt.Errorf("a string of %d bytes is not UTF-8", len(v))
	}
	return appendQuoted(dst, v)
}

// fits tells whether n more bytes keep the row dst starts within its limit.
// What makes a row grow asks before it does.
func fits(dst []byte, n int) error {
	if n > maxRowBytes-len(dst) {
		return fmt.Errorf("the row is more than %d bytes of JSON", maxRowBytes)
	}
	return nil
}

const hexDigits = "0123456789abcdef"

// escape is how c is written in a JSON string; "": as it is.
func escape(c byte) string {
	switch c {
	case '"':
		return `\"`
	case '\\':
		return `\\`
	case '\b':
		return `\b`
	case '\f':
		return `\f`
	case '\n':
		return `\n`
	case '\r':
		return `\r`
	case '\t':
		return `\t`
	}
	if c < 0x20 {
		return string([]byte{'\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&15]})
	}
	return ""
}

// lineSeparator tells whether U+2028 or U+2029 is at v[i], which
// encoding/json escapes.
func lineSeparator(v []byte, i int) bool {
	return v[i] == 0xe2 && i+2 < len(v) && v[i+1] == 0x80 && v[i+2]&^1 == 0xa8
}

// appendQuoted appends v, which is UTF-8, as a JSON string, the same as
// rill.Marshal. It knows how long that is before it writes any of it.
func appendQuoted(dst, v []byte) ([]byte, error) {
	n := 2 + len(v)
	for i, c := range v {
		switch {
		case c == '"' || c == '\\' || c < 0x20:
			n += len(escape(c)) - 1
		case lineSeparator(v, i):
			n += 3
		}
	}
	if err := fits(dst, n); err != nil {
		return nil, err
	}
	dst = append(slices.Grow(dst, n), '"')
	from := 0
	for i, c := range v {
		switch {
		case c == '"' || c == '\\' || c < 0x20:
			dst = append(dst, v[from:i]...)
			dst = append(dst, escape(c)...)
			from = i + 1
		case lineSeparator(v, i):
			dst = append(dst, v[from:i]...)
			dst = append(dst, `\u202`...)
			dst = append(dst, hexDigits[v[i+2]&15])
			from = i + 3
		}
	}
	dst = append(dst, v[from:]...)
	return append(dst, '"'), nil
}

// writeJSON puts a JSON value's text in the row as it is, without the
// spaces and line ends between its parts.
func writeJSON(dst, v []byte) ([]byte, error) {
	if !utf8.Valid(v) {
		return nil, fmt.Errorf("a JSON value of %d bytes is not UTF-8", len(v))
	}
	// The error of encoding/json holds a character of the value.
	if !json.Valid(v) {
		return nil, fmt.Errorf("a JSON value of %d bytes is not JSON", len(v))
	}
	inString := false
	for from := 0; from < len(v); {
		// The next run of bytes without a space outside of a string.
		to := from
		for ; to < len(v); to++ {
			c := v[to]
			if !inString && (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
				break
			}
			if c == '"' {
				inString = !inString
			} else if c == '\\' { // only in strings; what it escapes is no end
				to++
			}
		}
		if err := fits(dst, to-from); err != nil {
			return nil, err
		}
		dst = append(dst, v[from:to]...)
		from = to + 1
	}
	return dst, nil
}

func writeDate(dst, v []byte) ([]byte, error) {
	dst = append(dst, '"')
	dst = time.Unix(integer(v)*secondsPerDay, 0).UTC().AppendFormat(dst, time.DateOnly)
	return append(dst, '"'), nil
}

func timeWriter(typ format.Type, unit time.Duration) render {
	return func(dst, v []byte) ([]byte, error) {
		n := integer(v)
		if n < 0 || n >= int64(24*time.Hour/unit) {
			return nil, errors.New("a time is not within a day")
		}
		dst = append(dst, '"')
		dst = time.Unix(0, n*int64(unit)).UTC().AppendFormat(dst, timeOfDayPattern)
		return append(dst, '"'), nil
	}
}

func appendTime(dst []byte, t time.Time) []byte {
	dst = append(dst, '"')
	dst = t.UTC().AppendFormat(dst, time.RFC3339Nano)
	return append(dst, '"')
}

func timestampWriter(unit time.Duration) render {
	return func(dst, v []byte) ([]byte, error) {
		n := integer(v)
		switch unit {
		case time.Millisecond:
			return appendTime(dst, time.UnixMilli(n)), nil
		case time.Microsecond:
			return appendTime(dst, time.UnixMicro(n)), nil
		}
		return appendTime(dst, time.Unix(0, n)), nil
	}
}

// writeInt96 is a timestamp of old writers (Impala, Hive, Spark): the
// nanoseconds within the day, then the Julian day.
func writeInt96(dst, v []byte) ([]byte, error) {
	nanos := int64(binary.LittleEndian.Uint64(v))
	days := int64(binary.LittleEndian.Uint32(v[8:])) - julianUnixEpoch
	return appendTime(dst, time.Unix(days*secondsPerDay, nanos)), nil
}

func writeUUID(dst, v []byte) ([]byte, error) {
	dst = append(dst, '"')
	dst = append(dst, uuid.UUID(v).String()...)
	return append(dst, '"'), nil
}

// writeInterval has the fields the duckdb rill gives an INTERVAL.
func writeInterval(dst, v []byte) ([]byte, error) {
	at := func(i int) int64 { return int64(binary.LittleEndian.Uint32(v[4*i:])) }
	return fmt.Appendf(dst, `{"days":%d,"months":%d,"micros":%d}`, at(1), at(0), at(2)*1000), nil
}

// decimalWriter writes a decimal as an exact number, without the zeros at
// the end of its fraction.
func decimalWriter(typ format.Type, scale int) render {
	return func(dst, v []byte) ([]byte, error) {
		if typ == format.Int32 || typ == format.Int64 {
			return appendDecimal(dst, strconv.FormatInt(integer(v), 10), scale), nil
		}
		// Big-endian, two's complement.
		if len(v) == 0 || len(v) > maxDecimalBytes {
			return nil, fmt.Errorf("a DECIMAL has %d bytes, not 1 to %d", len(v), maxDecimalBytes)
		}
		n := new(big.Int).SetBytes(v)
		if v[0]&0x80 != 0 {
			n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(8*len(v))))
		}
		return appendDecimal(dst, n.String(), scale), nil
	}
}

func appendDecimal(dst []byte, digits string, scale int) []byte {
	if digits[0] == '-' {
		dst = append(dst, '-')
		digits = digits[1:]
	}
	if n := scale + 1 - len(digits); n > 0 {
		digits = strings.Repeat("0", n) + digits
	}
	point := len(digits) - scale
	dst = append(dst, digits[:point]...)
	if fraction := strings.TrimRight(digits[point:], "0"); fraction != "" {
		dst = append(dst, '.')
		dst = append(dst, fraction...)
	}
	return dst
}
