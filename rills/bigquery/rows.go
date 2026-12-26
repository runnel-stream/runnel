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

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/civil"

	"runnel.stream/runnel/rills/internal/rill"
)

// maxExactInt is the largest integer readers that keep numbers as doubles
// do not change.
const maxExactInt = 1 << 53

// checkNames refuses a result in which two columns, or two fields of a
// STRUCT, have one name: a JSON object would keep only one of them.
func checkNames(s bigquery.Schema) error {
	seen := make(map[string]bool, len(s))
	for _, f := range s {
		if seen[f.Name] {
			return fmt.Errorf("the result has two columns or fields named %q: name one with AS", f.Name)
		}
		seen[f.Name] = true
		if err := checkNames(f.Schema); err != nil {
			return err
		}
	}
	return nil
}

// appendObject appends a row, or a STRUCT, as a JSON object. Errors name the
// column, never its value.
func appendObject(b []byte, s bigquery.Schema, vals []bigquery.Value) ([]byte, error) {
	if len(s) != len(vals) {
		return nil, errors.New("a row does not have the columns of the result")
	}
	b = append(b, '{')
	for i, f := range s {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(appendJSON(b, f.Name), ':')
		var err error
		if b, err = appendField(b, f, vals[i]); err != nil {
			return nil, err
		}
	}
	return append(b, '}'), nil
}

func appendField(b []byte, f *bigquery.FieldSchema, v bigquery.Value) ([]byte, error) {
	if !f.Repeated {
		return appendValue(b, f, v)
	}
	var elems []bigquery.Value // none for NULL, which BigQuery has no arrays of
	if v != nil {
		var ok bool
		if elems, ok = v.([]bigquery.Value); !ok {
			return nil, errValue(f)
		}
	}
	b = append(b, '[')
	for i, e := range elems {
		if i > 0 {
			b = append(b, ',')
		}
		var err error
		if b, err = appendValue(b, f, e); err != nil {
			return nil, err
		}
	}
	return append(b, ']'), nil
}

func errValue(f *bigquery.FieldSchema) error {
	return fmt.Errorf("column %s: a value of type %s that the rill does not know: CAST it to STRING in the query", f.Name, f.Type)
}

func appendValue(b []byte, f *bigquery.FieldSchema, v bigquery.Value) ([]byte, error) {
	switch v := v.(type) {
	case nil:
		return append(b, "null"...), nil
	case string:
		if f.Type != bigquery.JSONFieldType {
			return appendJSON(b, v), nil // STRING and GEOGRAPHY
		}
		var c bytes.Buffer // on one line
		if err := json.Compact(&c, []byte(v)); err != nil {
			return nil, errValue(f)
		}
		return append(b, c.Bytes()...), nil
	case int64:
		return append(b, jsonInt(v)...), nil
	case float64:
		switch {
		case math.IsNaN(v):
			return append(b, `"NaN"`...), nil
		case math.IsInf(v, 1):
			return append(b, `"Infinity"`...), nil
		case math.IsInf(v, -1):
			return append(b, `"-Infinity"`...), nil
		}
		return appendJSON(b, v), nil
	case bool:
		return strconv.AppendBool(b, v), nil
	case []byte:
		return append(base64.StdEncoding.AppendEncode(append(b, '"'), v), '"'), nil
	case *big.Rat:
		return append(append(append(b, '"'), decimal(v)...), '"'), nil
	case []bigquery.Value:
		return appendObject(b, f.Schema, v)
	case *bigquery.RangeValue:
		// In order of time, so not a map.
		b = append(b, `{"start":`...)
		b, err := appendValue(b, f, v.Start)
		if err != nil {
			return nil, err
		}
		if b, err = appendValue(append(b, `,"end":`...), f, v.End); err != nil {
			return nil, err
		}
		return append(b, '}'), nil
	}
	if s, ok := timeText(v); ok {
		return appendJSON(b, s), nil
	}
	return nil, errValue(f)
}

// jsonInt is n as a number, or as a string beyond ±2^53.
func jsonInt(n int64) string {
	s := strconv.FormatInt(n, 10)
	if n > maxExactInt || n < -maxExactInt {
		return `"` + s + `"`
	}
	return s
}

func timeText(v bigquery.Value) (string, bool) {
	switch v := v.(type) {
	case time.Time:
		return v.UTC().Format(time.RFC3339Nano), true
	case civil.Date:
		return v.String(), true
	case civil.Time:
		return clock(v), true
	case civil.DateTime:
		return v.Date.String() + "T" + clock(v.Time), true
	case *bigquery.IntervalValue:
		return v.String(), true
	}
	return "", false
}

// clock is hh:mm:ss with the fraction's digits, if it has any.
func clock(t civil.Time) string {
	s := fmt.Sprintf("%02d:%02d:%02d", t.Hour, t.Minute, t.Second)
	if t.Nanosecond != 0 {
		s += strings.TrimRight(fmt.Sprintf(".%09d", t.Nanosecond), "0")
	}
	return s
}

// decimal is every digit of a NUMERIC or BIGNUMERIC, whose fraction has at
// most 38.
func decimal(r *big.Rat) string {
	if r.IsInt() {
		return r.Num().String()
	}
	return strings.TrimRight(r.FloatString(38), "0")
}

// appendJSON appends a string or finite float, which always have JSON.
func appendJSON(b []byte, v any) []byte {
	j, _ := rill.Marshal(v)
	return append(b, j...)
}
