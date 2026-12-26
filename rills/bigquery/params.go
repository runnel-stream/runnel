package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"cloud.google.com/go/bigquery"
)

var paramRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

// paramTypes are the types a parameter may be given.
var paramTypes = []string{"STRING", "BYTES", "INT64", "FLOAT64", "BOOL", "NUMERIC", "BIGNUMERIC",
	"DATE", "TIME", "DATETIME", "TIMESTAMP", "JSON", "GEOGRAPHY", "INTERVAL"}

// parameters are the query's parameters, by name. Errors name a parameter,
// never its value.
func (c *config) parameters() ([]bigquery.QueryParameter, error) {
	var out []bigquery.QueryParameter
	seen := map[string]bool{}
	for _, name := range slices.Sorted(maps.Keys(c.Params)) {
		if !paramRE.MatchString(name) {
			return nil, fmt.Errorf("config: params: %q is not a parameter's name (letters, digits and _; without the @)", name)
		}
		if low := strings.ToLower(name); seen[low] {
			return nil, fmt.Errorf("config: params: %q is given twice (case does not count)", name)
		} else {
			seen[low] = true
		}
		v, err := parameter(c.Params[name])
		if err != nil {
			return nil, fmt.Errorf("config: params.%s: %w", name, err)
		}
		out = append(out, bigquery.QueryParameter{Name: name, Value: v})
	}
	return out, nil
}

// parameter is raw with the type its JSON has, or the type an object
// {"type", "value"} gives.
func parameter(raw json.RawMessage) (*bigquery.QueryParameterValue, error) {
	raw = bytes.TrimSpace(raw)
	switch raw[0] {
	case '{':
		var o map[string]json.RawMessage
		var typ string
		if json.Unmarshal(raw, &o) != nil || len(o) != 2 || o["type"] == nil || o["value"] == nil || json.Unmarshal(o["type"], &typ) != nil {
			return nil, errors.New(`an object must be {"type": "DATE", "value": "2026-12-01"}; a STRUCT is not supported`)
		}
		return typed(typ, o["value"])
	case '[':
		var elems []json.RawMessage
		if err := json.Unmarshal(raw, &elems); err != nil {
			return nil, err
		}
		if len(elems) == 0 {
			return nil, errors.New(`the type of an empty array is not known: give {"type": "ARRAY<STRING>", "value": []}`)
		}
		typ := ""
		for i, e := range elems {
			t, err := inferred(e)
			if err != nil {
				return nil, fmt.Errorf("element %d: %w", i, err)
			}
			switch {
			case typ == "" || typ == t || typ == "INT64" && t == "FLOAT64":
				typ = t
			case typ == "FLOAT64" && t == "INT64":
			default:
				return nil, fmt.Errorf("element %d is a %s after elements of %s: an array has one type", i, t, typ)
			}
		}
		return array(typ, elems)
	case 'n': // NULL has no type of its own; a string's fits most places
		return typed("STRING", raw)
	}
	t, err := inferred(raw)
	if err != nil {
		return nil, err
	}
	return typed(t, raw)
}

// inferred is the type of a JSON scalar.
func inferred(raw json.RawMessage) (string, error) {
	switch raw[0] {
	case '"':
		return "STRING", nil
	case 't', 'f':
		return "BOOL", nil
	case 'n':
		return "", errors.New("an array may not hold null")
	case '[', '{':
		return "", errors.New("an array may hold only strings, numbers or booleans")
	}
	if bytes.ContainsAny(raw, ".eE") {
		return "FLOAT64", nil
	}
	if _, err := strconv.ParseInt(string(raw), 10, 64); err != nil {
		return "", errors.New(`the integer does not fit INT64: give {"type": "BIGNUMERIC", "value": "…"}`)
	}
	return "INT64", nil
}

// typed is raw as a value of typ: one of paramTypes, or ARRAY of one.
func typed(typ string, raw json.RawMessage) (*bigquery.QueryParameterValue, error) {
	typ = strings.ToUpper(strings.ReplaceAll(typ, " ", ""))
	if elem, ok := strings.CutPrefix(typ, "ARRAY<"); ok && strings.HasSuffix(elem, ">") {
		elem = strings.TrimSuffix(elem, ">")
		if !slices.Contains(paramTypes, elem) {
			return nil, errType(elem)
		}
		var elems []json.RawMessage
		if raw[0] != '[' || json.Unmarshal(raw, &elems) != nil {
			return nil, fmt.Errorf("the value of type %s is not an array", typ)
		}
		return array(elem, elems)
	}
	if !slices.Contains(paramTypes, typ) {
		return nil, errType(typ)
	}
	v := &bigquery.QueryParameterValue{Type: bigquery.StandardSQLDataType{TypeKind: typ}}
	if string(raw) == "null" {
		v.Value = bigquery.NullString{} // sent as a NULL of v.Type
		return v, nil
	}
	s, err := scalar(typ, raw)
	v.Value = s
	return v, err
}

func errType(typ string) error {
	return fmt.Errorf("type %q is not one of %s, or ARRAY<…> of one", typ, strings.Join(paramTypes, ", "))
}

func array(elem string, elems []json.RawMessage) (*bigquery.QueryParameterValue, error) {
	vals := make([]string, len(elems))
	for i, e := range elems {
		if string(e) == "null" {
			return nil, fmt.Errorf("element %d: an array may not hold null", i)
		}
		var err error
		if vals[i], err = scalar(elem, e); err != nil {
			return nil, fmt.Errorf("element %d: %w", i, err)
		}
	}
	return &bigquery.QueryParameterValue{
		Type:  bigquery.StandardSQLDataType{TypeKind: "ARRAY", ArrayElementType: &bigquery.StandardSQLDataType{TypeKind: elem}},
		Value: vals,
	}, nil
}

// scalar is the text BigQuery takes for raw as a value of typ.
func scalar(typ string, raw json.RawMessage) (string, error) {
	if typ == "JSON" {
		var b bytes.Buffer
		err := json.Compact(&b, raw)
		return b.String(), err
	}
	var s string
	switch raw[0] {
	case '"':
		if err := json.Unmarshal(raw, &s); err != nil {
			return "", err
		}
	case '[', '{':
		return "", fmt.Errorf("the value of type %s is an array or object", typ)
	default:
		s = string(raw)
	}
	switch typ {
	case "INT64":
		if _, err := strconv.ParseInt(s, 10, 64); err != nil {
			return "", errors.New("the value is not an INT64")
		}
	case "BYTES":
		if _, err := base64.StdEncoding.DecodeString(s); err != nil {
			return "", errors.New("the value of type BYTES is not base64")
		}
	}
	return s, nil
}
