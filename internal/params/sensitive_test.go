package params

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// SensitiveKeys is the names of the top-level params whose property in
// the params schema has "x-sensitive": true (the JSON literal true only),
// as the console found them before markers were located at any depth
// (SensitivePaths); kept as the oracle of TestSensitivePathsTopLevelOnly.
// A missing or malformed schema yields no keys.
func SensitiveKeys(schema json.RawMessage) map[string]bool {
	if len(schema) == 0 {
		return nil
	}
	var s struct {
		Properties map[string]json.RawMessage `json:"properties"`
	}
	if err := json.Unmarshal(schema, &s); err != nil {
		return nil
	}
	var out map[string]bool
	for k, raw := range s.Properties {
		var p struct {
			XSensitive json.RawMessage `json:"x-sensitive"`
		}
		if json.Unmarshal(raw, &p) != nil || string(p.XSensitive) != "true" {
			continue
		}
		if out == nil {
			out = make(map[string]bool)
		}
		out[k] = true
	}
	return out
}

// Redact is params, a JSON object, with the values of keys written as
// Masked, as run history masked them before RedactPaths; kept as the
// oracle of TestSensitivePathsTopLevelOnly.
func Redact(params json.RawMessage, keys map[string]bool) (json.RawMessage, error) {
	if len(params) == 0 || len(keys) == 0 {
		return params, nil
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(params, &m); err != nil {
		return nil, err
	}
	if m == nil {
		return nil, errors.New("params are not a JSON object")
	}
	masked, _ := json.Marshal(Masked)
	changed := false
	for k := range keys {
		if _, ok := m[k]; ok {
			m[k] = masked
			changed = true
		}
	}
	if !changed {
		return params, nil
	}
	return json.Marshal(m)
}

// TestEffectiveHidesSensitiveValues: a validation error of an x-sensitive
// param says where and that it does not match, never the value; errors of
// other params keep their detail.
func TestEffectiveHidesSensitiveValues(t *testing.T) {
	const secret = "s3cr3t-Value_42"
	cases := []struct{ name, prop, value string }{
		{"pattern", `{"type":"string","pattern":"^x"}`, `"` + secret + `"`},
		{"enum", `{"enum":["a","b"]}`, `"` + secret + `"`},
		{"const", `{"const":"a"}`, `"` + secret + `"`},
		{"minLength", `{"type":"string","minLength":100}`, `"` + secret + `"`},
		{"type", `{"type":"integer"}`, `"` + secret + `"`},
		{"nested", `{"type":"object","properties":{"k":{"type":"string","pattern":"^x"}}}`, `{"k":"` + secret + `"}`},
		{"oneOf", `{"oneOf":[{"type":"string","pattern":"^x"},{"type":"string","maxLength":2}]}`, `"` + secret + `"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			schema := `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{
				"token":` + c.prop[:len(c.prop)-1] + `,"x-sensitive":true},
				"day":{"type":"string","pattern":"^2"}}}`
			_, err := Effective([]byte(schema), []byte(`{"token":`+c.value+`,"day":"nope"}`))
			require.Error(t, err)
			msg := err.Error()
			require.NotContains(t, msg, secret)
			require.NotContains(t, msg, "s3cr3t")
			require.Contains(t, msg, "at '/token': does not match the schema (value hidden)")
			require.Equal(t, 1, strings.Count(msg, "/token"), msg)
			require.Contains(t, msg, `at '/day': 'nope' does not match pattern '^2'`, "other params keep their detail")
		})
	}

	// Without the marker, the detail stays.
	_, err := Effective([]byte(`{"type":"object","properties":{"token":{"type":"string","pattern":"^x"}}}`),
		[]byte(`{"token":"`+secret+`"}`))
	require.ErrorContains(t, err, secret)
}
