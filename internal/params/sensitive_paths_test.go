package params

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestSensitivePaths: where a schema's x-sensitive markers are located,
// as JSON pointers ("" for the whole document).
func TestSensitivePaths(t *testing.T) {
	long := strings.Repeat("k", 1100)
	var many strings.Builder
	for i := range 65 {
		if i > 0 {
			many.WriteByte(',')
		}
		fmt.Fprintf(&many, `"f%02d":{"x-sensitive":true}`, i)
	}
	cases := []struct {
		name, schema string
		want         []string
	}{
		{"empty", ``, nil},
		{"null", `null`, nil},
		{"malformed", `{not json`, nil},
		{"not an object", `[1,2]`, nil},
		{"no marker", `{"type":"object","properties":{"a":{"type":"string"}}}`, nil},
		{"top level", `{"properties":{"token":{"type":"string","x-sensitive":true},"day":{"type":"string"}}}`, []string{"/token"}},
		{"nested", `{"properties":{"db":{"type":"object","properties":{"password":{"x-sensitive":true},"host":{}}}}}`, []string{"/db/password"}},
		{"items", `{"properties":{"hosts":{"type":"array","items":{"properties":{"key":{"x-sensitive":true}}}}}}`, []string{"/hosts/*/key"}},
		{"array of arrays", `{"properties":{"m":{"items":{"items":{"x-sensitive":true}}}}}`, []string{"/m/*/*"}},
		{"oneOf member properties", `{"properties":{"auth":{"oneOf":[
			{"properties":{"kind":{"const":"basic"},"secret":{"x-sensitive":true}}},
			{"properties":{"kind":{"const":"none"}}}]}}}`, []string{"/auth/secret"}},
		{"oneOf members union", `{"properties":{"auth":{"oneOf":[
			{"properties":{"a":{"x-sensitive":true}}},
			{"properties":{"b":{"x-sensitive":true}}}]}}}`, []string{"/auth/a", "/auth/b"}},
		{"marker on a oneOf member", `{"properties":{"auth":{"oneOf":[{"type":"string","x-sensitive":true},{"type":"integer"}]}}}`, []string{"/auth"}},
		{"root marker", `{"type":"object","x-sensitive":true,"properties":{"a":{}}}`, []string{""}},
		{"$ref is outside the subset", `{"properties":{"a":{"$ref":"#/properties/b"},"b":{}}}`, []string{""}},
		{"over a limit", `{"properties":{"a":{"enum":[` + strings.Repeat(`1,`, 1000) + `1]}}}`, []string{""}},
		{"refused form", `{"properties":[1]}`, []string{""}},
		{"additionalProperties of /opts", `{"properties":{"opts":{"type":"object","additionalProperties":{"x-sensitive":true}}}}`, []string{"/opts"}},
		{"deep under additionalProperties", `{"properties":{"opts":{"additionalProperties":{"properties":{"k":{"items":{"x-sensitive":true}}}}}}}`, []string{"/opts"}},
		{"root additionalProperties", `{"properties":{"a":{}},"additionalProperties":{"x-sensitive":true}}`, []string{""}},
		{"marker-free additionalProperties", `{"properties":{"opts":{"additionalProperties":{"type":"string"}},"t":{"x-sensitive":true}}}`, []string{"/t"}},
		{"marker not literally true", `{"properties":{"a":{"x-sensitive":"true"},"b":{"x-sensitive":1},"c":{"x-sensitive":false}}}`, nil},
		{"property named x-sensitive", `{"properties":{"x-sensitive":{"type":"boolean"}}}`, nil},
		{"marker-looking data", `{"properties":{"a":{"default":{"x-sensitive":true},"examples":[{"x-sensitive":true}],"x-ui":{"x-sensitive":true}}}}`, nil},
		{"keyword-named properties", `{"properties":{"properties":{"x-sensitive":true},"items":{"properties":{"items":{"x-sensitive":true}}},"$defs":{"x-sensitive":true}}}`,
			[]string{"/$defs", "/items/items", "/properties"}},
		{"parent and child", `{"properties":{"db":{"x-sensitive":true,"properties":{"password":{"x-sensitive":true}}}}}`, []string{"/db"}},
		{"duplicates", `{"properties":{"a":{"oneOf":[{"properties":{"k":{"x-sensitive":true}}},{"properties":{"k":{"x-sensitive":true}}}]}}}`, []string{"/a/k"}},
		{"65 fields", `{"properties":{` + many.String() + `}}`, []string{""}},
		{"path over 1024 bytes", `{"properties":{"` + long + `":{"x-sensitive":true}}}`, []string{""}},
		{"escaped tokens", `{"properties":{"a/b":{"properties":{"c~d":{"x-sensitive":true}}}}}`, []string{"/a~1b/c~0d"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, SensitivePaths([]byte(c.schema)).Pointers())
		})
	}

	// 64 marked fields are within the cap.
	got := SensitivePaths([]byte(`{"properties":{` + many.String()[strings.Index(many.String(), `"f01"`):] + `}}`))
	require.Len(t, got, 64)
	require.False(t, got.Whole())
}

// TestSensitivePathsTopLevelOnly (Review Focus 1): a schema with only
// top-level markers masks the same params as SensitiveKeys.
func TestSensitivePathsTopLevelOnly(t *testing.T) {
	schema := `{"type":"object","properties":{
		"token":{"type":"string","x-sensitive":true},
		"password":{"type":"string","x-sensitive":true},
		"day":{"type":"string"},
		"flag":{"type":"string","x-sensitive":false}}}`
	p := SensitivePaths([]byte(schema))
	require.Equal(t, Paths{{"password"}, {"token"}}, p)
	require.Equal(t, SensitiveKeys(json.RawMessage(schema)), p.TopLevel())

	in := json.RawMessage(`{"token":"abc","n":1.50,"big":12345678901234567890,"password":{"x":1}}`)
	out, err := RedactPaths(in, p, nil)
	require.NoError(t, err)
	old, err := Redact(in, SensitiveKeys(json.RawMessage(schema)))
	require.NoError(t, err)
	require.JSONEq(t, string(old), string(out))
}

func TestPathsHelpers(t *testing.T) {
	var none Paths
	require.False(t, none.Whole())
	require.Nil(t, none.TopLevel())
	require.Nil(t, none.Pointers())
	whole := Paths{{}}
	require.True(t, whole.Whole())
	require.Nil(t, whole.TopLevel())
	require.Equal(t, []string{""}, whole.Pointers())
	require.Equal(t, map[string]bool{"a": true, "b": true}, Paths{{"a", "x"}, {"a", "y"}, {"b"}}.TopLevel())

	for _, p := range []Paths{
		nil,
		{{}},
		{{"a"}},
		{{"a/b", "c~d"}, {"e", "*", "f"}},
		{{"*"}},
		{{"~0/"}, {"~1"}},
	} {
		require.Equal(t, p, PathsFromPointers(p.Pointers()), "%q", p.Pointers())
	}
	require.Equal(t, Paths{{"a/b", "c~d"}}, PathsFromPointers([]string{"/a~1b/c~0d"}))
	require.Equal(t, Paths{{"*"}}, PathsFromPointers([]string{"/~2"}), "a ~2 is the key *, which * stands for")

	// Malformed: whole.
	for _, s := range [][]string{{"a"}, {"/a~"}, {"/a~3"}, {"/ok", "nope"}} {
		require.Equal(t, Paths{{}}, PathsFromPointers(s), "%q", s)
	}
	// Normalized: deduplicated, a path under another dropped, sorted.
	require.Equal(t, Paths{{"a"}, {"b", "c"}}, PathsFromPointers([]string{"/b/c", "/a/x", "/a", "/b/c"}))
	require.Equal(t, Paths{{}}, PathsFromPointers([]string{"/a", ""}))
	require.Nil(t, PathsFromPointers(nil))
}

func TestRedactPaths(t *testing.T) {
	doc := json.RawMessage(`{ "z": 1.0, "db": {"password": "pw", "host":"h", "n": 1e2},
		"hosts": [{"key":"k1","x":12345678901234567890},{"key":{"deep":[1]}},{"other":true}], "a":-0.0 }`)
	cases := []struct {
		name  string
		paths Paths
		want  string
	}{
		{"nested", Paths{{"db", "password"}}, `{ "z": 1.0, "db": {"password": "***", "host":"h", "n": 1e2},
		"hosts": [{"key":"k1","x":12345678901234567890},{"key":{"deep":[1]}},{"other":true}], "a":-0.0 }`},
		{"wildcard", Paths{{"hosts", "*", "key"}}, `{ "z": 1.0, "db": {"password": "pw", "host":"h", "n": 1e2},
		"hosts": [{"key":"***","x":12345678901234567890},{"key":"***"},{"other":true}], "a":-0.0 }`},
		{"whole array", Paths{{"hosts"}, {"z"}}, `{ "z": "***", "db": {"password": "pw", "host":"h", "n": 1e2},
		"hosts": "***", "a":-0.0 }`},
		{"missing", Paths{{"nope"}, {"db", "nope"}, {"hosts", "*", "nope"}, {"hosts", "*", "nope", "x"}}, string(doc)},
		{"whole", Paths{{}}, `"***"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out, err := RedactPaths(doc, c.paths, nil)
			require.NoError(t, err)
			require.Equal(t, c.want, string(out))
		})
	}

	// keep leaves the values it answers true for as written.
	out, err := RedactPaths(doc, Paths{{"hosts", "*", "key"}}, func(raw json.RawMessage) bool { return string(raw) == `"k1"` })
	require.NoError(t, err)
	require.Contains(t, string(out), `[{"key":"k1","x":12345678901234567890},{"key":"***"}`)

	// Nothing to mask: the same bytes.
	out, err = RedactPaths(doc, nil, nil)
	require.NoError(t, err)
	require.Equal(t, string(doc), string(out))
	out, err = RedactPaths(nil, Paths{{"a"}}, nil)
	require.NoError(t, err)
	require.Nil(t, out)

	// Every occurrence of a duplicate key, and keys written with escapes.
	out, err = RedactPaths(json.RawMessage(`{"token":"a","token":"b","\u0074oken":"c","a\/b":"d","a/c":"e"}`), Paths{{"token"}, {"a/b"}}, nil)
	require.NoError(t, err)
	require.Equal(t, `{"token":"***","token":"***","\u0074oken":"***","a\/b":"***","a/c":"e"}`, string(out))

	_, err = RedactPaths(json.RawMessage(`{"a":`), Paths{{"a"}}, nil)
	require.Error(t, err)
	_, err = RedactPaths(json.RawMessage(`{"a":1} x`), Paths{{"a"}}, nil)
	require.Error(t, err)
}

// TestRedactPathsWrongShape: a document that does not have the schema's
// shape does not leak: "*" matches every member of an object, every token
// matches every element of an array, and a scalar where a path has tokens
// left is masked itself. Untouched bytes stay as written.
func TestRedactPathsWrongShape(t *testing.T) {
	cases := []struct {
		name, doc string
		paths     Paths
		want      string
	}{
		{"object where items are", `{"hosts":{"0":{"key":"SECRETVAL","n":1.0}}, "x": 1e2}`, Paths{{"hosts", "*", "key"}},
			`{"hosts":{"0":{"key":"***","n":1.0}}, "x": 1e2}`},
		{"array where properties are", `{"a":["SECRETVAL", {"b":2}], "z":-0.0}`, Paths{{"a", "0"}}, `{"a":["***", "***"], "z":-0.0}`},
		{"scalar where an object is", `{"db":"SECRETVAL", "host": "h"}`, Paths{{"db", "password"}}, `{"db":"***", "host": "h"}`},
		{"null where an object is", `{"db":null,"n":12345678901234567890}`, Paths{{"db", "password"}}, `{"db":"***","n":12345678901234567890}`},
		{"array at a middle token", `{"db":[{"password":"SECRETVAL","host":"h"},{"host":"h2"}], "k": "v"}`, Paths{{"db", "password"}},
			`{"db":["***","***"], "k": "v"}`},
		{"object where nested arrays are", `{"m":{"a":{"b":"SECRETVAL"},"c":["S2",["S3"]]},"o":1.50}`, Paths{{"m", "*", "*"}},
			`{"m":{"a":{"b":"***"},"c":["***","***"]},"o":1.50}`},
		{"scalar root", `"SECRETVAL"`, Paths{{"a", "b"}}, `"***"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out, err := RedactPaths(json.RawMessage(c.doc), c.paths, nil)
			require.NoError(t, err)
			require.Equal(t, c.want, string(out))
		})
	}

	// keep is asked about a scalar masked for its shape.
	var asked []string
	out, err := RedactPaths(json.RawMessage(`{"db":"{{$.pw}}","x":"SECRETVAL"}`), Paths{{"db", "password"}, {"x", "y"}}, func(raw json.RawMessage) bool {
		asked = append(asked, string(raw))
		return string(raw) == `"{{$.pw}}"`
	})
	require.NoError(t, err)
	require.Equal(t, []string{`"{{$.pw}}"`, `"SECRETVAL"`}, asked)
	require.Equal(t, `{"db":"{{$.pw}}","x":"***"}`, string(out))

	require.Equal(t, []json.RawMessage{json.RawMessage(`"SECRETVAL"`)}, ValuesAt(json.RawMessage(`{"db":"SECRETVAL"}`), Paths{{"db", "password"}}))
	require.Equal(t, []json.RawMessage{json.RawMessage(`"S1"`), json.RawMessage(`2`)},
		ValuesAt(json.RawMessage(`{"h":{"0":{"key":"S1"},"1":{"key":2}}}`), Paths{{"h", "*", "key"}}))
}

func TestValuesAt(t *testing.T) {
	doc := json.RawMessage(`{"hosts":[{"key":"k1"},{"key": {"a" : 1}},{}],"t":1.50}`)
	require.Equal(t, []json.RawMessage{json.RawMessage(`"k1"`), json.RawMessage(`{"a" : 1}`), json.RawMessage(`1.50`)},
		ValuesAt(doc, Paths{{"t"}, {"hosts", "*", "key"}}))
	require.Equal(t, []json.RawMessage{doc}, ValuesAt(doc, Paths{{}}))
	require.Nil(t, ValuesAt(doc, Paths{{"nope"}}))
	require.Nil(t, ValuesAt(doc, nil))
	require.Nil(t, ValuesAt(json.RawMessage(`{`), Paths{{"a"}}))
}

// TestEffectiveHidesNestedSensitive: a validation error at or below a
// nested sensitive location is one hidden error at that location.
func TestEffectiveHidesNestedSensitive(t *testing.T) {
	const secret = "s3cr3t-Value_42"
	schema := `{"type":"object","properties":{
		"db":{"type":"object","properties":{"password":{"type":"string","pattern":"^x","x-sensitive":true},"host":{"type":"string","pattern":"^h"}}},
		"hosts":{"type":"array","items":{"type":"object","properties":{"key":{"type":"object","x-sensitive":true,"properties":{"v":{"enum":["a"]}}}}}}}}`
	_, err := Effective([]byte(schema), []byte(`{"db":{"password":"`+secret+`","host":"nope"},"hosts":[{"key":{"v":"`+secret+`"}}]}`))
	require.Error(t, err)
	msg := err.Error()
	require.NotContains(t, msg, "s3cr3t")
	require.Contains(t, msg, "at '/db/password': does not match the schema (value hidden)")
	require.Contains(t, msg, "at '/hosts/0/key': does not match the schema (value hidden)")
	require.NotContains(t, msg, "/hosts/0/key/v")
	require.Contains(t, msg, `at '/db/host': 'nope' does not match pattern '^h'`)

	// A whole-document location hides everything, at the root.
	_, err = Effective([]byte(`{"type":"object","properties":{"a":{}},"additionalProperties":{"type":"string","pattern":"^x","x-sensitive":true}}`),
		[]byte(`{"b":"`+secret+`"}`))
	require.Error(t, err)
	require.NotContains(t, err.Error(), "s3cr3t")
	require.Equal(t, "params do not match the pipeline's params schema: at '': does not match the schema (value hidden)", err.Error())

	// Params not of the schema's shape: an error at a scalar where the
	// sensitive location goes deeper, or at an element of an array where
	// an object is, is hidden there.
	shape := `{"type":"object","properties":{"db":{"type":["object","string","array"],"items":{"type":"string","pattern":"^x"},
		"pattern":"^x","properties":{"password":{"x-sensitive":true}}}}}`
	_, err = Effective([]byte(shape), []byte(`{"db":"`+secret+`"}`))
	require.Error(t, err)
	require.NotContains(t, err.Error(), "s3cr3t")
	require.Contains(t, err.Error(), "at '/db': does not match the schema (value hidden)")
	_, err = Effective([]byte(shape), []byte(`{"db":["`+secret+`"]}`))
	require.Error(t, err)
	require.NotContains(t, err.Error(), "s3cr3t")
	require.Contains(t, err.Error(), "at '/db/0': does not match the schema (value hidden)")
}

// sensitiveCase is one case of testdata/sensitive_cases.json, which the
// web form's test reads too: the schema, the pointers SensitivePaths
// gives, and the pointers the form marks sensitive.
type sensitiveCase struct {
	Name      string          `json:"name"`
	Schema    json.RawMessage `json:"schema"`
	Pointers  []string        `json:"pointers"`
	FormMarks []string        `json:"formMarks"`
}

// TestSensitiveCasesAgreeWithForm: Go never masks less than the form
// marks (each form mark is at or below a Go path).
func TestSensitiveCasesAgreeWithForm(t *testing.T) {
	data, err := os.ReadFile("testdata/sensitive_cases.json")
	require.NoError(t, err)
	var cases []sensitiveCase
	require.NoError(t, json.Unmarshal(data, &cases))
	require.GreaterOrEqual(t, len(cases), 12)
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			require.NoError(t, CheckSchema(c.Schema), "the shared cases are inside the subset")
			got := SensitivePaths(c.Schema)
			want := c.Pointers
			if len(want) == 0 {
				want = nil
			}
			require.Equal(t, want, got.Pointers())
			for _, m := range c.FormMarks {
				mark := PathsFromPointers([]string{m})
				require.True(t, covered(got, mark[0]), "form mark %q not covered by %q", m, got.Pointers())
			}
		})
	}
}

// covered reports whether loc is at or below a path of p ("*" in either
// matching any token of the other).
func covered(p Paths, loc []string) bool {
	for _, path := range p {
		if len(path) > len(loc) {
			continue
		}
		ok := true
		for i, tok := range path {
			if tok != loc[i] && tok != "*" && loc[i] != "*" {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}
