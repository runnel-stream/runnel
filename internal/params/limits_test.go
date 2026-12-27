package params

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6/kind"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"
)

// names is a JSON array of n distinct strings.
func names(n int) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = fmt.Sprintf(`"n%04d"`, i)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

// numbers is a JSON array of n distinct numbers.
func numbers(n int) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = fmt.Sprint(i)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

// branches is a JSON array of n copies of the schema s.
func branches(n int, s string) string {
	return "[" + strings.TrimSuffix(strings.Repeat(s+",", n), ",") + "]"
}

// nestSchema is a schema nested levels deep through items.
func nestSchema(levels int) string {
	return strings.Repeat(`{"items":`, levels-1) + `{}` + strings.Repeat("}", levels-1)
}

// nestObject is an object nested levels deep through the key a.
func nestObject(levels int) string {
	return strings.Repeat(`{"a":`, levels-1) + `{}` + strings.Repeat("}", levels-1)
}

// padded is `{"description":"xxx…"}`, n bytes long.
func padded(n int) string {
	return `{"description":"` + strings.Repeat("x", n-18) + `"}`
}

// TestCheckSchema: each limit at its boundary, a list limit counted per
// keyword where a schema is expected, and nothing refused that the
// decoder would refuse later.
func TestCheckSchema(t *testing.T) {
	const (
		tooLarge    = "schema is larger than 64 KiB"
		tooDeep     = "schema nests more than 32 deep"
		tooMany     = "schema holds more than 5000 values"
		tooRequired = "schema has a required list of more than 100 names"
		tooEnum     = "schema has an enum of more than 1000 entries"
		tooBranches = "schema has more than 32 members in one oneOf"
	)
	require.Len(t, padded(100), 100)
	cases := []struct {
		name, schema, want string
	}{
		{"empty", ``, ""},
		{"blank", ` `, ""},
		{"null", `null`, ""},
		{"bytes at the limit", padded(64 << 10), ""},
		{"bytes over", padded(64<<10 + 1), tooLarge},
		{"depth at the limit", nestSchema(32), ""},
		{"depth over", nestSchema(33), tooDeep},
		// The object and the array are two of the values.
		{"values at the limit", `{"default":` + numbers(4998) + `}`, ""},
		{"values over", `{"default":` + numbers(4999) + `}`, tooMany},

		{"required at the limit", `{"required":` + names(100) + `}`, ""},
		{"required over", `{"required":` + names(101) + `}`, tooRequired},
		{"required over under items", `{"items":{"required":` + names(101) + `}}`, tooRequired},
		{"required per list", `{"required":` + names(100) + `,"properties":{"a":{"required":` + names(100) + `},"b":{"required":` + names(100) + `}}}`, ""},
		{"enum at the limit", `{"enum":` + numbers(1000) + `}`, ""},
		{"enum over", `{"enum":` + numbers(1001) + `}`, tooEnum},
		{"enum over in a oneOf member", `{"oneOf":[{"enum":` + numbers(1001) + `}]}`, tooEnum},
		{"enum per list", `{"properties":{"a":{"enum":` + numbers(1000) + `},"b":{"enum":` + numbers(1000) + `}}}`, ""},
		{"oneOf at the limit", `{"oneOf":` + branches(32, `{}`) + `}`, ""},
		{"oneOf over", `{"oneOf":` + branches(33, `{}`) + `}`, tooBranches},
		{"oneOf per list", `{"oneOf":` + branches(32, `{"items":{"oneOf":`+branches(32, `{}`)+`}}`) + `}`, ""},
		{"oneOf over under a member", `{"oneOf":[{"properties":{"a":{"oneOf":` + branches(33, `{}`) + `}}}]}`, tooBranches},

		// A property named required or enum is a schema, not a list; a
		// list inside it counts.
		{"properties named required and enum", `{"properties":{"required":{"type":"string"},"enum":{"required":` + names(100) + `}}}`, ""},
		{"a list inside a property named enum", `{"properties":{"enum":{"enum":` + numbers(1001) + `}}}`, tooEnum},
		// Where no schema is expected, a key is data.
		{"required inside a default", `{"default":{"required":` + names(101) + `}}`, ""},
		{"enum inside examples", `{"examples":[{"enum":` + numbers(1001) + `}]}`, ""},
		{"oneOf inside a const", `{"const":{"oneOf":` + branches(33, `{}`) + `}}`, ""},

		// Every place a schema is expected.
		{"under additionalProperties", `{"additionalProperties":{"required":` + names(101) + `}}`, tooRequired},
		{"under a property", `{"properties":{"a":{"required":` + names(101) + `}}}`, tooRequired},
		{"under a oneOf member", `{"oneOf":[{"required":` + names(101) + `}]}`, tooRequired},

		// Not JSON: the decoder refuses it later.
		{"not JSON", `{"required":` + names(101), ""},
		{"not JSON either", `{"type":`, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := CheckSchema([]byte(c.schema))
			if c.want == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, c.want)
		})
	}
	require.NoError(t, CheckSchema(nil))
}

// TestCheckSchemaNumbersAndNames: every number a schema holds has the
// config number limits, judged on its text as written, wherever it is; and
// every object member's name, and every name in a required list, is at
// most MaxSchemaNameBytes as a JSON Pointer writes it (~ and / count
// twice), wherever it is. A name is measured decoded: an escape counts
// what it decodes to.
func TestCheckSchemaNumbersAndNames(t *testing.T) {
	const (
		bigNumber = "schema has a number longer than 64 characters or with an exponent over 400"
		longName  = "schema has a name longer than 64 bytes"
	)
	n64 := "1." + strings.Repeat("5", 62) // 64 characters
	n65 := n64 + "5"
	require.Len(t, n64, MaxConfigNumberBytes)
	a64, a65 := strings.Repeat("a", 64), strings.Repeat("a", 65)
	tilde64 := strings.Repeat("~", 31) + "ab" // 31 x 2 + 2
	tilde65 := strings.Repeat("~", 32) + "a"
	slash64 := strings.Repeat("/", 31) + "ab"
	slash65 := strings.Repeat("/", 32) + "a"
	cases := []struct {
		name, schema, want string
	}{
		{"number of 64 characters", `{"minimum":` + n64 + `}`, ""},
		{"number of 65 characters", `{"minimum":` + n65 + `}`, bigNumber},
		{"exponent 400", `{"minimum":1e400,"maximum":-1E-400,"multipleOf":1e+400}`, ""},
		{"exponent 401", `{"minimum":1e401}`, bigNumber},
		{"negative exponent 401", `{"minimum":1e-401}`, bigNumber},
		{"exponent with leading zeros counts by value", `{"minimum":1e0400}`, ""},
		{"the review's minimum", `{"type":"object","additionalProperties":{"minimum":1e1000000}}`, bigNumber},
		{"in multipleOf", `{"multipleOf":` + n65 + `}`, bigNumber},
		{"in exclusiveMaximum", `{"exclusiveMaximum":1e401}`, bigNumber},
		{"in a count", `{"maxLength":1e401}`, bigNumber},
		{"in const", `{"const":` + n65 + `}`, bigNumber},
		{"inside a const object", `{"const":{"a":[1e401]}}`, bigNumber},
		{"in enum", `{"enum":[1,` + n65 + `]}`, bigNumber},
		{"in default", `{"default":1e401}`, bigNumber},
		{"in examples", `{"examples":[{"a":1e401}]}`, bigNumber},
		{"in an annotation", `{"x-note":{"n":1e401}}`, bigNumber},
		{"in a property's schema", `{"properties":{"a":{"maximum":` + n65 + `}}}`, bigNumber},
		{"a long number in a string is text", `{"default":"` + n65 + `e1000000"}`, ""},

		{"property name of 64 bytes", `{"properties":{"` + a64 + `":{}}}`, ""},
		{"property name of 65 bytes", `{"properties":{"` + a65 + `":{}}}`, longName},
		{"~ counts twice, at the limit", `{"properties":{"` + tilde64 + `":{}}}`, ""},
		{"~ counts twice, over", `{"properties":{"` + tilde65 + `":{}}}`, longName},
		{"/ counts twice, at the limit", `{"properties":{"` + slash64 + `":{}}}`, ""},
		{"/ counts twice, over", `{"properties":{"` + slash65 + `":{}}}`, longName},
		{"escaped ~ counts what it decodes to", `{"properties":{"` + strings.Repeat(`~`, 32) + `":{}}}`, ""},
		{"escaped a counts one byte", `{"properties":{"` + strings.Repeat(`a`, 64) + `":{}}}`, ""},
		{"multi-byte characters count their bytes", `{"properties":{"` + strings.Repeat("é", 32) + `":{}}}`, ""},
		{"multi-byte characters over", `{"properties":{"` + strings.Repeat("é", 32) + `a":{}}}`, longName},
		{"deep property name", `{"properties":{"a":{"items":{"properties":{"` + a65 + `":{}}}}}}`, longName},
		{"key inside a const", `{"const":{"a":{"` + a65 + `":1}}}`, longName},
		{"key inside a default", `{"default":{"` + tilde65 + `":1}}`, longName},
		{"key inside examples", `{"examples":[{"` + a65 + `":1}]}`, longName},
		{"key inside an annotation", `{"x-note":{"` + a65 + `":1}}`, longName},
		{"annotation keyword itself", `{"x-` + a65 + `":1}`, longName},
		{"required name of 64 bytes", `{"required":["` + a64 + `","` + tilde64 + `"]}`, ""},
		{"required name of 65 bytes", `{"required":["a","` + a65 + `"]}`, longName},
		{"required name with ~ over", `{"required":["` + tilde65 + `"]}`, longName},
		{"required name under items", `{"items":{"required":["` + slash65 + `"]}}`, longName},
		{"a long string value is not a name", `{"default":"` + a65 + `","enum":["` + a65 + `"],"const":"` + a65 + `"}`, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := CheckSchema([]byte(c.schema))
			if c.want == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, c.want)
		})
	}

	// The review's shapes, refused before anything is compiled or checked.
	names := func(ch string, depth, length, children int) string {
		props := make([]string, children)
		for i := range props {
			props[i] = fmt.Sprintf(`"%x":{"minLength":1}`, i)
		}
		s := `{"properties":{` + strings.Join(props, ",") + `}}`
		for i := range depth {
			s = fmt.Sprintf(`{"properties":{"%s%d":%s}}`, strings.Repeat(ch, length), i, s)
		}
		return s
	}
	members := func(n int, v string) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = fmt.Sprintf(`"%d":%s`, i, v)
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	for _, c := range []struct{ schema, doc, want string }{
		{`{"type":"object","additionalProperties":{"minimum":1e1000000}}`, members(1000, "1"), bigNumber},
		{`{"type":"object","additionalProperties":{"multipleOf":1e1000000}}`, members(9000, "1.5"), bigNumber},
		{names("~", 8, 4000, 1320), `{}`, longName},
	} {
		_, err := ValidateConfig([]byte(c.schema), []byte(c.doc))
		require.EqualError(t, err, c.want)
		require.EqualError(t, CheckRenderedConfig([]byte(c.schema), nil, []byte(c.doc)), "the image's config schema is over a limit: "+c.want)
		_, err = Effective([]byte(c.schema), []byte(c.doc))
		require.EqualError(t, err, "the pipeline's params schema is over a limit: "+c.want)
	}
}

// refusedKeyword is CheckSchema's error for the keyword k outside the subset.
func refusedKeyword(k string) string {
	return `schema uses the keyword "` + k + `", which is not allowed`
}

// badForm is CheckSchema's error for the keyword k in a form outside the
// subset.
func badForm(k string) string {
	return `schema uses the keyword "` + k + `" in a form that is not allowed`
}

// TestCheckSchemaSubset: every keyword of the subset passes, at every
// schema position; any other keyword is refused by name, a key that is
// not a plain name without it; a key where no schema is expected is data.
func TestCheckSchemaSubset(t *testing.T) {
	all := `{"$schema":"https://json-schema.org/draft/2020-12/schema",` +
		`"title":"t","description":"d","default":{},"examples":[{}],"$comment":"c",` +
		`"deprecated":false,"readOnly":false,"writeOnly":false,"x-runnel-editor":"python","x-sensitive":true,` +
		`"type":["object","array","string","number"],"enum":[{"a":1},"a",1,true,null],"const":{"a":1},` +
		`"properties":{"p":{"type":"string","minLength":1,"maxLength":9,"pattern":"^a","format":"email"},` +
		`"n":{"type":"number","minimum":0,"maximum":9,"exclusiveMinimum":-1,"exclusiveMaximum":10,"multipleOf":0.5},` +
		`"b":true,"f":false},` +
		`"required":["p"],"additionalProperties":{"type":"integer"},"minProperties":1,"maxProperties":9,` +
		`"items":{"oneOf":[{"type":"string"},{"properties":{"o":{"oneOf":[{},true]}}}]},` +
		`"minItems":1,"maxItems":9,"uniqueItems":true,` +
		`"oneOf":[{"title":"a","additionalProperties":false},{"items":true}]}`
	// enum holds an object: enum's entries are scalars only.
	require.EqualError(t, CheckSchema([]byte(all)), badForm("enum"))
	all = strings.Replace(all, `"enum":[{"a":1},"a",1,true,null]`, `"enum":["a",1,true,null]`, 1)
	// A oneOf member is an object: a boolean is not allowed.
	require.EqualError(t, CheckSchema([]byte(all)), badForm("oneOf"))
	all = strings.Replace(all, `{"oneOf":[{},true]}`, `{"oneOf":[{},{"x-y":1}]}`, 1)
	require.NoError(t, CheckSchema([]byte(all)))
	_, err := ValidateConfig([]byte(all), []byte(`{}`))
	require.NoError(t, err)

	refused := []string{"$ref", "$defs", "definitions", "$id", "id", "$anchor", "$dynamicRef", "$dynamicAnchor",
		"$recursiveRef", "$recursiveAnchor", "$vocabulary", "allOf", "anyOf", "not", "if", "then", "else",
		"patternProperties", "dependentRequired", "dependentSchemas", "dependencies", "prefixItems",
		"additionalItems", "contains", "minContains", "maxContains", "propertyNames", "unevaluatedProperties",
		"unevaluatedItems", "contentSchema", "contentEncoding", "contentMediaType", "foo", "X-upper"}
	for _, k := range refused {
		for _, where := range []string{`%s`, `{"properties":{"a":%s}}`, `{"items":%s}`,
			`{"additionalProperties":%s}`, `{"oneOf":[%s]}`, `{"items":{"oneOf":[{"properties":{"a":%s}}]}}`} {
			s := fmt.Sprintf(where, `{"type":"string",`+fmt.Sprintf("%q", k)+`:{}}`)
			require.EqualError(t, CheckSchema([]byte(s)), refusedKeyword(k), s)
		}
	}
	// $schema is allowed at the root only, and is a string there.
	require.EqualError(t, CheckSchema([]byte(`{"items":{"$schema":"https://json-schema.org/draft/2020-12/schema"}}`)), refusedKeyword("$schema"))
	require.EqualError(t, CheckSchema([]byte(`{"$schema":1}`)), badForm("$schema"))
	// Its value is the 2020-12 metaschema's identifier: an older draft
	// asserts format, which a check could not bound.
	require.NoError(t, CheckSchema([]byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema#"}`)))
	for _, v := range []string{"http://json-schema.org/draft-07/schema#", "http://json-schema.org/draft-04/schema#",
		"https://json-schema.org/draft/2019-09/schema", "http://json-schema.org/draft/2020-12/schema",
		"https://json-schema.org/draft/2020-12/schema##", "runnel:params-schema.json", ""} {
		require.EqualError(t, CheckSchema([]byte(`{"$schema":`+fmt.Sprintf("%q", v)+`}`)), badForm("$schema"), v)
	}
	// A key that is not a plain name of at most 40 bytes is not printed.
	for _, k := range []string{`a"b`, strings.Repeat("k", 41), "a b", "ключ", ""} {
		s := `{"properties":{"a":{` + fmt.Sprintf("%q", k) + `:1}}}`
		require.EqualError(t, CheckSchema([]byte(s)), "schema uses a keyword that is not allowed", s)
	}
	require.EqualError(t, CheckSchema([]byte(`{"`+strings.Repeat("k", 40)+`":1}`)), refusedKeyword(strings.Repeat("k", 40)))
	// Where no schema is expected, a key is data: a property named after
	// a keyword, and anything inside default, examples, const and enum.
	for _, s := range []string{
		`{"properties":{"$ref":{"type":"string"},"anyOf":{},"$id":true,"foo":{}}}`,
		`{"required":["$ref","anyOf"]}`,
		`{"default":{"$ref":"#","$id":"urn:x","anyOf":[]},"examples":[{"$dynamicRef":"#x"}],"const":{"$ref":"y"}}`,
		`{"enum":["$ref","anyOf"]}`,
		`{"x-anything":{"$ref":"#","anyOf":[{"not":{}}]}}`,
	} {
		require.NoError(t, CheckSchema([]byte(s)), s)
	}

	// Each keyword whose value holds schemas or names has one form.
	forms := []struct{ keyword, schema string }{
		{"properties", `{"properties":[]}`},
		{"properties", `{"properties":{"a":1}}`},
		{"properties", `{"properties":{"a":[]}}`},
		{"items", `{"items":[{}]}`},
		{"items", `{"items":"x"}`},
		{"additionalProperties", `{"additionalProperties":1}`},
		{"additionalProperties", `{"additionalProperties":[]}`},
		{"oneOf", `{"oneOf":[]}`},
		{"oneOf", `{"oneOf":{}}`},
		{"oneOf", `{"oneOf":[true]}`},
		{"oneOf", `{"oneOf":[{},1]}`},
		{"required", `{"required":"a"}`},
		{"required", `{"required":["a",1]}`},
		{"enum", `{"enum":[]}`},
		{"enum", `{"enum":"a"}`},
		{"enum", `{"enum":["a",[1]]}`},
		{"type", `{"type":1}`},
		{"type", `{"type":["string",1]}`},
		{"type", `{"type":{}}`},
		// A oneOf member holds no oneOf of its own: one location, one
		// oneOf. Under a member's properties or items is another location.
		{"oneOf", `{"oneOf":[{"oneOf":[{},{}]}]}`},
		{"oneOf", `{"items":{"oneOf":[{},{"oneOf":[{}]}]}}`},
	}
	for _, c := range forms {
		require.EqualError(t, CheckSchema([]byte(c.schema)), badForm(c.keyword), c.schema)
	}
	require.NoError(t, CheckSchema([]byte(`{"oneOf":[{"properties":{"a":{"oneOf":[{}]}}},{"items":{"oneOf":[{}]}}]}`)))

	// The checks call a schema outside the subset invalid.
	ref := []byte(`{"$ref":"#"}`)
	_, err = Effective(ref, []byte(`{}`))
	require.EqualError(t, err, "the pipeline's params schema is invalid: "+refusedKeyword("$ref"))
	_, err = ValidateConfig(ref, []byte(`{}`))
	require.EqualError(t, err, "invalid schema: "+refusedKeyword("$ref"))
	require.EqualError(t, CheckRenderedConfig(ref, nil, []byte(`{}`)), "invalid schema: "+refusedKeyword("$ref"))
}

// TestCheckParamsShape: the config limits applied to run params, each at
// its boundary.
func TestCheckParamsShape(t *testing.T) {
	const (
		tooLarge  = "params are larger than 256 KiB"
		tooDeep   = "params nest objects and arrays more than 32 deep"
		tooMany   = "params hold more than 10000 values"
		keyLong   = "params have a key longer than 256 bytes"
		numberBig = "params have a number longer than 64 bytes or with an exponent over 400"
	)
	fill := func(n int) string { // {"s":"xxx…"}, n bytes long
		return `{"s":"` + strings.Repeat("x", n-8) + `"}`
	}
	cases := []struct {
		name, params, want string
	}{
		{"empty", ``, ""},
		{"null", `null`, ""},
		{"bytes at the limit", fill(256 << 10), ""},
		{"bytes over", fill(256<<10 + 1), tooLarge},
		{"depth at the limit", nestObject(32), ""},
		{"depth over", nestObject(33), tooDeep},
		{"values at the limit", `{"a":` + numbers(9998) + `}`, ""},
		{"values over", `{"a":` + numbers(9999) + `}`, tooMany},
		{"key at the limit", `{"` + strings.Repeat("k", 256) + `":1}`, ""},
		{"key over", `{"` + strings.Repeat("k", 257) + `":1}`, keyLong},
		{"number at the limit", `{"n":` + strings.Repeat("9", 64) + `}`, ""},
		{"number over", `{"n":` + strings.Repeat("9", 65) + `}`, numberBig},
		{"exponent at the limit", `{"n":1e400}`, ""},
		{"exponent over", `{"n":1e401}`, numberBig},
		{"not JSON", `{"a":`, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := CheckParamsShape([]byte(c.params))
			if c.want == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, c.want)
		})
	}
}

// overLimitSchema is over the required limit and also not a valid schema
// (minLength "x"): a check before compiling names the limit.
var overLimitSchema = `{"minLength":"x","required":` + names(101) + `}`

// TestEffectiveLimits: params over a config limit are refused first, as
// CheckParamsShape says; then a params schema over a schema limit, before
// it is compiled.
func TestEffectiveLimits(t *testing.T) {
	_, err := Effective([]byte(`{"minLength":"x"}`), []byte(nestObject(33)))
	require.EqualError(t, err, "params nest objects and arrays more than 32 deep")
	_, err = Effective([]byte(overLimitSchema), []byte(nestObject(33)))
	require.EqualError(t, err, "params nest objects and arrays more than 32 deep")

	_, err = Effective([]byte(overLimitSchema), []byte(`{}`))
	require.EqualError(t, err, "the pipeline's params schema is over a limit: schema has a required list of more than 100 names")
	_, err = Effective([]byte(`{"minLength":"x"}`), []byte(`{}`))
	require.ErrorContains(t, err, "the pipeline's params schema is invalid")
}

// TestCheckRenderedConfigLimits: a config schema over a schema limit is
// refused before it is compiled, and the rendered config has the wider
// rendered limits: a param rendered whole may take it past the config
// depth of 32, up to 48 (Review Focus 4: depth 40 starts).
func TestCheckRenderedConfigLimits(t *testing.T) {
	err := CheckRenderedConfig([]byte(overLimitSchema), nil, []byte(`{}`))
	require.EqualError(t, err, "the image's config schema is over a limit: schema has a required list of more than 100 names")

	schema := []byte(`{"type":"object","properties":{"a":{"type":"object"}}}`)
	require.NoError(t, CheckRenderedConfig(schema, []byte(`{"a":"{{$.deep}}"}`), []byte(nestObject(40))))
	require.NoError(t, CheckRenderedConfig(schema, nil, []byte(nestObject(48))))
	require.EqualError(t, CheckRenderedConfig(schema, nil, []byte(nestObject(49))),
		"config, after params are rendered, nests objects and arrays more than 48 deep")

	// The limits come first, whatever the schema.
	for _, none := range []string{``, `null`} {
		require.EqualError(t, CheckRenderedConfig([]byte(none), nil, []byte(nestObject(49))),
			"config, after params are rendered, nests objects and arrays more than 48 deep")
	}

	fill := func(n int) string { return `{"s":"` + strings.Repeat("x", n-8) + `"}` }
	require.NoError(t, CheckRenderedConfig(schema, nil, []byte(fill(512<<10))))
	require.EqualError(t, CheckRenderedConfig(schema, nil, []byte(fill(512<<10+1))),
		"config, after params are rendered, is larger than 512 KiB")
	require.NoError(t, CheckRenderedConfig([]byte(`{}`), nil, []byte(`{"a":`+numbers(19998)+`}`)))
	require.EqualError(t, CheckRenderedConfig([]byte(`{}`), nil, []byte(`{"a":`+numbers(19999)+`}`)),
		"config, after params are rendered, holds more than 20000 values")
	require.EqualError(t, CheckRenderedConfig([]byte(`{}`), nil, []byte(`{"`+strings.Repeat("k", 257)+`":1}`)),
		"config, after params are rendered, has a key longer than 256 bytes")
	require.EqualError(t, CheckRenderedConfig([]byte(`{}`), nil, []byte(`{"n":1e401}`)),
		"config, after params are rendered, has a number longer than 64 bytes or with an exponent over 400")
}

// TestValidateConfigSchemaLimits: a config schema over a schema limit is
// refused before it is compiled, as the second result.
func TestValidateConfigSchemaLimits(t *testing.T) {
	errs, err := ValidateConfig([]byte(overLimitSchema), []byte(`{}`))
	require.EqualError(t, err, "schema has a required list of more than 100 names")
	require.Nil(t, errs)
	_, err = ValidateConfig([]byte(`{"minLength":"x"}`), []byte(`{}`))
	require.ErrorContains(t, err, "invalid schema")
}

// weightOf is schemaWeight of the schema text s.
func weightOf(t *testing.T, s string) int {
	t.Helper()
	doc, err := decode([]byte(s))
	require.NoError(t, err)
	return schemaWeight(doc)
}

// costOf is the cost schemaCheck finds for the schema text s, which must
// be inside the limits.
func costOf(t *testing.T, s string) schemaCost {
	t.Helper()
	c, err := schemaCheck([]byte(s))
	require.NoError(t, err)
	return c
}

// class64 is the largest class ASCII holds, 64 ranges: the code points
// 1, 3, … 127, as escapes where they are not printable or are special.
var class64 = func() string {
	var b strings.Builder
	b.WriteString("[")
	for r := 1; r < 128; r += 2 {
		if r < 0x20 || r == 0x7f || strings.ContainsRune(`\]^-`, rune(r)) {
			fmt.Fprintf(&b, `\x%02x`, r)
		} else {
			b.WriteRune(rune(r))
		}
	}
	return b.String() + "]"
}()

// TestCheckSchemaPatterns: a pattern is a string of at most 256 bytes
// that Go's regexp parses (as the library compiles it), of at most 1000
// instructions; a schema's patterns hold at most 20,000 together.
func TestCheckSchemaPatterns(t *testing.T) {
	const (
		tooLong    = "schema has a pattern longer than 256 bytes"
		invalid    = "schema has a pattern that is not a valid regular expression"
		tooComplex = "schema has a pattern that is too complex"
		tooMany    = "schema's patterns are too complex together"
	)
	pat := func(p string) string { return `{"type":"string","pattern":` + fmt.Sprintf("%q", p) + `}` }
	require.NoError(t, CheckSchema([]byte(pat(strings.Repeat("a", 256)))))
	require.EqualError(t, CheckSchema([]byte(pat(strings.Repeat("a", 257)))), tooLong)
	require.EqualError(t, CheckSchema([]byte(`{"properties":{"a":`+pat(strings.Repeat("a", 257))+`}}`)), tooLong)
	for _, p := range []string{`(`, `a**`, `[z-a]`, `\8`, `x{1001}`, `(a{100}){100}`} {
		require.EqualError(t, CheckSchema([]byte(pat(p))), invalid, p)
	}
	require.EqualError(t, CheckSchema([]byte(`{"pattern":1}`)), badForm("pattern"))
	// A character class counts twice, and holds at most 64 ranges.
	require.Equal(t, 4, patternInst(`[a-b]`))
	require.Equal(t, 999, patternInst(class64+`{498}\x00`))
	require.NoError(t, CheckSchema([]byte(pat(class64+`{498}\x00`))))
	require.Equal(t, 4, patternInst(class64))
	require.NoError(t, CheckSchema([]byte(pat(class64))))
	// Its complement, 65 ranges: 0, 2, … 126, and 128 up.
	require.EqualError(t, CheckSchema([]byte(pat("[^"+class64[1:]))), tooComplex)
	// .{997}\x00 compiles to 1000 instructions, .{998}\x00 to 1001.
	require.Equal(t, 1000, patternInst(`.{997}\x00`))
	require.NoError(t, CheckSchema([]byte(pat(`.{997}\x00`))))
	require.EqualError(t, CheckSchema([]byte(pat(`.{998}\x00`))), tooComplex)
	// The reviewer's 39-byte pattern of 5002 instructions.
	require.EqualError(t, CheckSchema([]byte(pat(strings.Repeat(`.{1000}`, 5)+`\x00`))), tooComplex)
	// Every pattern of the schema counts, wherever it is.
	props := func(n int) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = fmt.Sprintf(`"p%d":%s`, i, pat(`.{997}\x00`))
		}
		return `{"properties":{` + strings.Join(parts, ",") + `}}`
	}
	require.NoError(t, CheckSchema([]byte(props(20))))
	require.EqualError(t, CheckSchema([]byte(props(21))), tooMany)
	// A pattern where no schema is expected is data.
	require.NoError(t, CheckSchema([]byte(`{"default":{"pattern":"("},"properties":{"pattern":{"type":"string"}}}`)))
	// Each check names the limit, and an invalid pattern is an invalid schema.
	_, err := Effective([]byte(pat(`.{998}\x00`)), []byte(`{}`))
	require.EqualError(t, err, "the pipeline's params schema is over a limit: "+tooComplex)
	_, err = ValidateConfig([]byte(pat(`(`)), []byte(`{}`))
	require.EqualError(t, err, "invalid schema: "+invalid)
	require.EqualError(t, CheckRenderedConfig([]byte(pat(`.{998}\x00`)), nil, []byte(`{}`)),
		"the image's config schema is over a limit: "+tooComplex)
}

// TestCheckSchemaPatternAllowlist: a pattern is printable ASCII, opens a
// group only as ( or (?:, and names no code point above 0x7F, so parsing
// it never folds case or expands a Unicode class; the scan knows escapes,
// classes and \Q…\E as Go's parser does. Each check refuses the same.
func TestCheckSchemaPatternAllowlist(t *testing.T) {
	const (
		chars = "schema has a pattern with characters that are not allowed"
		flags = "schema has a pattern that uses flags or named groups, which are not allowed"
	)
	pat := func(p string) string { b, _ := json.Marshal(p); return `{"type":"string","pattern":` + string(b) + `}` }
	for _, p := range []string{
		// Every pattern of the starter rills and examples.
		`^[0-9.]+/[smh]$`, `^[A-Z]+$`, `^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`, `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`,
		"^[A-Za-z0-9!#$%&'*+.^_`|~-]+$",
		`^[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?(\[[A-Za-z0-9._, -]+\])?(\s*(===|==|!=|~=|<=|>=|<|>)\s*[A-Za-z0-9.*+!_-]+(\s*,\s*(===|==|!=|~=|<=|>=|<|>)\s*[A-Za-z0-9.*+!_-]+)*)?$`,
		`^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$`, `^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`, `^https?://`,
		// Groups, escapes and classes that only look like flags.
		`(?:a|b)+`, `\(\?x`, `[(?i)]`, `[]?(]`, `[^]?(]`, `[[:alpha:](?]`, `\Q(?i)\E`, `\d{1,3}`, `[\]](a)`,
		`\x41\x{41}\x7f\x{7F}\x{000000041}\101\177`, `[\x00-\x7f]`, `a\\(b)`, `[\d-[:alpha:](?]`,
	} {
		require.NoError(t, CheckSchema([]byte(pat(p))), p)
	}
	for _, c := range []struct{ pattern, want string }{
		{`(?i)a`, flags}, {`(?s:.)`, flags}, {`(?P<n>a)`, flags}, {`(?<n>a)`, flags}, {`a(?U)b`, flags},
		{`\Q[\E(?i)a`, flags}, {`[[:alpha:]](?i)a`, flags}, {`\\(?i)a`, flags}, {`[\]](?i)`, flags},
		{`[]](?i)a`, flags}, {`(?z)a`, flags}, {`[a-[:alpha:](?i)a]`, flags},
		{`\pL`, chars}, {`\PL`, chars}, {`[\p{Greek}]`, chars}, {`é`, chars}, {"a\x01", chars}, {"a\tb", chars},
		{"a\x7f", chars}, {`[\x{100}-\x{1E942}]`, chars}, {`\x80`, chars}, {`\x{80}`, chars},
		{`\200`, chars}, {`[\377]`, chars},
		// The reviewer's probe: 96 ms to parse, 4 instructions.
		{`(?i)[` + strings.Repeat("B-\U0001E942", 40) + `]`, chars},
	} {
		require.EqualError(t, CheckSchema([]byte(pat(c.pattern))), c.want, c.pattern)
	}
	_, err := ValidateConfig([]byte(pat(`(?i)a`)), []byte(`{}`))
	require.EqualError(t, err, "invalid schema: "+flags)
	_, err = Effective([]byte(`{"properties":{"a":`+pat(`\pL`)+`}}`), []byte(`{}`))
	require.EqualError(t, err, "the pipeline's params schema is invalid: "+chars)
	require.EqualError(t, CheckRenderedConfig([]byte(pat(`é`)), nil, []byte(`{}`)), "invalid schema: "+chars)
}

// TestRegexWeight: the regex weight adds up the instructions of every
// pattern at one location (a schema's and its oneOf members'), takes the
// heaviest child location, and adds up oneOf members' children.
func TestRegexWeight(t *testing.T) {
	const a, b = `"pattern":"a"`, `"pattern":"ab"` // 3 and 4 instructions
	require.Equal(t, 3, patternInst("a"))
	require.Equal(t, 4, patternInst("ab"))
	for _, c := range []struct {
		schema string
		want   int
	}{
		{`{}`, 0},
		{`false`, 0},
		{`{` + a + `}`, 3},
		{`{` + a + `,"oneOf":[{` + b + `},{` + a + `}]}`, 10},
		{`{"properties":{"x":{` + a + `},"y":{` + b + `}}}`, 4},
		{`{"properties":{"x":{` + a + `}},"additionalProperties":{` + b + `}}`, 4},
		{`{` + b + `,"items":{` + a + `}}`, 4},
		{`{"oneOf":[{"items":{` + a + `}},{"items":{` + b + `}}],"items":{` + a + `}}`, 10},
		{`{"properties":{"x":{"properties":{"y":{` + b + `}}}}}`, 4},
	} {
		require.Equal(t, c.want, costOf(t, c.schema).regex, c.schema)
	}
	// The weight takes each pattern's instructions as the walk recorded
	// them: a pattern is parsed once per check.
	doc, err := decode([]byte(`{"oneOf":[{` + a + `},{` + b + `}],"items":{` + a + `}}`))
	require.NoError(t, err)
	require.Equal(t, 7+70, schemaRegexWeight(doc, map[string]int{"a": 7, "ab": 70}))
}

// TestRegexBudget: a document whose bytes times the schema's regex weight
// pass MaxRegexSteps is not checked, in each of the three checks, and
// after defaults in Effective.
func TestRegexBudget(t *testing.T) {
	require.Equal(t, 150_000_000, MaxRegexSteps)
	require.Equal(t, 1000*5, regexSteps(1000, []byte(`"abc"`)))
	// An anchored pattern of 1000 instructions: it fails at once, so the
	// test is quick; the budget counts its instructions all the same.
	require.Equal(t, 1000, patternInst(`^.{996}\x00`))
	// Two of them at one location: 2000.
	two := `{"oneOf":[{"pattern":"^.{996}\\x00"},{"type":"string","pattern":"^.{996}\\x00"}]}`
	schema := `{"items":` + two + `}`
	require.Equal(t, 2000, costOf(t, schema).regex)
	// ["a…a"]: n+4 bytes; 2000 x (n+4) <= MaxRegexSteps for n <= most.
	most := MaxRegexSteps/2000 - 4
	doc := func(n int) []byte { return []byte(`["` + strings.Repeat("a", n) + `"]`) }
	require.LessOrEqual(t, len(doc(most+1)), MaxConfigBytes)
	errs, err := ValidateConfig([]byte(schema), doc(most))
	require.NoError(t, err)
	require.NotEmpty(t, errs)
	errs, err = ValidateConfig([]byte(schema), doc(most+1))
	require.ErrorIs(t, err, ErrConfigTooCostly)
	require.Nil(t, errs)
	require.ErrorContains(t, CheckRenderedConfig([]byte(schema), nil, doc(most)), "must match one of the allowed schemas")
	require.EqualError(t, CheckRenderedConfig([]byte(schema), nil, doc(most+1)),
		"config, after params are rendered, is too large to check against the image's config schema")

	// Params: {"l":["a…a"]} is n+10 bytes.
	params := `{"properties":{"l":{"items":` + two + `}}}`
	p := func(n int) []byte { return []byte(`{"l":["` + strings.Repeat("a", n) + `"]}`) }
	_, err = Effective([]byte(params), p(most-6))
	require.ErrorContains(t, err, "params do not match")
	_, err = Effective([]byte(params), p(most-5))
	require.EqualError(t, err, "params are too large to check against the pipeline's params schema")
	// A default counts: 60,000 bytes of default, the rest of the budget
	// in params.
	withDefault := `{"properties":{"d":{"type":"string","default":"` + strings.Repeat("a", 60000) + `"},` +
		`"s":` + two + `}}`
	rest := strings.Repeat("a", most-50000)
	_, err = Effective([]byte(withDefault), []byte(`{"s":"`+rest+`"}`))
	require.EqualError(t, err, "params are too large to check against the pipeline's params schema")
	_, err = Effective([]byte(withDefault), []byte(`{"d":"x","s":"`+rest+`"}`))
	require.ErrorContains(t, err, "params do not match")
}

// TestFormatIsAnnotation: format is not asserted under the compile
// settings in use (2020-12, no AssertFormat): a mismatch is no error, and
// format "regex" never compiles a string of the document. If the checks
// ever assert formats, this fails.
func TestFormatIsAnnotation(t *testing.T) {
	schema := `{"type":"object","properties":{"e":{"type":"string","format":"email"},` +
		`"r":{"type":"array","items":{"type":"string","format":"regex"}}}}`
	big := strings.Repeat(`.{1000}`, 3000) // 21 KB; compiled, it would take hundreds of MB
	config := `{"e":"not an email","r":["(","` + big + `","` + big + `"]}`
	for _, s := range []string{schema, `{"$schema":"https://json-schema.org/draft/2020-12/schema",` + schema[1:]} {
		var errs []ConfigError
		var err error
		took, peak := heapPeak(func() { errs, err = ValidateConfig([]byte(s), []byte(config)) })
		require.NoError(t, err)
		require.Empty(t, errs)
		require.Less(t, peak, uint64(8<<20), "%d bytes", peak)
		require.Less(t, took, 200*time.Millisecond)
		require.NoError(t, CheckRenderedConfig([]byte(s), nil, []byte(config)))
		_, err = Effective([]byte(s), []byte(config))
		require.NoError(t, err)
	}
}

// TestSchemaWeight: what lies at one location adds up (a schema's own
// keywords, its oneOf members and theirs); a child value faces the
// heaviest child of each schema at its parent's location, and those add
// up.
func TestSchemaWeight(t *testing.T) {
	const r3 = `{"required":["x","y"]}`                 // 3
	const r7 = `{"required":["a","b","c","d","e","f"]}` // 7
	for _, c := range []struct {
		schema string
		want   int
	}{
		{`true`, 0},
		{`false`, 1},
		{`{}`, 1},
		{`{"title":"t","description":"d","default":1,"examples":[],"$comment":"c","x-y":1}`, 1},
		{`{"type":"string"}`, 2},
		// 1, 2 names, enum 1, and its entries beyond the first 2.
		{`{"required":["a","b"],"enum":[1,2,3]}`, 6},
		// Every validation keyword counts once.
		{`{"type":"string","minLength":1,"maxLength":2,"pattern":"a","format":"email"}`, 6},
		{`{"minimum":1,"maximum":2,"exclusiveMinimum":0,"exclusiveMaximum":3,"multipleOf":1}`, 6},
		{`{"minProperties":1,"maxProperties":2,"minItems":1,"maxItems":2,"uniqueItems":true,"additionalProperties":false}`, 7},
		// A const weighs the values it holds: 1, const 1, 3 beyond the first.
		{`{"const":[1,2,3]}`, 5},
		// 1 + 2 members of MemberWeight (4), plus the members: 2 and 3.
		{`{"oneOf":[{"type":"string"},` + r3 + `]}`, 14},
		// One property's value faces one properties schema.
		{`{"properties":{"a":{"required":["x"]},"b":` + r3 + `}}`, 3},
		{`{"properties":{"a":{"required":["x"]}},"additionalProperties":` + r3 + `}`, 3},
		{`{"items":` + r3 + `}`, 3},
		{`{"properties":{"a":{"properties":{"b":{"properties":{"c":` + r3 + `}}}}}}`, 3},
		// A value is an object or an array, not both.
		{`{"properties":{"a":` + r3 + `},"items":{"required":["a","b","c","d","e"]}}`, 6},
		// The location's own weight wins when it is heavier.
		{`{"required":["a","b","c","d","e","f"],"properties":{"a":` + r3 + `}}`, 7},
		// Every oneOf member is evaluated: a child value faces the children
		// of all of them, and of the schema holding them (here 1 + 2 x 4 +
		// 1 + 1 = 11 at the location).
		{`{"oneOf":[{"items":` + r7 + `},{"items":` + r7 + `}],"items":` + r7 + `}`, 21},
		{`{"oneOf":[{"properties":{"a":` + r7 + `}},{"additionalProperties":` + r7 + `}]}`, 14},
	} {
		require.Equal(t, c.want, weightOf(t, c.schema), c.schema)
	}
}

// TestCheckSchemaWeightLimit: no value of a schema adds more than
// 1+MemberWeight to its weight (an empty oneOf member: 1 of its own,
// MemberWeight as a member), so the values limit keeps the weight at or
// under MaxSchemaWeight, and the weight limit is a backstop. The densest
// shapes stay under it.
func TestCheckSchemaWeightLimit(t *testing.T) {
	require.Equal(t, 25000, MaxSchemaWeight)
	require.LessOrEqual(t, (1+MemberWeight)*MaxSchemaValues, MaxSchemaWeight)
	// items of 32 members, each with a oneOf of 32 empty members.
	level := `{}`
	for range 2 {
		level = `{"oneOf":` + branches(32, `{"items":`+level+`}`) + `}`
	}
	for _, s := range []string{
		`{"oneOf":` + branches(32, `{}`) + `}`,
		`{"items":` + level + `}`,
		`{"oneOf":` + branches(32, `{"items":{"required":`+names(100)+`}}`) + `}`,
		`{"enum":` + numbers(1000) + `,"required":` + names(100) + `,"const":` + numbers(3000) + `}`,
	} {
		d := scanShape([]byte(s))
		w := weightOf(t, s)
		t.Logf("%d values, weight %d", d.values, w)
		require.LessOrEqual(t, d.values, MaxSchemaValues)
		require.LessOrEqual(t, w, (1+MemberWeight)*d.values)
		require.NoError(t, CheckSchema([]byte(s)))
	}
}

// TestNumberWeight: an enum that holds a number weighs all its entries, a
// const the values it holds, each bound 1, added up at a location (oneOf
// members add nothing of their own); a const holding arrays or objects
// adds 1, and uniqueItems 5, to every value below.
func TestNumberWeight(t *testing.T) {
	for _, c := range []struct {
		schema string
		want   int
	}{
		{`true`, 0},
		{`false`, 0},
		{`{"type":"number","required":["a"],"minLength":1}`, 0},
		{`{"enum":["a","b","c"]}`, 0},
		{`{"enum":["a","b",1]}`, 3},
		{`{"const":"a"}`, 1},
		{`{"const":[1,2,3]}`, 4},
		{`{"minimum":1,"maximum":2,"exclusiveMinimum":0,"exclusiveMaximum":3,"multipleOf":1}`, 5},
		{`{"enum":[1,2],"const":1,"minimum":0}`, 4},
		{`{"oneOf":[{"enum":[1,2]},{"const":1},{"type":"string"}]}`, 3},
		{`{"items":{"enum":[1,2,3]}}`, 3},
		{`{"properties":{"a":{"enum":[1,2]},"b":{"enum":[1,2,3]}},"additionalProperties":{"const":1}}`, 3},
		{`{"oneOf":[{"items":{"enum":[1,2]}},{"items":{"const":1}}],"items":{"minimum":1}}`, 4},
		{`{"uniqueItems":true}`, 5},
		{`{"uniqueItems":true,"items":{"enum":[1,2]}}`, 7},
		{`{"oneOf":` + branches(32, `{"uniqueItems":true}`) + `}`, 160},
		// [[1]]: 3 values at its location; 1 below, where the items' const
		// [1] weighs 2.
		{`{"const":[[1]],"items":{"const":[1]}}`, 3},
		{`{"const":[[1]],"items":{"const":[1,2,3]}}`, 5},
	} {
		doc, err := decode([]byte(c.schema))
		require.NoError(t, err)
		require.Equal(t, c.want, schemaNumberWeight(doc), c.schema)
		require.Equal(t, c.want, costOf(t, c.schema).number, c.schema)
	}
}

// numberArray is a JSON array of n copies of the number text v.
func numberArray(n int, v string) string {
	return "[" + strings.TrimSuffix(strings.Repeat(v+",", n), ",") + "]"
}

// TestNumberBudget: the number weight times the document's numbers is at
// most MaxNumberComparisons for a document to be checked; past it each of
// the three checks refuses it as too costly, before the schema is
// compiled, with the budget's message. An ordinary schema with a number
// enum takes an ordinary large config.
func TestNumberBudget(t *testing.T) {
	require.Equal(t, 50000, MaxNumberComparisons)
	require.Equal(t, 0, numberComparisons(100, []byte(`["a",true,null,{}]`)))
	require.Equal(t, 300, numberComparisons(100, []byte(`[1,-2.5,"3",3e10]`)))

	// refused checks the schema and the object doc through all three.
	refused := func(t *testing.T, schema, doc string) {
		t.Helper()
		errs, err := ValidateConfig([]byte(schema), []byte(doc))
		require.ErrorIs(t, err, ErrConfigTooCostly)
		require.Nil(t, errs)
		require.EqualError(t, CheckRenderedConfig([]byte(schema), nil, []byte(doc)),
			"config, after params are rendered, is too large to check against the image's config schema")
		_, err = Effective([]byte(schema), []byte(doc))
		require.EqualError(t, err, "params are too large to check against the pipeline's params schema")
	}
	// A 10-entry number enum: 5,000 numbers are checked, 5,001 are not.
	ten := `{"properties":{"a":{"items":{"enum":` + numbers(10) + `}}}}`
	require.Equal(t, 10, costOf(t, ten).number)
	errs, err := ValidateConfig([]byte(ten), []byte(`{"a":`+numberArray(5000, "3")+`}`))
	require.NoError(t, err)
	require.Empty(t, errs)
	require.NoError(t, CheckRenderedConfig([]byte(ten), nil, []byte(`{"a":`+numberArray(5000, "3")+`}`)))
	_, err = Effective([]byte(ten), []byte(`{"a":`+numberArray(5000, "3")+`}`))
	require.NoError(t, err)
	t.Run("10-entry enum, 5001 numbers", func(t *testing.T) { refused(t, ten, `{"a":`+numberArray(5001, "3")+`}`) })
	// Before compiling: the same with a schema that does not compile.
	_, err = ValidateConfig([]byte(`{"minLength":"x",`+ten[1:]), []byte(`{"a":`+numberArray(5001, "3")+`}`))
	require.ErrorIs(t, err, ErrConfigTooCostly)

	// The shapes measured past 1 s before the number budget (see
	// TestLimitsBoundCost), each with as many values as the memory
	// budget and the config limits allow: the numbers refuse them.
	l := "1." + strings.Repeat("9", 57) + "e-400"
	n52 := "1." + strings.Repeat("7", 52) + "e-399"
	entries := func(k int) string {
		e := make([]string, k)
		for i := range e {
			e[i] = fmt.Sprintf("1.%052de-399", i)
		}
		return "[" + strings.Join(e, ",") + "]"
	}
	bounds := `{"minimum":` + n52 + `,"exclusiveMinimum":` + n52 + `,"maximum":-` + n52 + `,"exclusiveMaximum":-` + n52 +
		`,"multipleOf":` + n52 + `}`
	twenty := make([]string, 20)
	for i := range twenty {
		twenty[i] = fmt.Sprintf("1.%056de-400", i)
	}
	numbersOf := func(n int) string { return numberArray(n, l) }
	for _, c := range []struct {
		name, schema string
		items        func(n int) string // the items of a, n of them
	}{
		{"enum of 100 numbers", `{"enum":` + entries(100) + `}`, numbersOf},
		{"oneOf of 32 enums of 10", `{"oneOf":` + branches(32, `{"enum":`+entries(10)+`}`) + `}`, numbersOf},
		{"oneOf of 32 consts", `{"oneOf":` + branches(32, `{"const":`+n52+`}`) + `}`, numbersOf},
		{"oneOf of 32 x five bounds", `{"oneOf":` + branches(32, bounds) + `}`, numbersOf},
		{"oneOf of 32 uniqueItems, arrays of 20 numbers", `{"oneOf":` +
			branches(32, `{"uniqueItems":true,"minItems":1000}`) + `}`,
			func(n int) string { return numberArray(n, "["+strings.Join(twenty, ",")+"]") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			schema := `{"properties":{"a":{"items":` + c.schema + `}}}`
			doc := func(n int) []byte { return []byte(`{"a":` + c.items(n) + `}`) }
			cost := costOf(t, schema)
			require.Zero(t, cost.regex)
			fits := func(n int) bool {
				d := doc(n)
				return checkBytes(cost.weight, d) <= MaxCheckBytes && checkShape(d) == nil && len(d) <= MaxConfigBytes
			}
			lo, hi := 1, MaxConfigValues // fits(lo), !fits(hi)
			require.True(t, fits(lo))
			for hi-lo > 1 {
				if mid := (lo + hi) / 2; fits(mid) {
					lo = mid
				} else {
					hi = mid
				}
			}
			n := lo
			require.Greater(t, numberComparisons(cost.number, doc(n)), MaxNumberComparisons)
			t.Logf("%d items: number weight %d, %d numbers", n, cost.number, scanShape(doc(n)).numbers)
			refused(t, schema, string(doc(n)))
		})
	}

	// An ordinary schema with a 10-entry number enum, and a config of
	// 10,000 values, 5,000 of them numbers.
	schema := `{"type":"object","additionalProperties":false,"properties":{` +
		`"version":{"enum":` + numbers(10) + `},"ports":{"type":"array","items":{"type":"integer","minimum":1,"maximum":65535}},` +
		`"tags":{"type":"array","items":{"type":"string","maxLength":64}}}}`
	config := `{"version":3,"ports":` + numberArray(4999, "8080") + `,"tags":[` +
		strings.TrimSuffix(strings.Repeat(`"t",`, 4997), ",") + `]}`
	require.Equal(t, shape{depth: 2, values: 10000, longestKey: 7, numbers: 5000}, scanShape([]byte(config)))
	errs, err = ValidateConfig([]byte(schema), []byte(config))
	require.NoError(t, err)
	require.Empty(t, errs)
	require.NoError(t, CheckRenderedConfig([]byte(schema), nil, []byte(config)))
	_, err = Effective([]byte(schema), []byte(config))
	require.NoError(t, err)
}

// TestMemberWeightBudget: each oneOf member weighs MemberWeight at its
// location, so 32 members of one failing keyword take as many values as
// the memory they were measured to build allows: a document the estimate
// took with members of weight 1 is refused by all three checks.
func TestMemberWeightBudget(t *testing.T) {
	require.Equal(t, 4, MemberWeight)
	for _, member := range []string{`{"const":1}`, `{"enum":["a"]}`, `{"type":"boolean"}`} {
		schema := `{"properties":{"a":{"items":{"oneOf":` + branches(32, member) + `}}}}`
		// 1 + 32 x (4 + 2) under items.
		require.Equal(t, 193, costOf(t, schema).weight, member)
		// {"a":[n strings]}: n+2 values, depth 2: 194 x (n+2) x 76, at
		// most MaxCheckBytes for n = 2273 (4,503 with members of weight 1).
		require.LessOrEqual(t, 194*2275*76, MaxCheckBytes)
		require.Greater(t, 194*2276*76, MaxCheckBytes)
		ok := `{"a":` + numberArray(2273, `"zz"`) + `}`
		errs, err := ValidateConfig([]byte(schema), []byte(ok))
		require.NoError(t, err)
		require.NotEmpty(t, errs)
		for _, n := range []int{2274, 4503} {
			over := `{"a":` + numberArray(n, `"zz"`) + `}`
			_, err = ValidateConfig([]byte(schema), []byte(over))
			require.ErrorIs(t, err, ErrConfigTooCostly, member)
			require.EqualError(t, CheckRenderedConfig([]byte(schema), nil, []byte(over)),
				"config, after params are rendered, is too large to check against the image's config schema")
			_, err = Effective([]byte(schema), []byte(over))
			require.EqualError(t, err, "params are too large to check against the pipeline's params schema")
		}
	}
}

// TestEffectiveLimitsAfterDefaults: the params checked are the params with
// defaults applied, and they have the same limits.
func TestEffectiveLimitsAfterDefaults(t *testing.T) {
	// 4,800 objects from a default, each facing 100 required names:
	// 102 x 4802 x (10 + 33 x 3) bytes is over MaxCheckBytes.
	heavy := `{"properties":{"l":{"default":` + empties(4800) + `,"items":{"required":` + names(100) + `}}}}`
	require.NoError(t, CheckSchema([]byte(heavy)))
	_, err := Effective([]byte(heavy), []byte(`{}`))
	require.EqualError(t, err, "params are too large to check against the pipeline's params schema")
	_, err = Effective([]byte(heavy), []byte(`{"l":[]}`))
	require.NoError(t, err, "no default applied")

	// A default that takes the params past MaxConfigBytes.
	big := `{"properties":{"d":{"default":"` + strings.Repeat("d", 10<<10) + `"}}}`
	params := `{"s":"` + strings.Repeat("x", 250<<10) + `"}`
	require.NoError(t, CheckParamsShape([]byte(params)))
	_, err = Effective([]byte(big), []byte(params))
	require.EqualError(t, err, "params are larger than 256 KiB")
}

// empties is a JSON array of n empty objects.
func empties(n int) string {
	return "[" + strings.TrimSuffix(strings.Repeat("{},", n), ",") + "]"
}

// TestCheckBytesLimit: the estimate is (weight + 1) x values x (10 + 33 x
// depth) bytes; a document at MaxCheckBytes is checked, one value more is
// not, in each of the three checks, before the schema is compiled.
func TestCheckBytesLimit(t *testing.T) {
	require.Equal(t, 32<<20, MaxCheckBytes)
	// Weight 2 ({"type":...} under items), 4 values, depth 1.
	require.Equal(t, (2+1)*4*(10+33*1), checkBytes(2, []byte(`[1,2,3]`)))
	require.Equal(t, (0+1)*1*(10+0), checkBytes(0, nil), "an empty document counts as one value")

	// Weight 101 (100 names under items); n objects in an array: n+1
	// values, depth 2: 102 x (n+1) x 76 = 7752 (n+1), at most 33554432
	// for n = 4327.
	schema := `{"items":{"required":` + names(100) + `}}`
	require.Equal(t, 101, weightOf(t, schema))
	require.LessOrEqual(t, 7752*4328, MaxCheckBytes)
	require.Greater(t, 7752*4329, MaxCheckBytes)
	errs, err := ValidateConfig([]byte(schema), []byte(empties(4327)))
	require.NoError(t, err)
	require.Len(t, errs, ConfigErrorLimit)
	errs, err = ValidateConfig([]byte(schema), []byte(empties(4328)))
	require.ErrorIs(t, err, ErrConfigTooCostly)
	require.Nil(t, errs)
	require.Equal(t, "config is too large to check against this schema: not checked", ErrConfigTooCostly.Error())
	require.ErrorContains(t, CheckRenderedConfig([]byte(schema), nil, []byte(empties(4327))), "required")
	require.EqualError(t, CheckRenderedConfig([]byte(schema), nil, []byte(empties(4328))),
		"config, after params are rendered, is too large to check against the image's config schema")
	// Before compiling: the same with a schema that does not compile.
	bad := `{"minLength":"x","items":{"required":` + names(100) + `}}`
	_, err = ValidateConfig([]byte(bad), []byte(empties(4328)))
	require.ErrorIs(t, err, ErrConfigTooCostly)

	// Params are an object: {"l":[n objects]} has n+2 values, depth 3:
	// 102 x (n+2) x 109 = 11118 (n+2), at most 33554432 for n = 3016.
	paramsSchema := `{"properties":{"l":{"items":{"required":` + names(100) + `}}}}`
	require.LessOrEqual(t, 11118*3018, MaxCheckBytes)
	require.Greater(t, 11118*3019, MaxCheckBytes)
	_, err = Effective([]byte(paramsSchema), []byte(`{"l":`+empties(3016)+`}`))
	require.ErrorContains(t, err, "params do not match the pipeline's params schema")
	_, err = Effective([]byte(paramsSchema), []byte(`{"l":`+empties(3017)+`}`))
	require.EqualError(t, err, "params are too large to check against the pipeline's params schema")
}

// TestRealSchemaInsideBudget: a schema such as a rill has (20 properties,
// a few enums and required names) takes a full 10,000-value config.
func TestRealSchemaInsideBudget(t *testing.T) {
	props := []string{
		`"tags":{"type":"array","items":{"type":"string","maxLength":64}}`,
		`"mode":{"enum":["fast","slow","auto"]}`,
		`"format":{"enum":["json","csv","parquet","avro"]}`,
		`"level":{"enum":["debug","info","warn","error"]}`,
	}
	for i := len(props); i < 20; i++ {
		props = append(props, fmt.Sprintf(`"p%02d":{"type":"string","minLength":1}`, i))
	}
	schema := `{"type":"object","required":["tags","mode","p05"],"additionalProperties":false,"properties":{` +
		strings.Join(props, ",") + `}}`
	config := `{"mode":"fast","p05":"x","tags":[` + strings.TrimSuffix(strings.Repeat(`"t",`, 9996), ",") + `]}`
	require.Equal(t, 10000, scanShape([]byte(config)).values)
	require.NoError(t, CheckSchema([]byte(schema)))
	errs, err := ValidateConfig([]byte(schema), []byte(config))
	require.NoError(t, err)
	require.Empty(t, errs)
	require.NoError(t, CheckRenderedConfig([]byte(schema), nil, []byte(config)))
	w := weightOf(t, schema)
	t.Logf("weight %d: %d of %d bytes", w, checkBytes(w, []byte(config)), MaxCheckBytes)
}

// TestStarterSchemasLeaveRoom: every starter rill's config schema and every
// params schema under examples/ is at least 10x under MaxSchemaWeight and
// takes a 10,000-value document of depth 8 with 1.5x room under
// MaxCheckBytes, and a 64 KiB document with 1.5x room under MaxRegexSteps.
func TestStarterSchemasLeaveRoom(t *testing.T) {
	schemas := map[string][]byte{}
	descriptors, err := filepath.Glob("../../rills/*/descriptor.json")
	require.NoError(t, err)
	require.NotEmpty(t, descriptors)
	for _, f := range descriptors {
		raw, err := os.ReadFile(f)
		require.NoError(t, err)
		var d struct {
			ConfigSchema json.RawMessage `json:"configSchema"`
		}
		require.NoError(t, json.Unmarshal(raw, &d), f)
		schemas[f] = d.ConfigSchema
	}
	pipelines, err := filepath.Glob("../../examples/*/pipeline.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, pipelines)
	for _, f := range pipelines {
		raw, err := os.ReadFile(f)
		require.NoError(t, err)
		var p struct {
			Spec struct {
				Params json.RawMessage `json:"params"`
			} `json:"spec"`
		}
		require.NoError(t, yaml.Unmarshal(raw, &p), f)
		schemas[f] = p.Spec.Params
	}
	// Depth 8, 10,000 values: seven objects around an array.
	doc := []byte(strings.Repeat(`{"a":`, 7) + numbers(10000-8) + strings.Repeat("}", 7))
	require.Equal(t, shape{depth: 8, values: 10000, longestKey: 1, numbers: 9992}, scanShape(doc))
	for f, s := range schemas {
		c, err := schemaCheck(s)
		require.NoError(t, err, f)
		require.LessOrEqual(t, 10*c.weight, MaxSchemaWeight, f)
		est := checkBytes(c.weight, doc)
		require.LessOrEqual(t, est*3/2, MaxCheckBytes, "%s: weight %d, %d bytes", f, c.weight, est)
		// Numbers: the 10,000-value document, all but 8 of them numbers,
		// inside MaxNumberComparisons (csv-json's uniqueItems, counted
		// against every number, takes it to the limit; its configs hold
		// no numbers).
		cmp := numberComparisons(c.number, doc)
		require.LessOrEqual(t, cmp, MaxNumberComparisons, "%s: number weight %d, %d comparisons", f, c.number, cmp)
		// Patterns: a 64 KiB config with 1.5x room under MaxRegexSteps.
		steps := regexSteps(c.regex, make([]byte, 64<<10))
		require.LessOrEqual(t, steps*3/2, MaxRegexSteps, "%s: regex weight %d, %d steps", f, c.regex, steps)
	}
}

// TestReviewProbesRefused: the shapes reviews found past the bound when
// references were weighed are outside the subset.
func TestReviewProbesRefused(t *testing.T) {
	// Resources chained through nested identifiers.
	chain := `{"$defs":{` +
		`"l2":{"$id":"urn:l2","anyOf":` + branches(32, `{"$ref":"urn:l3"}`) + `},` +
		`"l3":{"$id":"urn:l3","anyOf":` + branches(32, `{"$ref":"urn:l4"}`) + `},` +
		`"l4":{"$id":"urn:l4","required":` + names(100) + `}},"items":{"$ref":"urn:l2"}}`
	// An identifier under contentSchema, reached by its urn.
	content := `{"contentSchema":{"$id":"urn:c","anyOf":` + branches(32, `{"required":`+names(100)+`}`) + `},` +
		`"items":{"$ref":"urn:c"}}`
	// Recursion through allOf and anyOf: each level doubles.
	double := `{"type":["object","array"],"required":["x"],"allOf":[{"$ref":"#"}],"anyOf":[{"$ref":"#"},{"$ref":"#"}],` +
		`"items":{"$ref":"#"},"additionalProperties":{"$ref":"#"}}`
	// A root identifier equal to a metaschema's, and a reference to it.
	meta := `{"$id":"https://json-schema.org/draft/2020-12/schema","required":` + names(100) + `,` +
		`"items":{"$ref":"https://json-schema.org/draft/2020-12/schema"}}`
	for _, c := range []struct{ schema, keyword string }{
		{chain, "$defs"}, {content, "contentSchema"}, {double, "$ref"}, {meta, "$id"},
	} {
		require.EqualError(t, CheckSchema([]byte(c.schema)), refusedKeyword(c.keyword))
		_, err := ValidateConfig([]byte(c.schema), []byte(empties(16)))
		require.EqualError(t, err, "invalid schema: "+refusedKeyword(c.keyword))
	}
	// 4,800 objects from a default.
	def := `{"properties":{"l":{"default":` + empties(4800) + `,"items":{"required":` + names(100) + `}}}}`
	_, err := Effective([]byte(def), []byte(`{}`))
	require.EqualError(t, err, "params are too large to check against the pipeline's params schema")

	// Regular expressions: a 21 KB pattern (455 MB to compile), a 39-byte
	// one of 5002 instructions (3 s against a 100 KB string), and format
	// "regex" asserted under draft-07 (416 MB for one 21 KB string).
	q := func(s string) string { b, _ := json.Marshal(s); return string(b) }
	for _, c := range []struct{ schema, config, want string }{
		{`{"type":"string","pattern":` + q(strings.Repeat(`.{1000}`, 3000)) + `}`, `"x"`,
			"schema has a pattern longer than 256 bytes"},
		{`{"type":"object","additionalProperties":{"type":"string","pattern":` + q(strings.Repeat(`.{1000}`, 5)+`\x00`) + `}}`,
			`{"a":` + q(strings.Repeat("a", 100000)) + `}`, "schema has a pattern that is too complex"},
		{`{"$schema":"http://json-schema.org/draft-07/schema#","type":"array","items":{"type":"string","format":"regex"}}`,
			`[` + q(strings.Repeat(`.{1000}`, 3000)) + `]`, "invalid schema: " + badForm("$schema")},
	} {
		_, err := ValidateConfig([]byte(c.schema), []byte(c.config))
		require.EqualError(t, err, c.want)
	}
	// 244 patterns of 246 bytes that fold case over wide ranges, 96 ms
	// each to parse: refused before any is parsed.
	folds := make([]string, 244)
	for i := range folds {
		folds[i] = fmt.Sprintf(`"p%d":{"pattern":%s}`, i, q(`(?i)[`+strings.Repeat("B-\U0001E942", 40)+`]`))
	}
	foldSchema := []byte(`{"properties":{` + strings.Join(folds, ",") + `}}`)
	require.LessOrEqual(t, len(foldSchema), MaxSchemaBytes)
	chars := "schema has a pattern with characters that are not allowed"
	_, err = ValidateConfig(foldSchema, []byte(`{}`))
	require.EqualError(t, err, "invalid schema: "+chars)
	_, err = Effective(foldSchema, []byte(`{}`))
	require.EqualError(t, err, "the pipeline's params schema is invalid: "+chars)
	require.EqualError(t, CheckRenderedConfig(foldSchema, nil, []byte(`{}`)), "invalid schema: "+chars)
}

// TestLimitsBoundCost: the worst pairs inside the subset, each filled to
// MaxCheckBytes or MaxRegexSteps, peak under 64 MB of heap and take under
// 2 s of CPU through ValidateConfig, CheckRenderedConfig and (for an
// object) Effective. CPU time, not wall time: go test runs other
// packages' tests beside this one.
func TestLimitsBoundCost(t *testing.T) {
	if testing.Short() {
		t.Skip("measures cost")
	}
	if raceEnabled {
		t.Skip("the race detector changes what memory costs")
	}
	req100 := `{"required":` + names(100) + `}`
	// chain is s under levels of additionalProperties: the schema of an
	// object spine levels deep.
	chain := func(levels int, s string) string {
		return strings.Repeat(`{"additionalProperties":`, levels) + s + strings.Repeat("}", levels)
	}
	// nested is k oneOfs at k successive locations, each of 31 members
	// with a required name and one that leads to the next.
	nested := func(k int) string {
		s := `{"required":["x"]}`
		for range k {
			s = `{"oneOf":[` + strings.Repeat(`{"required":["x"]},`, 31) + `{"additionalProperties":` + s + `}]}`
		}
		return s
	}
	oneOf32 := `{"oneOf":` + branches(32, req100) + `}`
	membersItems := `{"oneOf":` + branches(32, `{"items":`+req100+`}`) + `}`
	enum := `{"enum":` + numbers(1000) + `}`

	// build is an object spine levels deep around an array of n leaves.
	build := func(levels, n int, leaf string) string {
		return strings.Repeat(`{"a":`, levels) + "[" + strings.TrimSuffix(strings.Repeat(leaf+",", n), ",") + "]" +
			strings.Repeat("}", levels)
	}
	cases := []struct {
		name, schema, leaf string
		levels             int
		rendered           bool // CheckRenderedConfig only: past the config limits
	}{
		{"oneOf of 32 x required 100 under items, depth 2", `{"items":` + oneOf32 + `}`, "{}", 0, false},
		{"oneOf of 32 x required 100 under items, depth 8", chain(6, `{"items":`+oneOf32+`}`), "{}", 6, false},
		{"oneOf of 32 x required 100 under items, depth 14", chain(12, `{"items":`+oneOf32+`}`), "{}", 12, false},
		{"32 members' items of required 100, depth 2", membersItems, "{}", 0, false},
		{"32 members' items of required 100, depth 8", chain(6, membersItems), "{}", 6, false},
		{"nested oneOf at 9 locations, depth 11", `{"items":` + nested(9) + `}`, nestObject(10), 0, false},
		{"nested oneOf at 9 locations, depth 13", chain(2, `{"items":`+nested(9)+`}`), nestObject(10), 2, false},
		{"number enum, depth 1", `{"items":` + enum + `}`, "1.5e-3", 0, false},
		{"required 100 under items, depth 3", chain(1, `{"items":`+req100+`}`), "{}", 1, false},
		{"required 100 under items, depth 16", chain(14, `{"items":`+req100+`}`), "{}", 14, false},
		{"required 100 under items, depth 31", chain(29, `{"items":`+req100+`}`), "{}", 29, false},
		// Rendered past the config limits, the leaves past the schema.
		{"required 100 under items, rendered depth 48", chain(29, `{"items":`+req100+`}`), nestObject(18), 29, true},
		{"type under items, rendered", chain(29, `{"items":{"type":"string"}}`), "1", 29, true},
	}
	type check struct {
		name string
		run  func()
	}
	// measure runs each check runs times, each after a collection, and
	// takes the median: one run's peak varies with when the collector
	// runs. The regex pairs, which allocate little and vary little, run
	// once.
	measure := func(t *testing.T, weight int, config string, checks []check, runs int) {
		d := scanShape([]byte(config))
		for _, c := range checks {
			t.Run(c.name, func(t *testing.T) {
				var tooks []time.Duration
				var peaks []uint64
				for range runs {
					took, peak := heapPeak(c.run)
					tooks, peaks = append(tooks, took), append(peaks, peak)
				}
				slices.Sort(tooks)
				slices.Sort(peaks)
				took, peak := tooks[runs/2], peaks[runs/2]
				t.Logf("weight %d, %d values, depth %d, estimate %d MB: %v CPU, %d MB peak heap (runs %d-%d MB)",
					weight, d.values, d.depth, checkBytes(weight, []byte(config))>>20, took, peak>>20, peaks[0]>>20, peaks[runs-1]>>20)
				require.Less(t, peak, uint64(64<<20))
				// A shared two-core CI machine is two to three times slower
				// than the machines the bound was measured on.
				bound := 2 * time.Second
				if os.Getenv("CI") != "" {
					bound = 6 * time.Second
				}
				require.Less(t, took, bound)
			})
		}
	}
	// most is the largest n in [1, MaxRenderedValues] that fits.
	most := func(fits func(n int) bool) int {
		lo, hi := 1, MaxRenderedValues+1 // fits(lo), !fits(hi)
		require.True(t, fits(lo))
		for hi-lo > 1 {
			if mid := (lo + hi) / 2; fits(mid) {
				lo = mid
			} else {
				hi = mid
			}
		}
		return lo
	}
	for _, c := range cases {
		require.NoError(t, CheckSchema([]byte(c.schema)), c.name)
		cost := costOf(t, c.schema)
		weight := cost.weight
		n := most(func(n int) bool {
			config := []byte(build(c.levels, n, c.leaf))
			if c.rendered {
				return !tooCostly(cost, config) && checkRenderedShape(config) == nil
			}
			return !tooCostly(cost, config) && checkShape(config) == nil
		})
		config := build(c.levels, n, c.leaf)
		checks := []check{{c.name + "/CheckRenderedConfig", func() {
			require.Error(t, CheckRenderedConfig([]byte(c.schema), nil, []byte(config)))
		}}}
		if !c.rendered {
			checks = append(checks, check{c.name + "/ValidateConfig", func() {
				errs, err := ValidateConfig([]byte(c.schema), []byte(config))
				require.NoError(t, err)
				require.NotEmpty(t, errs)
			}})
			if strings.HasPrefix(config, "{") {
				checks = append(checks, check{c.name + "/Effective", func() {
					_, err := Effective([]byte(c.schema), []byte(config))
					require.ErrorContains(t, err, "params do not match")
				}})
			}
		}
		measure(t, weight, config, checks, 3)
	}

	// Params filled by a default, as far as the budget allows.
	def := func(n int) string {
		return `{"properties":{"l":{"default":` + empties(n) + `,"items":` + oneOf32 + `}}}`
	}
	cost := costOf(t, def(1))
	weight := cost.weight
	n := most(func(n int) bool { return !tooCostly(cost, []byte(`{"l":`+empties(n)+`}`)) })
	require.NoError(t, CheckSchema([]byte(def(n))))
	measure(t, weight, `{"l":`+empties(n)+`}`, []check{{"defaults/Effective", func() {
		_, err := Effective([]byte(def(n)), []byte(`{}`))
		require.ErrorContains(t, err, "params do not match")
	}}}, 3)

	// Patterns: the slowest per instruction and byte inside the caps,
	// against the longest strings the budget allows. A string is matched
	// in time proportional to its length and the program's size.
	worst := `.{997}\\x00`                                           // 1000 instructions, every thread alive to the end
	classes := strings.ReplaceAll(class64, `\`, `\\`) + `{498}\\x00` // 999: classes of 64 ranges, the slowest rate measured
	// A string of n bytes that no pattern here matches, found only at
	// its end.
	q := func(n int) string { return `"` + strings.Repeat("a", max(n-1, 0)) + `!"` }
	strs := func(n, k int) string { // n strings of k bytes in an array
		return "[" + strings.TrimSuffix(strings.Repeat(q(k)+",", n), ",") + "]"
	}
	oneOf20 := `{"oneOf":` + branches(20, `{"type":"string","pattern":"`+worst+`"}`) + `}`
	regexCases := []struct {
		name, schema string
		config       func(n int) string
	}{
		{"pattern of 1000 instructions, one long string", `{"type":"string","pattern":"` + worst + `"}`, q},
		{"classes of 64 ranges, one long string", `{"type":"string","pattern":"` + classes + `"}`, q},
		{"pattern of 1000 instructions, many strings", `{"items":{"type":"string","pattern":"` + worst + `"}}`,
			func(n int) string { return strs(n, 100) }},
		{"20 members' patterns, one long string", oneOf20, q},
	}
	for _, c := range regexCases {
		require.NoError(t, CheckSchema([]byte(c.schema)), c.name)
		cost := costOf(t, c.schema)
		lo, hi := 1, MaxConfigBytes // fits(lo), !fits(hi)
		fits := func(n int) bool {
			config := []byte(c.config(n))
			return !tooCostly(cost, config) && checkShape(config) == nil && len(config) <= MaxConfigBytes
		}
		require.True(t, fits(lo), c.name)
		for hi-lo > 1 {
			if mid := (lo + hi) / 2; fits(mid) {
				lo = mid
			} else {
				hi = mid
			}
		}
		n := lo
		config := c.config(n)
		t.Logf("%s: regex weight %d, %d bytes, %d steps", c.name, cost.regex, len(config), regexSteps(cost.regex, []byte(config)))
		measure(t, cost.weight, config, []check{
			{c.name + "/ValidateConfig", func() {
				errs, err := ValidateConfig([]byte(c.schema), []byte(config))
				require.NoError(t, err)
				require.NotEmpty(t, errs)
			}},
			{c.name + "/CheckRenderedConfig", func() {
				require.Error(t, CheckRenderedConfig([]byte(c.schema), nil, []byte(config)))
			}},
		}, 1)
	}

	// Parsing patterns: 64 KiB of the patterns slowest to parse inside the
	// caps, distinct, the most CheckSchema takes. A pattern is parsed
	// once by CheckSchema and compiled twice by the library (the
	// metaschema's format and pattern), so time goes with how many there
	// are, not with how long each is; except a one-pass pattern, which
	// Go's regexp analyses further when it compiles it, in time that grows
	// faster than its length: anchored, 95 distinct optional characters,
	// as many as the patterns' instruction total takes (103, measured on
	// a laptop at about 0.9 s and 22 MB a check: the worst found; with
	// 96 the pattern is no longer one-pass). That case is held to 4 s
	// (a shared CI runner took 2.1 s), the rest to 1 s.
	parseCases := []struct {
		name    string
		pattern func(i int) string
		within  time.Duration
	}{
		{"as many patterns as fit, a number each", func(i int) string { return fmt.Sprint(i) }, time.Second},
		{"patterns of 245 bytes that parse to nothing", func(i int) string {
			return strings.Repeat(`(?:.{1000}){0}`, 17) + fmt.Sprintf("%02d", i%100)
		}, time.Second},
		{"one-pass patterns of 95 optional characters", func(i int) string { return onePassPattern(i, 95) }, 4 * time.Second},
	}
	for _, c := range parseCases {
		schema := func(n int) []byte {
			props := make([]string, n)
			for i := range props {
				q, _ := json.Marshal(c.pattern(i))
				props[i] = fmt.Sprintf(`"%x":{"pattern":%s}`, i, q)
			}
			return []byte(`{"properties":{` + strings.Join(props, ",") + `}}`)
		}
		lo, hi := 1, MaxSchemaValues // CheckSchema passes at lo, not at hi
		require.NoError(t, CheckSchema(schema(lo)), c.name)
		require.Error(t, CheckSchema(schema(hi)), c.name)
		for hi-lo > 1 {
			if mid := (lo + hi) / 2; CheckSchema(schema(mid)) == nil {
				lo = mid
			} else {
				hi = mid
			}
		}
		s := schema(lo)
		for _, check := range []check{
			{"CheckSchema", func() { require.NoError(t, CheckSchema(s)) }},
			{"ValidateConfig", func() {
				_, err := ValidateConfig(s, []byte(`{}`))
				require.NoError(t, err)
			}},
			{"CheckRenderedConfig", func() { require.NoError(t, CheckRenderedConfig(s, nil, []byte(`{}`))) }},
			{"Effective", func() {
				_, err := Effective(s, []byte(`{}`))
				require.NoError(t, err)
			}},
		} {
			t.Run(c.name+"/"+check.name, func(t *testing.T) {
				took, peak := heapPeak(check.run)
				t.Logf("%d patterns, %d bytes: %v CPU, %d MB peak heap", lo, len(s), took, peak>>20)
				require.Less(t, peak, uint64(64<<20))
				if check.name == "CheckSchema" {
					require.Less(t, took, 500*time.Millisecond)
				} else {
					require.Less(t, took, c.within)
				}
			})
		}
	}

	// Names: the library keeps a location for every schema below a
	// property, its path of names. The longest paths inside the limits:
	// 14 nested names of MaxSchemaNameBytes (as deep as MaxSchemaDepth
	// lets properties nest above a leaf), above as many children as
	// CheckSchema takes. Spaces, which the library writes as %20 in a
	// location, and ~, which a pointer writes as ~0; a valid leaf (the
	// worst to compile) and one the metaschema refuses at every child.
	nameCases := []struct{ ch, leaf string }{
		{" ", `{"minLength":1}`}, {"~", `{"minLength":1}`}, {" ", `{"minLength":"x"}`},
	}
	for _, c := range nameCases {
		name := strings.Repeat(c.ch, (MaxSchemaNameBytes-1)/nameBytes(c.ch)) // and a digit
		schema := func(children int) []byte {
			props := make([]string, children)
			for i := range props {
				props[i] = fmt.Sprintf(`"%x":%s`, i, c.leaf)
			}
			s := `{"properties":{` + strings.Join(props, ",") + `}}`
			for i := range 14 {
				s = fmt.Sprintf(`{"properties":{"%s%d":%s}}`, name, i%10, s)
			}
			return []byte(s)
		}
		lo, hi := 1, MaxSchemaValues // CheckSchema passes at lo, not at hi
		require.NoError(t, CheckSchema(schema(lo)))
		require.Error(t, CheckSchema(schema(hi)))
		for hi-lo > 1 {
			if mid := (lo + hi) / 2; CheckSchema(schema(mid)) == nil {
				lo = mid
			} else {
				hi = mid
			}
		}
		s := schema(lo)
		valid := c.leaf == `{"minLength":1}`
		label := fmt.Sprintf("14 names of %q above %d children, leaf %s", name[:1], lo, c.leaf)
		measure(t, costOf(t, string(s)).weight, `{}`, []check{
			{label + "/ValidateConfig", func() {
				_, err := ValidateConfig(s, []byte(`{}`))
				require.Equal(t, valid, err == nil, err)
			}},
			{label + "/CheckRenderedConfig", func() {
				require.Equal(t, valid, CheckRenderedConfig(s, nil, []byte(`{}`)) == nil)
			}},
			{label + "/Effective", func() {
				_, err := Effective(s, []byte(`{}`))
				require.Equal(t, valid, err == nil, err)
			}},
		}, 3)
	}

	// Numbers: every bound of 64-character numbers with exponents of
	// 400, against as many of the config's slowest numbers as the limits
	// and the budget allow. The library reads each number into a big.Rat.
	n63 := "1." + strings.Repeat("7", 57) + "e400"
	numberSchema := `{"type":"object","properties":{"a":{"items":{"minimum":` + n63 + `,"exclusiveMinimum":` + n63 +
		`,"maximum":-` + n63 + `,"exclusiveMaximum":-` + n63 + `,"multipleOf":1.` + strings.Repeat("3", 56) + `e-400}}}}`
	require.NoError(t, CheckSchema([]byte(numberSchema)))
	numberCost := costOf(t, numberSchema)
	for _, v := range []string{"1e-400", "1." + strings.Repeat("9", 57) + "e-400"} {
		doc := func(n int) string { return `{"a":[` + strings.TrimSuffix(strings.Repeat(v+",", n), ",") + `]}` }
		n := most(func(n int) bool {
			d := []byte(doc(n))
			return !tooCostly(numberCost, d) && checkShape(d) == nil && len(d) <= MaxConfigBytes
		})
		config := doc(n)
		label := fmt.Sprintf("five 64-character bounds, %d numbers of %d characters", n, len(v))
		measure(t, numberCost.weight, config, []check{
			{label + "/ValidateConfig", func() {
				errs, err := ValidateConfig([]byte(numberSchema), []byte(config))
				require.NoError(t, err)
				require.NotEmpty(t, errs)
			}},
			{label + "/CheckRenderedConfig", func() {
				require.Error(t, CheckRenderedConfig([]byte(numberSchema), nil, []byte(config)))
			}},
			{label + "/Effective", func() {
				_, err := Effective([]byte(numberSchema), []byte(config))
				require.ErrorContains(t, err, "params do not match")
			}},
		}, 3)
	}

	// Number comparisons and oneOf members: the library reads both
	// numbers of an enum or const comparison, a bound or a uniqueItems
	// pair into a big.Rat, and builds an error for every failing member.
	// The shapes that took past 1 s or 64 MB before MaxNumberComparisons
	// and MemberWeight (up to 9.3 s and 78 MB), filled to the budget, as
	// a top-level array (depth 1, the most values): measured on a laptop
	// at about 0.5 s and 40 MB at most.
	l := "1." + strings.Repeat("9", 57) + "e-400"
	n52 := "1." + strings.Repeat("7", 52) + "e-399"
	entries := func(k int) string {
		e := make([]string, k)
		for i := range e {
			e[i] = fmt.Sprintf("1.%052de-399", i)
		}
		return "[" + strings.Join(e, ",") + "]"
	}
	bounds := `{"minimum":` + n63 + `,"exclusiveMinimum":` + n63 + `,"maximum":-` + n63 + `,"exclusiveMaximum":-` + n63 +
		`,"multipleOf":1.` + strings.Repeat("3", 56) + `e-400}`
	twenty := make([]string, 20)
	for i := range twenty {
		twenty[i] = "1." + strings.Repeat("9", 54) + fmt.Sprintf("%03d", i) + "e-400"
	}
	members := func(m string) string { return `{"oneOf":` + branches(32, m) + `}` }
	numberCases := []struct{ name, schema, leaf string }{
		{"enum of 100 numbers", `{"enum":` + entries(100) + `}`, l},
		{"oneOf of 32 enums of 10 numbers", members(`{"enum":` + entries(10) + `}`), l},
		{"oneOf of 32 number consts", members(`{"const":` + n52 + `}`), l},
		{"oneOf of 32 number consts, short numbers", members(`{"const":` + n52 + `}`), "-1e-400"},
		{"oneOf of 32 x five bounds", members(bounds), l},
		{"oneOf of 32 uniqueItems, arrays of 20", members(`{"uniqueItems":true,"minItems":1000}`), "[" + strings.Join(twenty, ",") + "]"},
		{"oneOf of 32 integer types", members(`{"type":"integer"}`), l},
		{"oneOf of 32 consts of 1, strings", members(`{"const":1}`), `"zz"`},
		{"oneOf of 32 consts of 1", members(`{"const":1}`), "1.5"},
		{"oneOf of 32 one-entry enums", members(`{"enum":[` + n52 + `]}`), "1.5"},
		{"oneOf of 32 string types", members(`{"type":"string"}`), "true"},
	}
	for _, c := range numberCases {
		schema := `{"items":` + c.schema + `}`
		require.NoError(t, CheckSchema([]byte(schema)), c.name)
		cost := costOf(t, schema)
		n := most(func(n int) bool {
			d := []byte(numberArray(n, c.leaf))
			return !tooCostly(cost, d) && checkShape(d) == nil && len(d) <= MaxConfigBytes
		})
		config := numberArray(n, c.leaf)
		label := fmt.Sprintf("%s, %d items", c.name, n)
		t.Logf("%s: number weight %d, %d comparisons", label, cost.number, numberComparisons(cost.number, []byte(config)))
		measure(t, cost.weight, config, []check{
			{label + "/ValidateConfig", func() {
				errs, err := ValidateConfig([]byte(schema), []byte(config))
				require.NoError(t, err)
				require.NotEmpty(t, errs)
			}},
			{label + "/CheckRenderedConfig", func() {
				require.Error(t, CheckRenderedConfig([]byte(schema), nil, []byte(config)))
			}},
		}, 3)
	}
}

// onePassPattern is ^, k optional characters, all distinct while k is
// at most 97, starting at the i-th of the printable ASCII characters
// (letters, digits, then the rest, metacharacters escaped), and $.
func onePassPattern(i, k int) string {
	var chars []string
	for _, r := range "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!#%&',-:;<=>@_`~ \"/" {
		chars = append(chars, string(r))
	}
	for _, r := range `.+*()[]{}|^$?\` {
		chars = append(chars, `\`+string(r))
	}
	var b strings.Builder
	b.WriteString("^")
	for j := range k {
		b.WriteString(chars[(i+j)%len(chars)] + "?")
	}
	b.WriteString("$")
	return b.String()
}

// heapPeak runs f and returns the CPU time the process spent meanwhile
// (user and system: what the check costs, whatever other test binaries
// run beside it) and how far HeapAlloc, sampled every 5 ms, rose above
// where it started.
func heapPeak(f func()) (time.Duration, uint64) {
	var m runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m)
	base := m.HeapAlloc
	var most atomic.Uint64
	most.Store(base)
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		var m runtime.MemStats
		for {
			runtime.ReadMemStats(&m)
			if m.HeapAlloc > most.Load() {
				most.Store(m.HeapAlloc)
			}
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
	}()
	start := cpuTime()
	f()
	took := cpuTime() - start
	close(stop)
	<-stopped
	return took, most.Load() - base
}

// cpuTime is the user and system CPU time the process has used.
func cpuTime() time.Duration {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		panic(err)
	}
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}

// probeSchema and probeParams are the final review's probe of Effective's
// message: params inside every limit and the cost budget whose errors
// each sit at a location of about 7.5 KiB. depth levels of
// additionalProperties objects end in numbers; the params nest depth
// objects under keys of 250 bytes and more, and hold n strings there.
func probeSchema(depth int) string {
	return strings.Repeat(`{"type":"object","additionalProperties":`, depth) +
		`{"type":"object","additionalProperties":{"type":"number"}}` + strings.Repeat(`}`, depth)
}

func probeParams(depth, n int) string {
	key := strings.Repeat("k", 250)
	var b strings.Builder
	for i := range depth {
		fmt.Fprintf(&b, `{"%s%d":`, key, i)
	}
	b.WriteString("{")
	for i := range n {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, `"%d":"x"`, i)
	}
	b.WriteString("}" + strings.Repeat("}", depth))
	return b.String()
}

// TestEffectiveMessageBounded: errors at long locations, as many as the
// budget lets through, give a message under MaxMessageBytes, each
// location cut to MaxMessagePointerBytes, at a cost inside the check
// budget: the message is built from the first errors, never from all of
// them. With 64 sensitive locations that share the errors' first 195
// bytes (three property names of MaxSchemaNameBytes), hiding costs little
// more (measured on a laptop: 5 MB peak heap and about 30 ms CPU for the
// probe, 70 ms with the locations; before the message was bounded, 204
// MB, 0.5 s and a message of 45.7 MB).
func TestEffectiveMessageBounded(t *testing.T) {
	name := strings.Repeat("k", MaxSchemaNameBytes-1)
	var marked []string
	for i := range MaxSensitivePaths {
		marked = append(marked, fmt.Sprintf(`"s%d":{"x-sensitive":true}`, i))
	}
	// The probe's first three levels as properties named as long as a
	// schema name may be, the third holding the sensitive members; the
	// params' keys below them are the probe's 250-byte keys.
	sensitive := `{"type":"object","properties":{"` + name + `0":{"type":"object","properties":{"` + name +
		`1":{"type":"object","properties":{"` + name + `2":{"type":"object","properties":{` + strings.Join(marked, ",") +
		`},"additionalProperties":` + probeSchema(22) + `}}}}}}}`
	sensitiveParams := `{"` + name + `0":{"` + name + `1":{"` + name + `2":` + probeParams(23, 6000) + `}}}`
	for _, c := range []struct {
		name, schema, params string
		paths                int
	}{
		{"probe", probeSchema(30), probeParams(30, 6000), 0},
		{"probe with sensitive locations", sensitive, sensitiveParams, MaxSensitivePaths},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.NoError(t, CheckSchema([]byte(c.schema)))
			require.Len(t, SensitivePaths([]byte(c.schema)), c.paths)
			require.NoError(t, CheckParamsShape([]byte(c.params)))
			require.False(t, tooCostly(costOf(t, c.schema), []byte(c.params)), "the probe is inside the budget")

			var err error
			run := func() { _, err = Effective([]byte(c.schema), []byte(c.params)) }
			if testing.Short() || raceEnabled {
				run()
			} else {
				took, peak := heapPeak(run)
				t.Logf("%d bytes of params: %v CPU, %d MB peak heap", len(c.params), took, peak>>20)
				require.Less(t, peak, uint64(16<<20))
				require.Less(t, took, 500*time.Millisecond)
			}
			require.Error(t, err)
			msg := err.Error()
			t.Logf("message of %d bytes", len(msg))
			require.LessOrEqual(t, len(msg), MaxMessageBytes)
			require.True(t, strings.HasPrefix(msg, "params do not match the pipeline's params schema: at '/"), msg)
			require.Contains(t, msg, "…': got string, want number")
			require.Contains(t, msg, fmt.Sprintf("; and %d more", 6000-renderedErrorLimit))
			require.Equal(t, renderedErrorLimit, strings.Count(msg, "at '"), msg)
			for _, part := range strings.Split(msg, "at '")[1:] {
				loc, _, ok := strings.Cut(part, "': ")
				require.True(t, ok, part)
				require.LessOrEqual(t, len(loc), MaxMessagePointerBytes+len("…"))
			}
		})
	}
}

// TestMessagePointersCut: a location in a message is cut to
// MaxMessagePointerBytes, ending in "…", in Effective, CheckRenderedConfig
// and ValidateConfig alike; a shorter one is written whole.
func TestMessagePointersCut(t *testing.T) {
	long := strings.Repeat("k", 200)
	schema := `{"type":"object","additionalProperties":{"type":"object","additionalProperties":{"type":"number"}}}`
	doc := `{"` + long + `":{"` + long + `":"x"}}`
	full := "/" + long + "/" + long
	cut := full[:MaxMessagePointerBytes] + "…"

	_, err := Effective([]byte(schema), []byte(doc))
	require.EqualError(t, err, "params do not match the pipeline's params schema: at '"+cut+"': got string, want number")
	require.EqualError(t, CheckRenderedConfig([]byte(schema), nil, []byte(doc)), "at '"+cut+"': must be number")
	errs, err := ValidateConfig([]byte(schema), []byte(doc))
	require.NoError(t, err)
	require.Equal(t, []ConfigError{{Path: cut, Message: "must be number"}}, errs)

	short := `{"a":{"b":"x"}}`
	_, err = Effective([]byte(schema), []byte(short))
	require.EqualError(t, err, "params do not match the pipeline's params schema: at '/a/b': got string, want number")
}

// TestMessageCapped: one error's text is cut to MaxErrorMessageBytes (the
// library lists every property not allowed), a string the schema supplies
// to MaxMessagePointerBytes (a required name: CheckSchema now refuses one
// over MaxSchemaNameBytes, so the cut is checked on configText directly),
// and a message longer than MaxMessageBytes is cut there; each cut ends in
// "…".
func TestMessageCapped(t *testing.T) {
	props := make([]string, 100)
	for i := range props {
		props[i] = fmt.Sprintf(`"property-%04d":1`, i)
	}
	objects := make([]string, 12)
	for i := range objects {
		objects[i] = fmt.Sprintf(`"o%02d":{%s}`, i, strings.Join(props, ","))
	}
	_, err := Effective([]byte(`{"type":"object","additionalProperties":{"type":"object","additionalProperties":false}}`),
		[]byte(`{`+strings.Join(objects, ",")+`}`))
	require.Error(t, err)
	msg := err.Error()
	require.Len(t, msg, MaxMessageBytes)
	require.True(t, strings.HasPrefix(msg, "params do not match the pipeline's params schema: at '/o00': additional properties "+
		"'property-0000', 'property-0001', "), msg[:200])
	require.True(t, strings.HasSuffix(msg, "…"))
	first, _, _ := strings.Cut(strings.TrimPrefix(msg, "params do not match the pipeline's params schema: at '/o00': "), "; at '/o01'")
	require.Len(t, first, MaxErrorMessageBytes+len("…"))

	name := strings.Repeat("n", 10<<10)
	err = CheckRenderedConfig([]byte(`{"required":["`+name+`"]}`), nil, []byte(`{}`))
	require.EqualError(t, err, "the image's config schema is over a limit: schema has a name longer than 64 bytes")
	require.Equal(t, "required: "+name[:MaxMessagePointerBytes]+"…",
		configText(locError{kind: &kind.Required{Missing: []string{name}}, prop: name}))
	require.Equal(t, name[:MaxMessagePointerBytes]+"…", capText(name, MaxMessagePointerBytes))
	require.Equal(t, strings.Repeat("é", 127)+"…", capText(strings.Repeat("é", 200), MaxMessagePointerBytes-1),
		"cut at a character boundary")
	require.Equal(t, name[:MaxMessagePointerBytes], capText(name[:MaxMessagePointerBytes], MaxMessagePointerBytes))

	// A required name at the limit, under a location of document keys
	// past the cut: both written as the limits allow.
	short := strings.Repeat("r", MaxSchemaNameBytes)
	key := strings.Repeat("k", 200)
	err = CheckRenderedConfig([]byte(`{"additionalProperties":{"additionalProperties":{"required":["`+short+`"]}}}`), nil,
		[]byte(`{"`+key+`":{"`+key+`":{}}}`))
	require.EqualError(t, err, "at '"+("/" + key + "/" + key)[:MaxMessagePointerBytes]+"…': required: "+short)
}

// TestMessageBuildBounded: a message or an answer costs what the errors
// it keeps cost, whatever the schema and the document supply: the final
// review's shapes (thousands of errors, each about a 60 KB const), inside
// every limit and the budget, through Effective, CheckRenderedConfig and
// ValidateConfig. Its other shapes, a required name of 60 KB and 100 of
// 600 bytes, are now refused by the name limit before any check, and 100
// required names at the limit take their place.
func TestMessageBuildBounded(t *testing.T) {
	membersOf := func(n int, value string) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = fmt.Sprintf(`"%d":%s`, i, value)
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	requiredOf := func(length int) string {
		var names []string
		for i := range 100 {
			names = append(names, fmt.Sprintf(`"%s%03d"`, strings.Repeat("r", length-3), i))
		}
		return `{"type":"object","additionalProperties":{"type":"object","required":[` + strings.Join(names, ",") + `]}}`
	}
	refused := []struct{ name, schema, doc string }{
		{"100 required names of 600 B, 4000 objects", requiredOf(603), membersOf(4000, `{}`)},
		{"one required name of 60 KB, 9000 objects", `{"type":"object","additionalProperties":{"type":"object","required":["` +
			strings.Repeat("n", 60000) + `"]}}`, membersOf(9000, `{}`)},
	}
	for _, c := range refused {
		const want = "schema has a name longer than 64 bytes"
		_, err := Effective([]byte(c.schema), []byte(c.doc))
		require.EqualError(t, err, "the pipeline's params schema is over a limit: "+want, c.name)
		require.EqualError(t, CheckRenderedConfig([]byte(c.schema), nil, []byte(c.doc)),
			"the image's config schema is over a limit: "+want, c.name)
		_, err = ValidateConfig([]byte(c.schema), []byte(c.doc))
		require.EqualError(t, err, want, c.name)
	}
	cases := []struct{ name, schema, doc string }{
		{"const of 60 KB, 9000 values", `{"type":"object","additionalProperties":{"const":"` + strings.Repeat("c", 60000) + `"}}`,
			membersOf(9000, `"x"`)},
		{"100 required names of 64 B, 4000 objects", requiredOf(MaxSchemaNameBytes), membersOf(4000, `{}`)},
	}
	// The most a ValidateConfig answer may hold: its paths and messages.
	answerBound := ConfigErrorLimit * (MaxMessagePointerBytes + len("…") + MaxErrorMessageBytes + len("…"))
	for _, c := range cases {
		require.NoError(t, CheckSchema([]byte(c.schema)), c.name)
		require.NoError(t, CheckParamsShape([]byte(c.doc)), c.name)
		require.NoError(t, checkShape([]byte(c.doc)), c.name)
		require.False(t, tooCostly(costOf(t, c.schema), []byte(c.doc)), c.name)
		checks := []struct {
			name string
			run  func() int // the answer's size in bytes
		}{
			{"Effective", func() int {
				_, err := Effective([]byte(c.schema), []byte(c.doc))
				require.ErrorContains(t, err, "params do not match")
				return len(err.Error())
			}},
			{"CheckRenderedConfig", func() int {
				err := CheckRenderedConfig([]byte(c.schema), nil, []byte(c.doc))
				require.Error(t, err)
				return len(err.Error())
			}},
			{"ValidateConfig", func() int {
				errs, err := ValidateConfig([]byte(c.schema), []byte(c.doc))
				require.NoError(t, err)
				require.NotEmpty(t, errs)
				n := 0
				for _, e := range errs {
					require.LessOrEqual(t, len(e.Message), MaxErrorMessageBytes+len("…"))
					n += len(e.Path) + len(e.Message)
				}
				return n
			}},
		}
		for _, check := range checks {
			t.Run(c.name+"/"+check.name, func(t *testing.T) {
				var size int
				run := func() { size = check.run() }
				if testing.Short() || raceEnabled {
					run()
				} else {
					took, peak := heapPeak(run)
					t.Logf("%v CPU, %d MB peak heap, answer of %d bytes", took, peak>>20, size)
					require.Less(t, peak, uint64(32<<20))
					require.Less(t, took, 500*time.Millisecond)
				}
				if check.name == "ValidateConfig" {
					require.LessOrEqual(t, size, answerBound)
				} else {
					require.LessOrEqual(t, size, MaxMessageBytes)
				}
			})
		}
	}
}

// TestCompileErrorBounded: a schema that does not compile, its errors in
// the thousands at locations past the cut (4 nested names of
// MaxSchemaNameBytes), gives each check a message under MaxMessageBytes,
// its errors listed as a document's are. The shape of the review, one
// property name of 18,000 bytes, is refused by the name limit first.
func TestCompileErrorBounded(t *testing.T) {
	props := make([]string, 1800)
	for i := range props {
		props[i] = fmt.Sprintf(`"%x":{"minLength":"x"}`, i)
	}
	children := `{"properties":{` + strings.Join(props, ",") + `}}`
	const longName = "schema has a name longer than 64 bytes"
	refused := []byte(`{"properties":{"` + strings.Repeat("n", 18000) + `":` + children + `}}`)
	_, err := Effective(refused, []byte(`{}`))
	require.EqualError(t, err, "the pipeline's params schema is over a limit: "+longName)
	require.EqualError(t, CheckRenderedConfig(refused, nil, []byte(`{}`)), "the image's config schema is over a limit: "+longName)
	_, err = ValidateConfig(refused, []byte(`{}`))
	require.EqualError(t, err, longName)

	s := children
	for i := range 4 {
		s = fmt.Sprintf(`{"properties":{"%s%d":%s}}`, strings.Repeat("n", MaxSchemaNameBytes-1), i, s)
	}
	schema := []byte(s)
	require.NoError(t, CheckSchema(schema))
	_, err = Effective(schema, []byte(`{}`))
	require.Error(t, err)
	require.LessOrEqual(t, len(err.Error()), MaxMessageBytes)
	require.True(t, strings.HasPrefix(err.Error(), `the pipeline's params schema is invalid: "runnel:params-schema.json#" is not valid against metaschema: at '`), err.Error()[:200])
	require.Contains(t, err.Error(), "…': got string, want integer")
	require.Contains(t, err.Error(), " more")
	err = CheckRenderedConfig(schema, nil, []byte(`{}`))
	require.Error(t, err)
	require.LessOrEqual(t, len(err.Error()), MaxMessageBytes)
	_, err = ValidateConfig(schema, []byte(`{}`))
	require.Error(t, err)
	require.LessOrEqual(t, len(err.Error()), MaxMessageBytes)

	// A few errors read as the library's, its group lines left out.
	_, err = Effective([]byte(`{"properties":{"a":{"minLength":"x","maxLength":-1}}}`), []byte(`{}`))
	require.EqualError(t, err, `the pipeline's params schema is invalid: "runnel:params-schema.json#" is not valid against metaschema: `+
		`at '': 'allOf' failed; at '/properties/a': 'allOf' failed; at '/properties/a/maxLength': minimum: got -1, want 0; `+
		`at '/properties/a/minLength': got string, want integer`)
}
