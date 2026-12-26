package params

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"runnel.stream/runnel/api/v1alpha1"
)

// effective is Effective with params given as JSON text, failing the test on error.
func effective(t *testing.T, schema, params string) map[string]any {
	t.Helper()
	var s []byte
	if schema != "" {
		s = []byte(schema)
	}
	p, err := Effective(s, []byte(params))
	require.NoError(t, err)
	return p
}

func render(t *testing.T, config string, p map[string]any) string {
	t.Helper()
	out, err := RenderConfig([]byte(config), p)
	require.NoError(t, err)
	return string(out)
}

func TestTypedReplacement(t *testing.T) {
	p := effective(t, "", `{"n":5,"o":{"a":1},"b":true}`)
	got := render(t, `{"n":"{{$.n}}","o":"{{$.o}}","s":"x-{{$.n}}-y","deep":[{"k":"{{$.b}}"}]}`, p)
	require.JSONEq(t, `{"n":5,"o":{"a":1},"s":"x-5-y","deep":[{"k":true}]}`, got)
}

func TestTypedReplacementSpacesAndArrays(t *testing.T) {
	p := effective(t, "", `{"l":[1,"a",null],"s":"text"}`)
	got := render(t, `{"l":"{{ $.l }}","s":"{{$.s}}","t":"<{{$.l}}>"}`, p)
	require.JSONEq(t, `{"l":[1,"a",null],"s":"text","t":"<[1,\"a\",null]>"}`, got)
}

func TestNestedPath(t *testing.T) {
	p := effective(t, "", `{"source":{"bucket":"raw","opts":{"region":"eu"}}}`)
	got := render(t, `{"b":"{{$.source.bucket}}","r":"s3://{{$.source.bucket}}/{{$.source.opts.region}}","o":"{{$.source.opts}}"}`, p)
	require.JSONEq(t, `{"b":"raw","r":"s3://raw/eu","o":{"region":"eu"}}`, got)
	require.Equal(t, "raw", RenderText("{{$.source.bucket}}", p))
	// A path through a non-object is missing.
	require.Equal(t, "", RenderText("{{$.source.bucket.x}}", p))
}

func TestNumbersSurvive(t *testing.T) {
	p := effective(t, `{"properties":{"big":{"type":"integer"},"f":{"type":"number"}}}`,
		`{"big":12345678901234567890,"f":1.50}`)
	got := render(t, `{"big":"{{$.big}}","f":"{{$.f}}","lit":1.50,"keep":12345678901234567890}`, p)
	require.Equal(t, `{"big":12345678901234567890,"f":1.50,"keep":12345678901234567890,"lit":1.50}`, got)
	require.Equal(t, "12345678901234567890 1.50", RenderText("{{$.big}} {{$.f}}", p))
}

func TestRenderConfigChangesNothingElse(t *testing.T) {
	config := `{"z":"<a&b>","a":{"n":[1,2.0,{"x":null}],"t":true},"s":"{{ not a placeholder }}","u":"ü"}`
	got := render(t, config, map[string]any{})
	require.JSONEq(t, config, got)
	require.Contains(t, got, `"<a&b>"`, "no HTML escaping")

	out, err := RenderConfig(nil, map[string]any{})
	require.NoError(t, err)
	require.Nil(t, out)

	_, err = RenderConfig([]byte(`{"a":`), map[string]any{})
	require.Error(t, err)
}

func TestDefaults(t *testing.T) {
	schema := `{
		"type":"object",
		"properties":{
			"n":{"type":"integer","default":7},
			"opt":{"type":"string"},
			"src":{"type":"object","properties":{"bucket":{"type":"string","default":"raw"},"region":{"type":"string","default":"eu"}}},
			"made":{"type":"object","default":{"a":1},"properties":{"b":{"type":"integer","default":2}}},
			"absent":{"type":"object","properties":{"c":{"type":"integer","default":3}}}
		}
	}`
	p := effective(t, schema, `{"src":{"region":"us"}}`)

	require.JSONEq(t, `{"n":7,"src":{"bucket":"raw","region":"us"},"made":{"a":1,"b":2}}`,
		render(t, `{"n":"{{$.n}}","src":"{{$.src}}","made":"{{$.made}}"}`, p))
	// Missing optional without default: null in config, empty in text.
	require.JSONEq(t, `{"opt":null,"c":null}`, render(t, `{"opt":"{{$.opt}}","c":"{{$.absent.c}}"}`, p))
	require.Equal(t, "[]", RenderText("[{{$.opt}}]", p))
	// A default only fills a parent object that exists.
	require.NotContains(t, p, "absent")

	// Given values win over defaults; the schema's default is not shared.
	p2 := effective(t, schema, `{"n":1}`)
	require.Equal(t, "1", RenderText("{{$.n}}", p2))
	p2["made"].(map[string]any)["a"] = "changed"
	p3 := effective(t, schema, `{}`)
	require.Equal(t, `{"a":1,"b":2}`, RenderText("{{$.made}}", p3))
}

func TestRequiredMissing(t *testing.T) {
	schema := `{"type":"object","required":["bucket"],"properties":{"bucket":{"type":"string"}}}`
	_, err := Effective([]byte(schema), []byte(`{}`))
	require.Error(t, err)
	require.Contains(t, err.Error(), "bucket")

	// A default satisfies required.
	schema = `{"type":"object","required":["bucket"],"properties":{"bucket":{"type":"string","default":"raw"}}}`
	p := effective(t, schema, `{}`)
	require.Equal(t, "raw", p["bucket"])
}

func TestWrongType(t *testing.T) {
	schema := `{"type":"object","properties":{"count":{"type":"integer"},"src":{"type":"object","properties":{"bucket":{"type":"string"}}}}}`
	_, err := Effective([]byte(schema), []byte(`{"count":"five"}`))
	require.Error(t, err)
	require.Contains(t, err.Error(), "count")

	_, err = Effective([]byte(schema), []byte(`{"src":{"bucket":3}}`))
	require.Error(t, err)
	require.Contains(t, err.Error(), "bucket")
}

func TestEffectiveEdgeCases(t *testing.T) {
	// No schema: anything goes, empty params are an empty object.
	p, err := Effective(nil, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]any{}, p)
	p, err = Effective(nil, []byte("null"))
	require.NoError(t, err)
	require.Equal(t, map[string]any{}, p)
	p, err = Effective([]byte("null"), []byte(`{"x":1}`))
	require.NoError(t, err)
	require.Contains(t, p, "x")

	// Params must be a JSON object.
	_, err = Effective(nil, []byte(`[1]`))
	require.Error(t, err)
	_, err = Effective(nil, []byte(`{"x":`))
	require.Error(t, err)

	// An invalid schema is reported as such.
	_, err = Effective([]byte(`{"type":"nonsense"}`), []byte(`{}`))
	require.ErrorContains(t, err, "params schema is invalid")
	_, err = Effective([]byte(`{"type":`), []byte(`{}`))
	require.ErrorContains(t, err, "params schema is invalid")
}

func TestTextForms(t *testing.T) {
	p := map[string]any{
		"o": map[string]any{"b": []any{1, "x"}, "a": "<&>"},
		"s": "plain",
		"t": true,
		"z": nil,
	}
	require.Equal(t, `{"a":"<&>","b":[1,"x"]}`, RenderText("{{$.o}}", p))
	require.Equal(t, "plain-true-", RenderText("{{$.s}}-{{$.t}}-{{$.z}}", p))
	require.Equal(t, "", RenderText("{{$.missing}}", p))
	for _, s := range []string{"{{ notaplaceholder }}", "${HOME}", "{{$.a-b}}", "{{$.s", "{}", "{{.s}}"} {
		require.Equal(t, s, RenderText(s, p))
	}
}

func spec(schema string, node v1alpha1.Node) v1alpha1.PipelineSpec {
	s := v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "ok", Image: "busybox"}, node}}
	if schema != "" {
		s.Params = &apiextensionsv1.JSON{Raw: []byte(schema)}
	}
	return s
}

func TestUnknownPlaceholder(t *testing.T) {
	const schema = `{"properties":{"bucket":{"type":"string"},"src":{"type":"object"}}}`
	cases := map[string]v1alpha1.Node{
		"args":    {Args: []string{"--bucket", "{{$.bukcet}}"}},
		"config":  {Config: &apiextensionsv1.JSON{Raw: []byte(`{"x":[{"y":"s3://{{ $.bukcet }}"}]}`)}},
		"command": {Command: []string{"/bin/sh", "-c", "echo {{$.bukcet.x}}"}},
		"env":     {Env: []corev1.EnvVar{{Name: "B", Value: "{{$.bukcet}}"}}},
	}
	for field, node := range cases {
		t.Run(field, func(t *testing.T) {
			node.ID = "reader"
			node.Image = "busybox"
			err := CheckPlaceholders(spec(schema, node))
			require.Error(t, err)
			require.Contains(t, err.Error(), "reader")
			require.Contains(t, err.Error(), field)
			require.Contains(t, err.Error(), "bukcet")
		})
	}
}

func TestKnownPlaceholders(t *testing.T) {
	const schema = `{"properties":{"bucket":{"type":"string"},"src":{"type":"object"}}}`
	node := v1alpha1.Node{
		ID: "reader", Image: "busybox",
		Command: []string{"{{$.bucket}}"},
		Args:    []string{"{{ $.src.anything.deep }}", "{{ not ours }}"},
		Config:  &apiextensionsv1.JSON{Raw: []byte(`{"a":"{{$.bucket}}","n":3}`)},
		Env:     []corev1.EnvVar{{Name: "B", Value: "{{$.src}}"}, {Name: "R", ValueFrom: &corev1.EnvVarSource{}}},
	}
	require.NoError(t, CheckPlaceholders(spec(schema, node)))

	// Without a schema, or without properties, names are not checked.
	node.Args = []string{"{{$.whatever}}"}
	require.NoError(t, CheckPlaceholders(spec("", node)))
	require.NoError(t, CheckPlaceholders(spec(`{"type":"object"}`, node)))
}

func TestMalformedPlaceholder(t *testing.T) {
	const schema = `{"properties":{"a":{"type":"string"}}}`
	for _, bad := range []string{"{{$.a-b}}", "x {{$.a", "{{ $.1a }}", "{{$.a.}}"} {
		t.Run(bad, func(t *testing.T) {
			node := v1alpha1.Node{ID: "reader", Image: "busybox", Env: []corev1.EnvVar{{Name: "A", Value: bad}}}
			err := CheckPlaceholders(spec(schema, node))
			require.Error(t, err)
			require.Contains(t, err.Error(), "reader")
			require.Contains(t, err.Error(), "env")
			require.Contains(t, err.Error(), "malformed")
		})
	}
}

// kubeletFields builds a node with s in command, args or an env value.
var kubeletFields = map[string]func(s string) v1alpha1.Node{
	"command": func(s string) v1alpha1.Node { return v1alpha1.Node{Command: []string{"/bin/run", s}} },
	"args":    func(s string) v1alpha1.Node { return v1alpha1.Node{Args: []string{s}} },
	"env":     func(s string) v1alpha1.Node { return v1alpha1.Node{Env: []corev1.EnvVar{{Name: "V", Value: s}}} },
}

// TestPlaceholderInsideReference: a placeholder inside a $(...) reference
// the author opened could close it with its value and read any variable of
// the pod; escaping cannot prevent that.
func TestPlaceholderInsideReference(t *testing.T) {
	const schema = `{"properties":{"v":{"type":"string"}}}`
	for field, mk := range kubeletFields {
		for _, s := range []string{"$({{$.v}}", "$(PREFIX_{{$.v}})", "$({{$.v}})", "a $$ $(X_{{ $.v }}", "$(A)$({{$.v}}"} {
			t.Run(field+" "+s, func(t *testing.T) {
				node := mk(s)
				node.ID, node.Image = "reader", "busybox"
				err := CheckPlaceholders(spec(schema, node))
				require.Error(t, err)
				require.Contains(t, err.Error(), `node "reader"`)
				require.Contains(t, err.Error(), field)
				require.Contains(t, err.Error(), "{{")
				require.Contains(t, err.Error(), "$.v")
				require.Contains(t, err.Error(), "env var")
			})
		}
	}
}

func TestPlaceholderOutsideReference(t *testing.T) {
	const schema = `{"properties":{"v":{"type":"string"}}}`
	// "$($(X)" is one reference, closed by the first ")".
	safe := []string{"$$({{$.v}})", "$(HOME) {{$.v}}", "${{$.v}}", "$$$$({{$.v}}", "{{$.v}} $(HOME)", "$(A)$(B){{$.v}}",
		"$($(X){{$.v}}"}
	for field, mk := range kubeletFields {
		for _, s := range safe {
			t.Run(field+" "+s, func(t *testing.T) {
				node := mk(s)
				node.ID, node.Image = "reader", "busybox"
				require.NoError(t, CheckPlaceholders(spec(schema, node)))
			})
		}
	}
	// The kubelet expands each element on its own: a reference left open
	// in one element does not reach the next.
	for field, mk := range map[string]func() v1alpha1.Node{
		"command": func() v1alpha1.Node { return v1alpha1.Node{Command: []string{"/bin/run", "$(A", "{{$.v}}"}} },
		"args":    func() v1alpha1.Node { return v1alpha1.Node{Args: []string{"$(A", "{{$.v}}"}} },
	} {
		node := mk()
		node.ID, node.Image = "reader", "busybox"
		require.NoError(t, CheckPlaceholders(spec(schema, node)), field)
	}
	// The kubelet does not expand config.
	for _, s := range []string{"$({{$.v}}", "$(PREFIX_{{$.v}})", "$({{$.v}})"} {
		node := v1alpha1.Node{ID: "reader", Image: "busybox", Config: &apiextensionsv1.JSON{Raw: []byte(`{"a":"` + s + `"}`)}}
		require.NoError(t, CheckPlaceholders(spec(schema, node)), s)
	}
}

func TestCheckPlaceholdersReportsAll(t *testing.T) {
	const schema = `{"properties":{"a":{"type":"string"}}}`
	node := v1alpha1.Node{ID: "reader", Image: "busybox", Args: []string{"{{$.x}}"}, Command: []string{"{{$.y}}"}}
	err := CheckPlaceholders(spec(schema, node))
	require.ErrorContains(t, err, `"x"`)
	require.ErrorContains(t, err, `"y"`)
}

func TestSchemaExternalRefsRefused(t *testing.T) {
	const secret = "top-secret-file-content"
	path := filepath.Join(t.TempDir(), "secret.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"type":"string","enum":["`+secret+`"]}`), 0o600))

	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte(`{"type":"string"}`))
	}))
	defer srv.Close()

	for _, ref := range []string{"file://" + path, srv.URL + "/schema.json"} {
		schema := `{"properties":{"a":{"$ref":"` + ref + `"}}}`
		_, err := Effective([]byte(schema), []byte(`{"a":"x"}`))
		require.ErrorContains(t, err, "params schema is invalid", ref)
		require.NotContains(t, err.Error(), secret)
	}
	require.Zero(t, requests.Load(), "the test server must receive no request")
}

func TestMessagesDeterministic(t *testing.T) {
	const schema = `{"properties":{"a":{"type":"integer"},"b":{"type":"integer"},"c":{"type":"integer"},"d":{"type":"integer"}},"required":["e","f"]}`
	node := v1alpha1.Node{ID: "reader", Image: "busybox", Config: &apiextensionsv1.JSON{Raw: []byte(
		`{"k1":"{{$.x1}}","k2":"{{$.x2}}","k3":{"z":"{{$.x3}}","y":"{{$.x4}}"},"k4":"{{$.a-b}}","k5":"{{$.c-d}}"}`)}}
	s := spec(schema, node)
	first := CheckPlaceholders(s).Error()
	_, err := Effective([]byte(schema), []byte(`{"a":"1","b":"2","c":"3","d":"4"}`))
	firstEff := err.Error()
	for range 50 {
		require.Equal(t, first, CheckPlaceholders(s).Error())
		_, err := Effective([]byte(schema), []byte(`{"a":"1","b":"2","c":"3","d":"4"}`))
		require.Equal(t, firstEff, err.Error())
	}
}

func TestMalformedWithoutProperties(t *testing.T) {
	node := v1alpha1.Node{ID: "reader", Image: "busybox", Args: []string{"{{$.a-b}}"}}
	for _, schema := range []string{"", `{"type":"object"}`} {
		err := CheckPlaceholders(spec(schema, node))
		require.ErrorContains(t, err, "malformed")
		require.ErrorContains(t, err, "reader")
		require.ErrorContains(t, err, "args")
	}
}

func TestRenderTextWithEscapesOnlySubstitutions(t *testing.T) {
	p := map[string]any{"v": "$(HOME)", "n": json.Number("3")}
	var befores []string
	escape := func(before, v string) string {
		befores = append(befores, before)
		return "<" + strings.ReplaceAll(v, "$", "$$") + ">"
	}
	require.Equal(t, "$(A) <$$(HOME)><3> x", RenderTextWith("$(A) {{$.v}}{{$.n}} x", p, escape))
	// before is the output rendered so far, escaped values included.
	require.Equal(t, []string{"$(A) ", "$(A) <$$(HOME)>"}, befores)
	require.Equal(t, RenderText("$(A) {{$.v}}", p), RenderTextWith("$(A) {{$.v}}", p, nil))
	require.Equal(t, "$(A) $(HOME)", RenderText("$(A) {{$.v}}", p))
}

// libraryAccepts reports whether the library, with the schema compiled
// as this package compiles it, accepts doc: the reference the checks
// built on it are compared with.
func libraryAccepts(t *testing.T, schema, doc string) bool {
	t.Helper()
	schemaDoc, err := decode([]byte(schema))
	require.NoError(t, err)
	compiled, err := compile(schemaDoc)
	require.NoError(t, err)
	value, err := decode([]byte(doc))
	require.NoError(t, err)
	return compiled.Validate(value) == nil
}

// TestCheckRenderedConfig: the run-start check of a rendered config
// passes and fails exactly as the library does, placeholders and size
// excusing nothing, and its message is made from the schema alone: it
// never quotes a value of the config.
func TestCheckRenderedConfig(t *testing.T) {
	schema := `{"type":"object","required":["url"],"properties":{
		"url":{"type":"string"},
		"token":{"type":"string","pattern":"^tok_"},
		"mode":{"enum":["fast","slow"]},
		"k":{"const":"fixed"},
		"n":{"type":"integer","minimum":1},
		"when":{"type":"string","format":"date-time"},
		"text":{"type":"string","maxLength":3}}}`
	cases := []string{
		`{"url":"x"}`,
		`{"url":"x","token":"tok_1"}`,
		`{"url":"x","token":"hunter2-SECRET"}`,
		`{"url":"x","token":"{{$.secret}}"}`,
		`{"url":"x","text":"pre {{$.x}}"}`,
		`{"url":"x","mode":"swordfish1","k":"trustno4","n":0}`,
		`{"url":"x","when":"letmein3"}`,
		`{"token":5}`,
		`[]`,
		`{"url":"x","n":1.5}`,
		`{"url":"` + strings.Repeat("v", 300<<10) + `"}`,
	}
	for _, c := range cases {
		got := CheckRenderedConfig([]byte(schema), []byte(c), []byte(c))
		require.Equal(t, libraryAccepts(t, schema, c), got == nil, c)
		if got == nil {
			continue
		}
		for _, v := range []string{"hunter2-SECRET", "swordfish1", "trustno4", "letmein3", "{{$.secret}}", "pre {{"} {
			require.NotContains(t, got.Error(), v, c)
		}
		require.NotContains(t, got.Error(), "\n")
	}

	// A field that is one placeholder keeps the keyword's own message, as
	// it names nothing below the field.
	err := CheckRenderedConfig([]byte(schema), []byte(`{"url":"x","token":"{{$.secret}}"}`), []byte(`{"url":"x","token":"hunter2-SECRET"}`))
	require.EqualError(t, err, "at '/token': must match the pattern ^tok_")
	err = CheckRenderedConfig([]byte(schema), nil, []byte(`{"token":5,"n":0}`))
	require.EqualError(t, err, "at '/n': must be at least 1; at '/token': must be string; at '/url': required: url")
	err = CheckRenderedConfig([]byte(schema), []byte(`[]`), []byte(`[]`))
	require.EqualError(t, err, "at '': must be object")

	// Many errors: the first ten by path, and how many more.
	var required []string
	for i := range 12 {
		required = append(required, fmt.Sprintf(`"p%02d"`, i))
	}
	err = CheckRenderedConfig([]byte(`{"required":[`+strings.Join(required, ",")+`]}`), nil, []byte(`{}`))
	require.ErrorContains(t, err, "at '/p09': required: p09; and 2 more")
	require.NotContains(t, err.Error(), "p10")

	// No schema: anything goes; a schema that does not compile is said so.
	require.NoError(t, CheckRenderedConfig(nil, nil, []byte(`[1]`)))
	require.NoError(t, CheckRenderedConfig([]byte(`null`), nil, []byte(`[1]`)))
	require.ErrorContains(t, CheckRenderedConfig([]byte(`{"$ref":"file:///etc/passwd"}`), nil, []byte(`{}`)), "invalid schema")
	// A config that is not JSON is said so without quoting it.
	err = CheckRenderedConfig([]byte(schema), nil, []byte(`{"token":"hunter2-SECRET"`))
	require.EqualError(t, err, "config is not valid JSON")
}

// TestCheckRenderedConfigCutsAtPlaceholders: an error inside a value a
// placeholder rendered (an object or array param) is reported at the
// field that holds the placeholder, with a fixed message: neither the
// location nor the message names a key or value of the param. A field
// without a placeholder keeps its full location and message, and a
// string with a placeholder inside other text is never quoted.
// TestCheckRenderedConfigPastCollectLimit: past ConfigCollectLimit the
// message is the same on every run and gives no count it cannot know.
func TestCheckRenderedConfigPastCollectLimit(t *testing.T) {
	// 19,998 keys, inside MaxRenderedValues, each failing two checks
	// (minLength and maxLength): past ConfigCollectLimit.
	var b strings.Builder
	b.WriteString("{")
	for i := range 19998 {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, `"k%05d":"x"`, i)
	}
	b.WriteString("}")
	require.NoError(t, checkRenderedShape([]byte(b.String())))
	schema := []byte(`{"type":"object","additionalProperties":{"type":"string","minLength":2,"maxLength":0}}`)
	first := CheckRenderedConfig(schema, nil, []byte(b.String()))
	require.Error(t, first)
	require.True(t, strings.HasSuffix(first.Error(), "; and more"), first.Error())
	require.True(t, strings.HasPrefix(first.Error(),
		"at '/k00000': must be at least 2 characters long; at '/k00000': must be at most 0 characters long; "+
			"at '/k00001': must be at least 2 characters long"), first.Error())
	for range 19 {
		err := CheckRenderedConfig(schema, nil, []byte(b.String()))
		require.Equal(t, first.Error(), err.Error())
	}
}

func TestCheckRenderedConfigCutsAtPlaceholders(t *testing.T) {
	schema := `{"type":"object","properties":{
		"auth":{"type":"object","additionalProperties":false,"properties":{"user":{"type":"string"},"inner":{"type":"object","additionalProperties":{"type":"integer"}}}},
		"header":{"type":"string","pattern":"^Basic "},
		"plain":{"type":"object","additionalProperties":false}}}`
	raw := `{"auth":"{{$.secret}}","header":"Bearer {{$.token}}","plain":{"extra":1}}`
	cases := map[string]string{
		"a key the schema refuses": `{"auth":{"user":"u","SECRETKEY":"hunter2-SECRET"},"header":"Bearer tok-VALUE","plain":{"extra":1}}`,
		"a type check under a key": `{"auth":{"user":"u","inner":{"SECRETKEY":"hunter2-SECRET"}},"header":"Bearer tok-VALUE","plain":{"extra":1}}`,
	}
	for name, rendered := range cases {
		err := CheckRenderedConfig([]byte(schema), []byte(raw), []byte(rendered))
		require.Error(t, err, name)
		for _, v := range []string{"SECRETKEY", "hunter2-SECRET", "tok-VALUE", "Bearer"} {
			require.NotContains(t, err.Error(), v, name)
		}
		require.Equal(t, libraryAccepts(t, schema, rendered), err == nil, name)
		require.EqualError(t, err, "at '/auth': does not match the schema; at '/header': must match the pattern ^Basic ; at '/plain/extra': not allowed", name)
	}
}

const plainSchema = `{"type":"object","required":["url"],
	"properties":{"url":{"type":"string"},"n":{"type":"integer","minimum":1}}}`

func validateConfig(t *testing.T, schema, config string) []ConfigError {
	t.Helper()
	errs, err := ValidateConfig([]byte(schema), []byte(config))
	require.NoError(t, err)
	return errs
}

// TestValidateConfigPlain: a missing property is reported at its own
// pointer, a failed keyword at the value's, with messages from the schema.
func TestValidateConfigPlain(t *testing.T) {
	errs := validateConfig(t, plainSchema, `{"n": 0}`)
	require.Equal(t, []ConfigError{
		{Path: "/n", Message: "must be at least 1"},
		{Path: "/url", Message: "required: url"},
	}, errs)

	require.Empty(t, validateConfig(t, plainSchema, `{"url": "x", "n": 3}`))

	// Agrees with the library, as the run-start check does, without
	// placeholders.
	for _, c := range []string{`{"n": 0}`, `{"url": 1}`, `{"url": "x"}`, `[]`, `{"url": "x", "n": 1.5}`} {
		errs := validateConfig(t, plainSchema, c)
		require.Equal(t, libraryAccepts(t, plainSchema, c), len(errs) == 0, c)
	}

	// Pointer escaping and several missing properties.
	errs = validateConfig(t, `{"required":["a/b","c~d"]}`, `{}`)
	require.Equal(t, []ConfigError{{Path: "/a~1b", Message: "required: a/b"}, {Path: "/c~0d", Message: "required: c~d"}}, errs)

	// The root's own error has the empty path.
	require.Equal(t, []ConfigError{{Path: "", Message: "must be object"}}, validateConfig(t, plainSchema, `[]`))

	// No schema: anything goes.
	for _, s := range []string{"", "null", "  "} {
		got, err := ValidateConfig([]byte(s), []byte(`{"a":1}`))
		require.NoError(t, err)
		require.Empty(t, got)
	}
}

// TestValidateConfigPlaceholderWhole: a string that is exactly one
// placeholder may stand for any type.
func TestValidateConfigPlaceholderWhole(t *testing.T) {
	require.Empty(t, validateConfig(t, plainSchema, `{"url": "x", "n": "{{$.count}}"}`))
	require.Empty(t, validateConfig(t, plainSchema, `{"url": "{{ $.a.b_c }}", "n": "{{$.count}}"}`))
	// An enum, const or oneOf at that value accepts it too.
	schema := `{"type":"object","properties":{
		"mode":{"enum":[1,2]},"k":{"const":true},"v":{"oneOf":[{"type":"integer"},{"type":"boolean"}]}}}`
	require.Empty(t, validateConfig(t, schema, `{"mode":"{{$.m}}","k":"{{$.k}}","v":"{{$.v}}"}`))
	// Without the placeholder the oneOf fails once, at the value.
	require.Equal(t, []ConfigError{{Path: "/v", Message: "must match one of the allowed schemas"}},
		validateConfig(t, schema, `{"v":"x"}`))
	// Other errors are still reported.
	require.Equal(t, []ConfigError{{Path: "/url", Message: "required: url"}},
		validateConfig(t, plainSchema, `{"n": "{{$.count}}"}`))
}

// TestValidateConfigPlaceholderInside: a string holding a placeholder is
// not checked against string constraints, but is still a string.
func TestValidateConfigPlaceholderInside(t *testing.T) {
	schema := `{"type":"object","properties":{
		"url":{"type":"string","pattern":"^https://[a-z]+\\.example\\.com/","format":"uri",
			"enum":["https://a.example.com/a"],"minLength":30,"maxLength":10},
		"n":{"type":"integer"}}}`
	require.Empty(t, validateConfig(t, schema, `{"url": "https://{{$.host}}/a"}`))
	require.Equal(t, []ConfigError{{Path: "/n", Message: "must be integer"}},
		validateConfig(t, schema, `{"n": "a{{$.x}}"}`))
	// Without a placeholder the string constraints apply.
	errs := validateConfig(t, schema, `{"url": "ftp://x"}`)
	require.NotEmpty(t, errs)
	for _, e := range errs {
		require.Equal(t, "/url", e.Path)
	}
}

// TestValidateConfigNeverEchoesValues: no message quotes a value of the
// config, sensitive or not.
func TestValidateConfigNeverEchoesValues(t *testing.T) {
	schema := `{"type":"object","properties":{
		"token":{"type":"string","minLength":20,"x-sensitive":true},
		"mode":{"enum":["fast","slow"]},
		"name":{"type":"string","pattern":"^[a-z]+$"},
		"when":{"type":"string","format":"date-time"},
		"k":{"const":"fixed"}}}`
	errs := validateConfig(t, schema, `{"token":"hunter2","mode":"swordfish1","name":"Opensesame2","when":"letmein3","k":"trustno4"}`)
	paths := map[string]bool{}
	for _, e := range errs {
		paths[e.Path] = true
		for _, v := range []string{"hunter2", "swordfish1", "Opensesame2", "letmein3", "trustno4"} {
			require.NotContains(t, e.Message, v)
		}
	}
	require.Equal(t, map[string]bool{"/token": true, "/mode": true, "/name": true, "/k": true}, paths, "%v", errs)
	require.Contains(t, errs, ConfigError{Path: "/token", Message: "must be at least 20 characters long"})
	require.Contains(t, errs, ConfigError{Path: "/mode", Message: "must be one of the allowed values"})
}

// TestValidateConfigBadSchema: a schema that does not compile, or a config
// that is not JSON, is the error.
func TestValidateConfigBadSchema(t *testing.T) {
	errs, err := ValidateConfig([]byte(`{"properties":{"a":{"minLength":"x"}}}`), []byte(`{"a":1}`))
	require.ErrorContains(t, err, "invalid schema")
	require.Nil(t, errs)
	errs, err = ValidateConfig([]byte(`{"properties":{"a":{"$ref":"https://example.com/s.json"}}}`), []byte(`{"a":1}`))
	require.EqualError(t, err, `invalid schema: schema uses the keyword "$ref", which is not allowed`)
	require.Nil(t, errs)

	errs, err = ValidateConfig([]byte(`{"type":`), []byte(`{}`))
	require.Error(t, err)
	require.Nil(t, errs)

	errs, err = ValidateConfig([]byte(plainSchema), []byte(`{"url": hunter2}`))
	require.Error(t, err)
	require.False(t, strings.Contains(err.Error(), "hunter2"))
	require.Nil(t, errs)
}

// TestValidateConfigEnumInsidePlaceholder: an interpolated string is a
// string, so it is excused an enum or const only when the schema allows a
// string there.
func TestValidateConfigEnumInsidePlaceholder(t *testing.T) {
	schema := `{"properties":{
		"n":{"enum":[1,2]},"s":{"enum":[1,"https://a.example.com"]},
		"c":{"const":3},"d":{"const":"x"}}}`
	errs := validateConfig(t, schema, `{"n":"a{{$.x}}","s":"https://{{$.h}}","c":"a{{$.x}}","d":"a{{$.x}}"}`)
	require.Equal(t, []ConfigError{
		{Path: "/c", Message: "must be the allowed value"},
		{Path: "/n", Message: "must be one of the allowed values"},
	}, errs)
	// A whole placeholder still passes anything.
	require.Empty(t, validateConfig(t, schema, `{"n":"{{$.x}}","c":"{{$.x}}"}`))
}

// allocated runs f and returns how long it took and the bytes it
// allocated.
func allocated(f func()) (time.Duration, uint64) {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	start := time.Now()
	f()
	took := time.Since(start)
	runtime.ReadMemStats(&after)
	return took, after.TotalAlloc - before.TotalAlloc
}

// TestValidateConfigCost: a config nested far deeper than MaxConfigDepth,
// within the size limit, is refused before decoding, cheaply.
func TestValidateConfigCost(t *testing.T) {
	schema := `{"additionalProperties":{"type":"integer"},"items":{"type":"integer"}}`
	var errs []ConfigError
	var err error
	deep := strings.Repeat("[", MaxConfigBytes-1)
	took, bytes := allocated(func() { errs, err = ValidateConfig([]byte(schema), []byte(deep)) })
	t.Logf("%d levels: %v, %d MB", len(deep), took, bytes>>20)
	require.ErrorIs(t, err, ErrConfigTooDeep)
	require.Nil(t, errs)
	require.Less(t, took, 2*time.Second)
	require.Less(t, bytes, uint64(200<<20))

	// Brackets inside strings do not count.
	require.Empty(t, validateConfig(t, `{}`, `{"s":"`+strings.Repeat("[{", 1000)+`\""}`))
}

// TestValidateConfigLimits: a config of MaxConfigBytes, or nested
// MaxConfigDepth deep, is checked; one byte or one level more is not.
func TestValidateConfigLimits(t *testing.T) {
	require.Equal(t, 256<<10, MaxConfigBytes)
	require.Equal(t, 32, MaxConfigDepth)
	schema := `{"type":"object","properties":{"s":{"type":"integer"}}}`
	fill := func(n int) string { // {"s":"xxx…"}, n bytes long
		return `{"s":"` + strings.Repeat("x", n-8) + `"}`
	}
	errs := validateConfig(t, schema, fill(MaxConfigBytes))
	require.Equal(t, []ConfigError{{Path: "/s", Message: "must be integer"}}, errs)
	errs, err := ValidateConfig([]byte(schema), []byte(fill(MaxConfigBytes+1)))
	require.ErrorIs(t, err, ErrConfigTooLarge)
	require.Nil(t, errs)
	require.Equal(t, "config is larger than 256 KiB: not checked", ErrConfigTooLarge.Error())
	// Too large wins over too deep and over not being JSON: nothing reads
	// the config first.
	_, err = ValidateConfig([]byte(schema), []byte(strings.Repeat("[", MaxConfigBytes+1)))
	require.ErrorIs(t, err, ErrConfigTooLarge)

	nest := func(levels int) string {
		return strings.Repeat(`{"a":`, levels-1) + `{"s":"x"}` + strings.Repeat("}", levels-1)
	}
	// The innermost object, MaxConfigDepth deep, is not a string.
	deepSchema := strings.Repeat(`{"additionalProperties":`, MaxConfigDepth-1) + `{"type":"string"}` +
		strings.Repeat("}", MaxConfigDepth-1)
	errs = validateConfig(t, deepSchema, nest(MaxConfigDepth))
	require.Len(t, errs, 1)
	require.Equal(t, "/"+strings.TrimSuffix(strings.Repeat("a/", MaxConfigDepth-1), "/"), errs[0].Path)
	errs, err = ValidateConfig([]byte(deepSchema), []byte(nest(MaxConfigDepth+1)))
	require.ErrorIs(t, err, ErrConfigTooDeep)
	require.Nil(t, errs)
	require.Equal(t, "config nests objects and arrays more than 32 deep: not checked", ErrConfigTooDeep.Error())
}

// TestValidateConfigShapeLimits: each limit of the raw scan at its
// boundary, counted exactly whatever strings hold.
func TestValidateConfigShapeLimits(t *testing.T) {
	require.Equal(t, 10000, MaxConfigValues)
	require.Equal(t, 256, MaxConfigKeyBytes)
	const schema = `{"type":["object","array"]}`
	refused := func(config string, want error) {
		t.Helper()
		errs, err := ValidateConfig([]byte(schema), []byte(config))
		require.ErrorIs(t, err, want)
		require.Nil(t, errs)
	}
	ones := func(n int) string { return "[" + strings.TrimSuffix(strings.Repeat("1,", n), ",") + "]" }

	// Values: the array itself and its items.
	require.Empty(t, validateConfig(t, schema, ones(MaxConfigValues-1)))
	refused(ones(MaxConfigValues), ErrConfigTooManyValues)
	require.Equal(t, "config holds more than 10000 values: not checked", ErrConfigTooManyValues.Error())

	// Every kind of value counts, keys do not; brackets, quotes and
	// backslashes inside strings are text.
	for config, want := range map[string]shape{
		`1`:     {values: 1, numbers: 1},
		` "a" `: {values: 1},
		`[]`:    {depth: 1, values: 1},
		`{"a":[true,false,null,"s",-1.5e3,{},[]]}`: {depth: 3, values: 9, longestKey: 1, numbers: 1},
		`{"k\"[{" : "v\\", "x":"]}\"\\"}`:          {depth: 1, values: 3, longestKey: 5},
		`{ "a" :{"bb":{}} ,"ccc":[ 1 , 22 ]}`:      {depth: 3, values: 6, longestKey: 3, numbers: 2},
		`["{\"a\":1}", "[[[[", 0]`:                 {depth: 1, values: 4, numbers: 1},
	} {
		require.Equal(t, want, scanShape([]byte(config)), config)
	}

	// Keys: raw bytes between the quotes. A multi-byte character counts
	// its UTF-8 bytes, an escape its raw text (\u00e9 is six bytes).
	key := func(k string) string { return `{"` + k + `":1}` }
	for _, k := range []string{
		strings.Repeat("k", 256),
		strings.Repeat("é", 128),            // 2 bytes each
		strings.Repeat("k", 250) + `\u00e9`, // 6 raw bytes
		strings.Repeat("k", 254) + `\"`,     // 2 raw bytes
	} {
		require.Equal(t, 256, scanShape([]byte(key(k))).longestKey)
		require.Empty(t, validateConfig(t, schema, key(k)))
		refused(key(k+"k"), ErrConfigKeyTooLong)
	}
	refused(key(strings.Repeat("é", 128)+"é"), ErrConfigKeyTooLong)
	// A long string value is not a key, white space before the colon is
	// allowed.
	require.Empty(t, validateConfig(t, schema, `{"k":"`+strings.Repeat("v", 1000)+`"}`))
	refused(`{"`+strings.Repeat("k", 257)+`"  :1}`, ErrConfigKeyTooLong)
	require.Equal(t, "config has a key longer than 256 bytes: not checked", ErrConfigKeyTooLong.Error())

	// Too deep wins over too many values, which wins over a long key.
	refused(strings.Repeat("[", 33)+strings.Repeat("]", 33), ErrConfigTooDeep)
	refused(`[{"`+strings.Repeat("k", 300)+`":1},`+ones(MaxConfigValues)[1:], ErrConfigTooManyValues)
}

// TestComparePointersOrder: errors are ordered as their pointer strings
// would sort, escapes included.
func TestComparePointersOrder(t *testing.T) {
	toks := []string{"", "a", "a!", "a/b", "a~", "a~1", "b", "0", "10", "9", "~", "/", "a0", "é"}
	var locs [][]string
	locs = append(locs, nil)
	for _, x := range toks {
		locs = append(locs, []string{x})
		for _, y := range toks {
			locs = append(locs, []string{x, y})
		}
	}
	for _, a := range locs {
		for _, b := range locs {
			require.Equal(t, strings.Compare(pointer(a), pointer(b)), comparePointers(a, b), "%q %q", a, b)
		}
	}
	// End to end: the route's "first by path" is unchanged.
	errs := validateConfig(t, `{"additionalProperties":{"type":"string"}}`, `{"a!":1,"a":{"b":1},"a/b":1,"a~":1,"b":1}`)
	var paths []string
	for _, e := range errs {
		paths = append(paths, e.Path)
	}
	require.Equal(t, []string{"/a", "/a!", "/a~0", "/a~1b", "/b"}, paths)
}

// measure runs f and returns how long it took, the bytes it allocated,
// and the most heap in use (live and not yet collected objects, and their
// spans' free space; runtime/metrics, sampled every millisecond) above
// the heap in use before it.
func measure(f func()) (took time.Duration, allocated, peak uint64) {
	samples := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/gc/heap/allocs:bytes"},
	}
	read := func() (inUse, allocs uint64) {
		metrics.Read(samples)
		return samples[0].Value.Uint64() + samples[1].Value.Uint64(), samples[2].Value.Uint64()
	}
	runtime.GC()
	base, allocsBefore := read()
	var most atomic.Uint64
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			if n, _ := read(); n > most.Load() {
				most.Store(n)
			}
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
	}()
	start := time.Now()
	f()
	took = time.Since(start)
	close(stop)
	<-stopped
	inUse, allocsAfter := read()
	top := max(most.Load(), inUse)
	if top > base {
		peak = top - base
	}
	return took, allocsAfter - allocsBefore, peak
}

// TestValidateConfigWorstCost: the worst configs a caller can send inside
// the five limits, over a cheap schema, a refusing one and a deep one
// (every object down to depth 30 checked, every value below refused),
// each under 1 s and 120 MB of heap in use.
func TestValidateConfigWorstCost(t *testing.T) {
	const (
		cheap    = `{"additionalProperties":{"items":{"type":"string"}}}`
		refusing = `{"additionalProperties":{"additionalProperties":false}}`
		// deepLevels is how many object levels the deep schema checks
		// above its bottom: as deep as MaxSchemaDepth allows.
		deepLevels = MaxSchemaDepth - 2
	)
	deep := strings.Repeat(`{"additionalProperties":`, deepLevels) +
		`{"items":{"type":"object"},"additionalProperties":{"type":"object"}}` + strings.Repeat("}", deepLevels)
	require.NoError(t, CheckSchema([]byte(deep)))
	long := func(i int) string { // a 256-byte key, distinct for each i
		k := fmt.Sprintf("%06d", i)
		return strings.Repeat("k", MaxConfigKeyBytes-len(k)) + k
	}
	short := func(i int) string { return strconv.FormatInt(int64(i), 36) }
	ones := func(n int) string { return strings.TrimSuffix(strings.Repeat("1,", n), ",") }
	members := func(n int, key func(int) string, value string) string {
		var b strings.Builder
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `"%s":%s`, key(i), value)
		}
		return b.String()
	}
	// spine nests levels objects, each under a 256-byte key, around inner.
	spine := func(levels int, inner string) string {
		var b strings.Builder
		for i := 0; i < levels; i++ {
			fmt.Fprintf(&b, `{"%s":`, long(i))
		}
		return b.String() + inner + strings.Repeat("}", levels)
	}
	// siblings: deepLevels+1 levels, each with n failing members and, but
	// for the last, a 256-byte key holding the next level.
	siblings := func(n int) string {
		var b strings.Builder
		for l := 0; l <= deepLevels; l++ {
			b.WriteString("{" + members(n, short, "1"))
			if l < deepLevels {
				fmt.Fprintf(&b, `,"%s":`, long(l))
			}
		}
		return b.String() + strings.Repeat("}", deepLevels+1)
	}
	most := func(build func(int) string) string { // the largest n that fits
		fits := func(n int) bool {
			c := build(n)
			return len(c) <= MaxConfigBytes && checkShape([]byte(c)) == nil
		}
		lo, hi := 1, MaxConfigValues // fits(lo), !fits(hi)
		for hi-lo > 1 {
			if mid := (lo + hi) / 2; fits(mid) {
				lo = mid
			} else {
				hi = mid
			}
		}
		return build(lo)
	}
	cases := []struct{ name, schema, config string }{
		{"cheap/long-key-array", cheap, `{"` + long(0) + `":[` + ones(MaxConfigValues-2) + `]}`},
		{"refusing/short-keys", refusing, `{"` + long(0) + `":{` + members(MaxConfigValues-2, short, "1") + `}}`},
		{"refusing/long-keys", refusing, most(func(n int) string { return `{"` + long(0) + `":{` + members(n, long, "1") + `}}` })},
		{"deep/spine-array", deep, spine(deepLevels, "["+ones(MaxConfigValues-deepLevels-1)+"]")},
		// One placeholder turns on the placeholder lookups for every error.
		{"deep/spine-array-placeholder", deep, spine(deepLevels, `["{{$.x}}",`+ones(MaxConfigValues-deepLevels-2)+"]")},
		{"deep/spine-object", deep, spine(deepLevels, "{"+members(MaxConfigValues-deepLevels-1, short, "1")+"}")},
		{"deep/siblings", deep, most(func(n int) string { return siblings(n) })},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := scanShape([]byte(c.config))
			require.NoError(t, checkShape([]byte(c.config)))
			require.LessOrEqual(t, len(c.config), MaxConfigBytes)
			var errs []ConfigError
			took, allocs, peak := measure(func() { errs = validateConfig(t, c.schema, c.config) })
			t.Logf("%s: %d bytes, %d values, depth %d: %v, %d MB allocated, %d MB peak heap in use",
				c.name, len(c.config), d.values, d.depth, took, allocs>>20, peak>>20)
			require.NotEmpty(t, errs)
			require.Less(t, took, time.Second)
			require.Less(t, peak, uint64(120<<20))
		})
	}
}

// TestValidateConfigNumberLimit: a number longer than
// MaxConfigNumberBytes, or with an exponent over MaxConfigExponent by
// value, is refused; its sign, case and leading zeros do not matter.
func TestValidateConfigNumberLimit(t *testing.T) {
	require.Equal(t, 64, MaxConfigNumberBytes)
	require.Equal(t, 400, MaxConfigExponent)
	const schema = `{"type":"array"}`
	zeros := strings.Repeat("0", 50)
	for _, n := range []string{
		"1e400", "1E400", "1e+400", "1E+400", "1e-400", "-1e-400", "1e" + zeros + "400",
		"-0", "0", "-0.0e-0", "0." + strings.Repeat("1", 62), // 64 bytes
		"1" + strings.Repeat("0", 63), "-" + strings.Repeat("9", 63), "1.5e" + zeros + "0",
	} {
		config := "[" + n + "]"
		require.False(t, scanShape([]byte(config)).bigNumber, n)
		require.Empty(t, validateConfig(t, schema, config), n)
	}
	for _, n := range []string{
		"1e401", "1E401", "1e+401", "1e-401", "-1E-401", "1e" + zeros + "401",
		"1e4000", "1e99999999999999999999999999", "1e1000000",
		"0." + strings.Repeat("1", 63), "1" + strings.Repeat("0", 64), "-" + strings.Repeat("9", 64), // 65 bytes
	} {
		config := `{"a":[1,` + n + `]}`
		require.True(t, scanShape([]byte(config)).bigNumber, n)
		errs, err := ValidateConfig([]byte(schema), []byte(config))
		require.ErrorIs(t, err, ErrConfigNumberTooLarge, n)
		require.Nil(t, errs)
	}
	require.Equal(t, "config has a number longer than 64 bytes or with an exponent over 400: not checked",
		ErrConfigNumberTooLarge.Error())
	// Not numbers: literals with an e, and text in strings.
	require.False(t, scanShape([]byte(`[true,false,null,"1e999999","`+strings.Repeat("9", 100)+`"]`)).bigNumber)
	// A long key is refused before a big number.
	_, err := ValidateConfig([]byte(schema), []byte(`{"`+strings.Repeat("k", 257)+`":1e401}`))
	require.ErrorIs(t, err, ErrConfigKeyTooLong)
}

// TestValidateConfigNumberCost: 9,999 numbers at the exponent limit
// against the keywords that read numbers as big.Rat, each under 1 s and
// 120 MB of heap in use.
func TestValidateConfigNumberCost(t *testing.T) {
	list := func(n int, num func(int) string) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = num(i)
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	for _, exp := range []string{"e400", "e-400"} {
		same := func(int) string { return "1" + exp }
		distinct := func(i int) string { return strconv.Itoa(i+1) + exp }
		for _, c := range []struct{ name, schema, config string }{
			// The object and the array are two of the 10,000 values.
			{"maximum", `{"additionalProperties":{"items":{"maximum":5}}}`, `{"k":` + list(MaxConfigValues-2, same) + `}`},
			{"multipleOf", `{"items":{"multipleOf":3}}`, list(MaxConfigValues-1, distinct)},
			{"uniqueItems", `{"uniqueItems":true}`, list(MaxConfigValues-1, distinct)},
		} {
			t.Run(c.name+"/1"+exp, func(t *testing.T) {
				require.NoError(t, checkShape([]byte(c.config)))
				var errs []ConfigError
				took, allocs, peak := measure(func() { errs = validateConfig(t, c.schema, c.config) })
				t.Logf("%s 1%s: %d bytes: %d errors, %v, %d MB allocated, %d MB peak heap in use",
					c.name, exp, len(c.config), len(errs), took, allocs>>20, peak>>20)
				require.Less(t, took, time.Second)
				require.Less(t, peak, uint64(120<<20))
			})
		}
	}
}

// TestValidateConfigCollectLimit: a wide required list over many objects
// stops collecting past ConfigCollectLimit, never calling the config
// valid; 100 names over 4000 objects (400,000 errors, inside
// MaxCheckBytes) stay under 1 s and 120 MB. A required list of 1000 names
// is over MaxSchemaRequired and never checked.
func TestValidateConfigCollectLimit(t *testing.T) {
	require.Equal(t, 20000, ConfigCollectLimit)
	required := func(n int) string {
		names := make([]string, n)
		for i := range names {
			names[i] = fmt.Sprintf(`"name%04d"`, i)
		}
		return `{"items":{"required":[` + strings.Join(names, ",") + `]}}`
	}
	empties := "[" + strings.TrimSuffix(strings.Repeat("{},", 4000), ",") + "]"
	require.NoError(t, checkShape([]byte(empties)))
	var errs []ConfigError
	took, allocs, peak := measure(func() { errs = validateConfig(t, required(100), empties) })
	t.Logf("required 100 names x 4000 objects: %v, %d MB allocated, %d MB peak heap in use",
		took, allocs>>20, peak>>20)
	require.Len(t, errs, ConfigErrorLimit)
	require.Equal(t, ConfigError{Path: "/0/name0000", Message: "required: name0000"}, errs[0])
	require.Less(t, took, time.Second)
	require.Less(t, peak, uint64(120<<20))
	_, err := ValidateConfig([]byte(required(1000)), []byte(empties))
	require.EqualError(t, err, "schema has a required list of more than 100 names")
	// A oneOf whose member was cut short is not met.
	errs = validateConfig(t, `{"oneOf":[`+required(100)+`,{"type":"string"}]}`, empties)
	require.Equal(t, []ConfigError{{Path: "", Message: "must match one of the allowed schemas"}}, errs)
}

// TestPlaceholderParams: the top-level param names a string's placeholders
// refer to, each once, in order; text that is not a placeholder names none.
func TestPlaceholderParams(t *testing.T) {
	require.Equal(t, []string{"token", "db"}, PlaceholderParams("a-{{$.token}}-{{ $.db.password }}-{{$.token}}"))
	require.Nil(t, PlaceholderParams("plain {{ token }} {{$.}} $.x"))
	require.True(t, IsPlaceholder("{{ $.a.b }}"))
	require.False(t, IsPlaceholder("x{{$.a}}"))
}
