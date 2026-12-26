// Package params validates a run's parameters against the pipeline's params
// schema, applies the schema's defaults, and substitutes {{$.path}}
// placeholders into node config, command, args and env (spec section 5,
// Parameters).
//
// Numbers are kept as json.Number throughout, so their textual form survives
// unchanged: 1.50 stays 1.50 and large integers are not rounded.
package params

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/santhosh-tekuri/jsonschema/v6/kind"
	"golang.org/x/text/language"
	"golang.org/x/text/message"

	"runnel.stream/runnel/api/v1alpha1"
)

// Placeholder grammar: {{$.a.b_c}}, optional spaces inside the braces.
const (
	pathElem    = `[A-Za-z_][A-Za-z0-9_]*`
	placeholder = `\{\{\s*\$\.(` + pathElem + `(?:\.` + pathElem + `)*)\s*\}\}`
)

var (
	placeholderRe = regexp.MustCompile(placeholder)
	exactRe       = regexp.MustCompile(`^` + placeholder + `$`)
	// openerRe finds everything that claims to be a placeholder; an opener
	// that does not start a placeholderRe match is malformed.
	openerRe = regexp.MustCompile(`\{\{\s*\$\.`)
)

// IsPlaceholder reports whether s is exactly one placeholder ({{$.a.b}},
// optional spaces inside the braces): a config string that names a param
// and holds nothing of its own.
func IsPlaceholder(s string) bool { return exactRe.MatchString(s) }

// PlaceholderParams is the top-level param names the placeholders in s
// refer to ({{$.db.password}} refers to db), each once, in the order they
// first appear; nil when s holds no placeholder.
func PlaceholderParams(s string) []string {
	var out []string
	for _, m := range placeholderRe.FindAllStringSubmatch(s, -1) {
		name, _, _ := strings.Cut(m[1], ".")
		if !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	return out
}

// schemaURL is the name the params schema is compiled under.
const schemaURL = "runnel:params-schema.json"

// Effective validates params against schema (nil schema: anything goes) and
// returns them with schema defaults applied, at every depth of `properties`.
// Defaults are applied before validation, so a default satisfies `required`.
// Params over a config limit (CheckParamsShape), a schema over a schema
// limit or outside the subset (CheckSchema; the latter is an invalid
// schema), and params too large to check against the schema
// (MaxCheckBytes) are refused before anything is decoded. Params that do
// not match the schema are an error of one line (paramsMessage), sensitive
// values hidden (hideSensitive), at most MaxMessageBytes long.
func Effective(schema, params []byte) (map[string]any, error) {
	if err := CheckParamsShape(params); err != nil {
		return nil, err
	}
	cost, err := schemaCheck(schema)
	if IsSubsetError(err) {
		return nil, fmt.Errorf("the pipeline's params schema is invalid: %w", err)
	}
	if err != nil {
		return nil, fmt.Errorf("the pipeline's params schema is over a limit: %w", err)
	}
	if tooCostly(cost, params) {
		return nil, errors.New("params are too large to check against the pipeline's params schema")
	}
	p := map[string]any{}
	if len(bytes.TrimSpace(params)) > 0 {
		doc, err := decode(params)
		if err != nil {
			return nil, fmt.Errorf("params: %w", err)
		}
		switch obj := doc.(type) {
		case nil: // null: no params
		case map[string]any:
			p = obj
		default:
			return nil, fmt.Errorf("params must be a JSON object")
		}
	}

	schemaDoc, err := decodeSchema(schema)
	if err != nil {
		return nil, err
	}
	if schemaDoc == nil {
		return p, nil
	}
	compiled, err := compile(schemaDoc)
	if err != nil {
		return nil, capMessage(fmt.Errorf("the pipeline's params schema is invalid: %w", err))
	}

	// Defaults add values: the params validated have the same limits.
	if applyDefaults(schemaDoc, p) {
		withDefaults, err := marshal(p)
		if err != nil {
			return nil, fmt.Errorf("params: %w", err)
		}
		if err := CheckParamsShape(withDefaults); err != nil {
			return nil, err
		}
		if tooCostly(cost, withDefaults) {
			return nil, errors.New("params are too large to check against the pipeline's params schema")
		}
	}
	if err := compiled.Validate(p); err != nil {
		hidden := hideSensitive(err, SensitivePaths(schema), p)
		return nil, capMessage(errors.New("params do not match the pipeline's params schema: " + paramsMessage(hidden)))
	}
	return p, nil
}

// printer words the library's messages as its Error does.
var printer = message.NewPrinter(language.English)

// paramsMessage is Effective's message for err, a validation error after
// hideSensitive: one line of the first renderedErrorLimit errors by
// location and message, worded as the library words them (libraryText),
// and how many more there are. An error is a failed keyword; the
// library's "validation failed" groups, which say only that something
// below failed, are not listed. The whole tree is never put into text:
// its errors can number thousands at locations of kilobytes, each about
// a schema's value of kilobytes. Each error is kept as its location and
// its keyword; text is made only for the errors listed (selectErrors).
func paramsMessage(err error) string {
	var ve *jsonschema.ValidationError
	if !errors.As(err, &ve) {
		return capText(err.Error(), MaxMessageBytes)
	}
	return errorsLine(ve)
}

// errorsLine is the keyword errors of ve on one line, as paramsMessage
// describes.
func errorsLine(ve *jsonschema.ValidationError) string {
	var found []locError
	var walk func(*jsonschema.ValidationError)
	walk = func(e *jsonschema.ValidationError) {
		switch e.ErrorKind.(type) {
		case *kind.Schema, *kind.Group, *kind.Reference:
		default:
			found = append(found, locError{loc: e.InstanceLocation, kind: e.ErrorKind})
		}
		for _, c := range e.Causes {
			walk(c)
		}
	}
	walk(ve)
	if len(found) == 0 {
		// Cannot happen as the library nests errors.
		found = []locError{{msg: "does not match the schema"}}
	}
	kept, rest := selectErrors(found, renderedErrorLimit, libraryText)
	parts := make([]string, 0, len(kept)+1)
	for _, e := range kept {
		parts = append(parts, fmt.Sprintf("at '%s': %s", quotePointer(e.loc), e.text))
	}
	if rest > 0 {
		parts = append(parts, fmt.Sprintf("and %d more", rest))
	}
	return strings.Join(parts, "; ")
}

// quotePointer is the location loc as the library writes it in a message
// (escaped as a Go string, ' escaped, no quotes), cut as messagePointer
// cuts it.
func quotePointer(loc []string) string {
	return quoteBody(messagePointer(loc))
}

// messagePointer is the JSON Pointer of loc as a message or a ConfigError
// writes it: cut to MaxMessagePointerBytes, at a character boundary, and
// ending in "…" when cut. It never builds more of the pointer than that.
func messagePointer(loc []string) string {
	var b strings.Builder
	for _, tok := range loc {
		b.WriteByte('/')
		b.WriteString(pointerEscape.Replace(tok))
		if b.Len() > MaxMessagePointerBytes {
			return capText(b.String(), MaxMessagePointerBytes)
		}
	}
	return b.String()
}

// capText is s, or when it is longer than n bytes, its first n bytes (at
// a character boundary) and "…".
func capText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "…"
}

// capMessage is err, or when its text is longer than MaxMessageBytes, an
// error of its text cut to MaxMessageBytes, "…" included.
func capMessage(err error) error {
	if s := err.Error(); len(s) > MaxMessageBytes {
		return errors.New(capText(s, MaxMessageBytes-len("…")))
	}
	return err
}

// renderedErrorLimit is how many errors the messages of CheckRenderedConfig
// and Effective list; the rest are counted.
const renderedErrorLimit = 10

// CheckRenderedConfig validates a node's rendered config against its
// config schema, compiled as Effective compiles the params schema (an
// absent or null schema accepts anything), with no placeholder excused.
// A schema over a schema limit or outside the subset (CheckSchema; the
// latter is an invalid schema) and a config over a
// rendered-config limit (MaxRenderedBytes, MaxRenderedDepth,
// MaxRenderedValues, and the config limits for keys and numbers) or too
// large to check against the schema (MaxCheckBytes) are refused before
// either is compiled or decoded; the rendered limits are
// wider than ValidateConfig's, as a param rendered whole into a field
// adds its own size and depth. Its error is made from the schema alone, as
// ValidateConfig's messages are (the location and the failed keyword's
// schema-side text, never a value: a rendered config holds the values of
// params, sensitive ones too, and the message is stored on the Run). It
// is one line: the first renderedErrorLimit errors by path and message,
// and how many more there are ("and more" when the errors collected
// passed ConfigCollectLimit and the rest were not looked at), each
// location cut to MaxMessagePointerBytes and the whole to MaxMessageBytes.
//
// raw is the node's config before rendering (empty: none). A param's value
// rendered whole into a field (an object or an array) has keys of its own,
// and an error inside it would be located by them: each error is cut at
// the first point of its location where raw holds a string with a
// placeholder, and reported there as "does not match the schema", naming
// nothing below it (as hideSensitive does for params). An error at such a
// string itself keeps its keyword's message, which is the schema's and
// names nothing of the value; no message ever quotes a rendered string.
func CheckRenderedConfig(schema, raw, config []byte) error {
	// The rendered config's limits come first, whatever the schema.
	if err := checkRenderedShape(config); err != nil {
		return err
	}
	if len(bytes.TrimSpace(schema)) == 0 {
		return nil
	}
	cost, err := schemaCheck(schema)
	if IsSubsetError(err) {
		return fmt.Errorf("invalid schema: %w", err)
	}
	if err != nil {
		return fmt.Errorf("the image's config schema is over a limit: %w", err)
	}
	schemaDoc, err := decode(schema)
	if err != nil {
		return fmt.Errorf("invalid schema: %w", err)
	}
	if schemaDoc == nil {
		return nil
	}
	if tooCostly(cost, config) {
		return errors.New("config, after params are rendered, is too large to check against the image's config schema")
	}
	compiled, err := compile(schemaDoc)
	if err != nil {
		return capMessage(fmt.Errorf("invalid schema: %w", err))
	}
	value, err := decode(config)
	if err != nil {
		// The decoder's message may quote the config.
		return errors.New("config is not valid JSON")
	}
	verr := compiled.Validate(value)
	if verr == nil {
		return nil
	}
	var ve *jsonschema.ValidationError
	if !errors.As(verr, &ve) {
		return errors.New("does not match the schema")
	}
	// The library's causes follow map order; past ConfigCollectLimit the
	// walk keeps the ones it met first, so it meets them in a fixed order.
	sortCauses(ve)
	w := configWalk{doc: value}
	found := w.errors(ve, nil)
	if len(found) == 0 {
		// Cannot happen as the library nests errors; never call a config
		// the library refuses valid.
		found = []locError{{msg: "does not match the schema"}}
	}
	var rawDoc any = map[string]any{}
	if len(bytes.TrimSpace(raw)) > 0 {
		if rawDoc, err = decode(raw); err != nil {
			// Not expected (raw was rendered from); say nothing located.
			found = []locError{{msg: "does not match the schema"}}
		}
	}
	for i, e := range found {
		found[i] = cutAtPlaceholder(rawDoc, e)
	}
	kept, rest := selectErrors(found, renderedErrorLimit, configText)
	parts := make([]string, 0, len(kept)+1)
	for _, e := range kept {
		parts = append(parts, fmt.Sprintf("at '%s': %s", messagePointer(e.loc), e.text))
	}
	switch {
	case w.full:
		// The walk stopped: how many more is not known.
		parts = append(parts, "and more")
	case rest > 0:
		parts = append(parts, fmt.Sprintf("and %d more", rest))
	}
	return capMessage(errors.New(strings.Join(parts, "; ")))
}

// sortCauses orders the causes of every error in ve by instance location,
// schema location and keyword.
func sortCauses(ve *jsonschema.ValidationError) {
	slices.SortStableFunc(ve.Causes, func(a, b *jsonschema.ValidationError) int {
		if c := comparePointers(a.InstanceLocation, b.InstanceLocation); c != 0 {
			return c
		}
		if c := strings.Compare(a.SchemaURL, b.SchemaURL); c != 0 {
			return c
		}
		return slices.Compare(a.ErrorKind.KeywordPath(), b.ErrorKind.KeywordPath())
	})
	for _, c := range ve.Causes {
		sortCauses(c)
	}
}

// cutAtPlaceholder is e, cut at the first point of its location where raw
// holds a string with a placeholder (see CheckRenderedConfig).
func cutAtPlaceholder(raw any, e locError) locError {
	cur := raw
	for i, tok := range e.loc {
		if s, ok := cur.(string); ok && placeholderRe.MatchString(s) {
			return locError{loc: e.loc[:i:i], msg: "does not match the schema"}
		}
		switch v := cur.(type) {
		case map[string]any:
			cur = v[tok]
		case []any:
			n, err := strconv.Atoi(tok)
			if err != nil || n < 0 || n >= len(v) {
				return e
			}
			cur = v[n]
		default:
			return e
		}
	}
	return e
}

// compile compiles a decoded schema document. The schema is written by a
// pipeline or image author and evaluated in the shared operator; callers
// pass only schemas inside CheckSchema's subset, which hold no references
// and name no metaschema but 2020-12's, which the library holds itself.
// The loader refuses every load all the same: the default one would read
// local files.
func compile(schemaDoc any) (*jsonschema.Schema, error) {
	c := jsonschema.NewCompiler()
	c.UseLoader(refuseLoader{})
	if err := c.AddResource(schemaURL, schemaDoc); err != nil {
		return nil, err
	}
	compiled, err := c.Compile(schemaURL)
	if err != nil {
		return nil, compileError(err)
	}
	return compiled, nil
}

// compileError is the error of a schema that does not compile, on one
// line. The library checks a schema against its metaschema, and its error
// can list thousands of errors at locations of kilobytes (a long property
// name above them): it is listed as errorsLine lists a document's, after
// the schema's name; any other error is cut to MaxMessageBytes.
func compileError(err error) error {
	var sve *jsonschema.SchemaValidationError
	var ve *jsonschema.ValidationError
	if errors.As(err, &sve) && errors.As(sve.Err, &ve) {
		return errors.New(strconv.Quote(capText(sve.URL, MaxMessagePointerBytes)) + " is not valid against metaschema: " + errorsLine(ve))
	}
	return capMessage(err)
}

// refuseLoader refuses to load any external schema reference.
type refuseLoader struct{}

func (refuseLoader) Load(url string) (any, error) {
	return nil, fmt.Errorf("external schema references are not allowed: %s", url)
}

// decodeSchema decodes a params schema; it returns nil for an absent or null
// schema.
func decodeSchema(schema []byte) (any, error) {
	if len(bytes.TrimSpace(schema)) == 0 {
		return nil, nil
	}
	doc, err := decode(schema)
	if err != nil {
		return nil, fmt.Errorf("the pipeline's params schema is invalid: %w", err)
	}
	return doc, nil
}

// decode parses one JSON value, keeping numbers as json.Number.
func decode(data []byte) (any, error) {
	return jsonschema.UnmarshalJSON(bytes.NewReader(data))
}

// applyDefaults fills missing properties of value from the `default` of their
// schema, then descends into every property that is an object, including one
// a default just created. It never creates a parent object that has no
// default of its own. It reports whether it applied any default.
func applyDefaults(schema any, value map[string]any) bool {
	s, ok := schema.(map[string]any)
	if !ok {
		return false
	}
	props, ok := s["properties"].(map[string]any)
	if !ok {
		return false
	}
	applied := false
	for name, propSchema := range props {
		if _, present := value[name]; !present {
			if ps, ok := propSchema.(map[string]any); ok {
				if def, ok := ps["default"]; ok {
					value[name] = deepCopy(def)
					applied = true
				}
			}
		}
		if child, ok := value[name].(map[string]any); ok {
			applied = applyDefaults(propSchema, child) || applied
		}
	}
	return applied
}

func deepCopy(v any) any {
	switch v := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, e := range v {
			out[k] = deepCopy(e)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, e := range v {
			out[i] = deepCopy(e)
		}
		return out
	default:
		return v
	}
}

// CheckPlaceholders reports placeholders in the pipeline whose first path
// element is not a property of the schema. Nil schema, or a schema without
// `properties`: names are not checked. Malformed placeholders (text that
// starts like one, `{{$.`, but does not match the grammar) are reported
// regardless of the schema. It checks `config`, `command`, `args` and
// `env[].value` of every node and reports every problem it finds, in a
// stable order. In `command`, `args` and `env[].value`, which the kubelet
// expands, a placeholder inside a $(...) reference is reported too (see
// insideReference).
//
// Only the schema's top-level `properties` are read. Names that a schema
// defines through `$ref`, `allOf` and the like are not seen: with no
// top-level `properties` the name check is off, and next to top-level
// `properties` such names are reported as unknown.
func CheckPlaceholders(spec v1alpha1.PipelineSpec) error {
	var known map[string]bool
	if spec.Params != nil {
		doc, err := decodeSchema(spec.Params.Raw)
		if err != nil {
			return err
		}
		if s, ok := doc.(map[string]any); ok {
			if props, ok := s["properties"].(map[string]any); ok {
				known = make(map[string]bool, len(props))
				for name := range props {
					known[name] = true
				}
			}
		}
	}

	var errs []error
	check := func(node, field, s string, kubelet bool) {
		for _, bad := range malformed(s) {
			errs = append(errs, fmt.Errorf("node %q: %s: malformed placeholder %q", node, field, bad))
		}
		if kubelet {
			for _, in := range insideReference(s) {
				errs = append(errs, fmt.Errorf("node %q: %s: placeholder %q is inside a $(...) reference, "+
					"where its value could name another variable; pass the value through an env var instead", node, field, in))
			}
		}
		if known == nil {
			return
		}
		for _, m := range placeholderRe.FindAllStringSubmatch(s, -1) {
			first, _, _ := strings.Cut(m[1], ".")
			if !known[first] {
				errs = append(errs, fmt.Errorf("node %q: %s: unknown parameter %q in %q", node, field, first, m[0]))
			}
		}
	}

	for _, n := range spec.Nodes {
		if n.Config != nil && len(n.Config.Raw) > 0 {
			doc, err := decode(n.Config.Raw)
			if err != nil {
				errs = append(errs, fmt.Errorf("node %q: config: %w", n.ID, err))
			} else {
				walkStrings(doc, func(s string) { check(n.ID, "config", s, false) })
			}
		}
		for _, s := range n.Command {
			check(n.ID, "command", s, true)
		}
		for _, s := range n.Args {
			check(n.ID, "args", s, true)
		}
		for _, e := range n.Env {
			check(n.ID, "env "+e.Name, e.Value, true)
		}
	}
	return errors.Join(errs...)
}

// insideReference returns every placeholder in s that sits inside a
// Kubernetes $(NAME) reference the author opened and did not close before
// it. s is scanned as the kubelet scans command, args and env values: "$$"
// is an escaped dollar, "$(" opens a reference that ends at the next ")".
// A placeholder there cannot be made safe by escaping: its value could
// close the reference and name any variable of the pod.
func insideReference(s string) []string {
	starts := map[int]int{} // placeholder start -> end
	for _, m := range placeholderRe.FindAllStringIndex(s, -1) {
		starts[m[0]] = m[1]
	}
	var out []string
	open := false
	for i := 0; i < len(s); {
		if end, ok := starts[i]; ok {
			if open {
				out = append(out, s[i:end])
			}
			i = end
			continue
		}
		switch {
		case open:
			open = s[i] != ')'
			i++
		case s[i] == '$' && i+1 < len(s) && s[i+1] == '$':
			i += 2
		case s[i] == '$' && i+1 < len(s) && s[i+1] == '(':
			open = true
			i += 2
		default:
			i++
		}
	}
	return out
}

// malformedQuote is how much of a malformed placeholder an error quotes.
const malformedQuote = 40

// malformed returns the text of every opener in s that does not start a
// valid placeholder: up to and including the next "}}", or a short prefix
// when the placeholder is unterminated.
func malformed(s string) []string {
	valid := map[int]bool{}
	for _, m := range placeholderRe.FindAllStringIndex(s, -1) {
		valid[m[0]] = true
	}
	var bad []string
	for _, o := range openerRe.FindAllStringIndex(s, -1) {
		if valid[o[0]] {
			continue
		}
		rest := s[o[0]:]
		if end := strings.Index(rest, "}}"); end >= 0 {
			rest = rest[:end+2]
		}
		if len(rest) > malformedQuote {
			rest = strings.ToValidUTF8(rest[:malformedQuote], "") + "..."
		}
		bad = append(bad, rest)
	}
	return bad
}

// walkStrings calls f for every string value (not object key) in v, visiting
// object members in key order so that results are deterministic.
func walkStrings(v any, f func(string)) {
	switch v := v.(type) {
	case string:
		f(v)
	case map[string]any:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			walkStrings(v[k], f)
		}
	case []any:
		for _, e := range v {
			walkStrings(e, f)
		}
	}
}

// RenderConfig substitutes placeholders in a node's JSON config. A string that
// is exactly one placeholder becomes the parameter's typed JSON value (null if
// missing); a placeholder inside a longer string is interpolated as text.
// Nothing else changes: the result equals the input as JSON apart from the
// placeholders, with numbers in their original textual form. Empty config is
// returned as is.
func RenderConfig(config []byte, p map[string]any) ([]byte, error) {
	if len(bytes.TrimSpace(config)) == 0 {
		return config, nil
	}
	doc, err := decode(config)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	out, err := marshal(renderValue(doc, p))
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return out, nil
}

func renderValue(v any, p map[string]any) any {
	switch v := v.(type) {
	case string:
		if m := exactRe.FindStringSubmatch(v); m != nil {
			return lookup(p, m[1])
		}
		return RenderText(v, p)
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, e := range v {
			out[k] = renderValue(e, p)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, e := range v {
			out[i] = renderValue(e, p)
		}
		return out
	default:
		return v
	}
}

// RenderText interpolates every placeholder in s as text: a string as is, a
// number or boolean as JSON, null or missing as empty, an object or array as
// compact JSON. Text that is not a placeholder is left untouched.
func RenderText(s string, p map[string]any) string {
	return RenderTextWith(s, p, nil)
}

// RenderTextWith is RenderText with escape deciding what each substituted
// value becomes: it receives the output rendered so far (author text and
// earlier escaped values) and the value as RenderText would insert it, and
// returns the text to insert. Text around placeholders is never changed. A
// nil escape inserts the value as is.
func RenderTextWith(s string, p map[string]any, escape func(before, value string) string) string {
	var b strings.Builder
	last := 0
	for _, m := range placeholderRe.FindAllStringSubmatchIndex(s, -1) {
		b.WriteString(s[last:m[0]])
		v := text(lookup(p, s[m[2]:m[3]]))
		if escape != nil {
			v = escape(b.String(), v)
		}
		b.WriteString(v)
		last = m[1]
	}
	b.WriteString(s[last:])
	return b.String()
}

func text(v any) string {
	switch v := v.(type) {
	case nil:
		return ""
	case string:
		return v
	case json.Number:
		return v.String()
	default:
		b, err := marshal(v)
		if err != nil {
			return fmt.Sprint(v)
		}
		return string(b)
	}
}

// lookup follows a dotted path through nested objects; it returns nil when
// any element is missing or a step is not an object.
func lookup(p map[string]any, path string) any {
	var cur any = p
	for _, elem := range strings.Split(path, ".") {
		obj, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = obj[elem]
	}
	return cur
}

// marshal encodes v as compact JSON without HTML escaping.
func marshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// ConfigError is one way a node's config does not match a config schema:
// Path is a JSON Pointer into the config ("" for the config itself), cut
// to MaxMessagePointerBytes and ending in "…" when longer, and Message is
// built from the schema alone, never from the config's values, each
// string of the schema in it cut to MaxMessagePointerBytes and the whole
// to MaxErrorMessageBytes. An answer of ConfigErrorLimit errors holds at
// most about 1.3 MB of paths and messages.
type ConfigError struct {
	Path    string `json:"path"`
	Message string `json:"message"`
}

// ValidateConfig checks a node's config, as written (before placeholders
// are rendered), against a config schema compiled as CheckRenderedConfig
// compiles it, and returns what does not match, sorted by path and message. An
// absent or null schema accepts anything. The error is for a schema that
// does not compile or a config that is not JSON; its text never quotes the
// config.
//
// For a config without placeholders (and inside both functions' limits)
// it agrees with CheckRenderedConfig, the check at run start on the
// rendered config.
// Placeholders are allowed as they
// will render: a string that is exactly one placeholder may stand for any
// value, so nothing is reported at it; a string holding a placeholder
// within other text stays a string, so only its string constraints
// (minLength, maxLength, pattern, format and the content keywords, and an
// enum or const that allows a string) are not checked. An anyOf, a oneOf none of whose branches
// matched, or a contains, is met when one branch's (item's) errors are all
// excused so.
//
// Errors are placed where the library places them; a refused property
// name (propertyNames) is at the nearest location the library gives,
// which holds the object, never guessed further.
//
// A config over one of five limits is not checked, and the error says
// which (ErrConfigTooLarge, ErrConfigTooDeep, ErrConfigTooManyValues,
// ErrConfigKeyTooLong, ErrConfigNumberTooLarge; see MaxConfigBytes); nor
// is one too large to check against the schema (ErrConfigTooCostly; see
// MaxCheckBytes). A schema over a schema limit or outside the subset
// (CheckSchema) is not compiled, and the error is CheckSchema's (as an
// invalid schema for the latter). At most ConfigErrorLimit
// errors are returned, the first by path and message of those collected;
// collecting stops past ConfigCollectLimit, and then they are not
// necessarily the first of all. Stopping can only refuse more: a config
// that only a later anyOf or oneOf branch or contains item would excuse
// may then be refused, but a config is never called valid because of the
// cap.
func ValidateConfig(schema, config []byte) ([]ConfigError, error) {
	if len(bytes.TrimSpace(schema)) == 0 {
		return nil, nil
	}
	cost, err := schemaCheck(schema)
	if IsSubsetError(err) {
		return nil, fmt.Errorf("invalid schema: %w", err)
	}
	if err != nil {
		return nil, err
	}
	schemaDoc, err := decode(schema)
	if err != nil {
		return nil, fmt.Errorf("invalid schema: %w", err)
	}
	if schemaDoc == nil {
		return nil, nil
	}
	// The config's limits come before compiling: a config over one is not
	// checked, whatever the schema (one that does not compile included).
	if len(config) > MaxConfigBytes {
		return nil, ErrConfigTooLarge
	}
	if err := checkShape(config); err != nil {
		return nil, err
	}
	if tooCostly(cost, config) {
		return nil, ErrConfigTooCostly
	}
	compiled, err := compile(schemaDoc)
	if err != nil {
		return nil, capMessage(fmt.Errorf("invalid schema: %w", err))
	}
	value, err := decode(config)
	if err != nil {
		// The decoder's message may quote the config.
		return nil, errors.New("config is not valid JSON")
	}
	verr := compiled.Validate(value)
	if verr == nil {
		return []ConfigError{}, nil
	}
	var ve *jsonschema.ValidationError
	if !errors.As(verr, &ve) {
		return nil, verr
	}
	w := configWalk{doc: value, placeholders: hasPlaceholder(value)}
	found := w.errors(ve, nil)
	if len(found) == 0 && !w.excused {
		// Cannot happen as the library nests errors; never call a config
		// that the library refuses valid.
		found = []locError{{msg: "does not match the schema"}}
	}
	// Errors are kept as location tokens and keywords until they are
	// selected: a pointer or a text per error would cost the errors times
	// their path's length or the schema's strings.
	kept, _ := selectErrors(found, ConfigErrorLimit, configText)
	out := make([]ConfigError, len(kept))
	for i, e := range kept {
		out[i] = ConfigError{Path: messagePointer(e.loc), Message: e.text}
	}
	return out, nil
}

// comparePointers compares the JSON Pointers of locations a and b as
// strings.Compare compares the pointer strings (byte order), without
// building them. Equal leading tokens are skipped (a pointer comparison
// for the same key string); the rest is compared byte by byte, escapes
// included.
func comparePointers(a, b []string) int {
	k := 0
	for k < len(a) && k < len(b) && a[k] == b[k] {
		k++
	}
	ca, cb := pointerBytes{toks: a[k:], i: -1}, pointerBytes{toks: b[k:], i: -1}
	for {
		x, okx := ca.next()
		y, oky := cb.next()
		switch {
		case !okx && !oky:
			return 0
		case !okx:
			return -1
		case !oky:
			return 1
		case x != y:
			return cmp.Compare(x, y)
		}
	}
}

// pointerBytes yields the bytes of the JSON Pointer of toks, one by one.
type pointerBytes struct {
	toks []string
	t, i int  // token, byte within it; i == -1: its "/" is next
	esc  byte // the second byte of an escape, when one is due
}

func (p *pointerBytes) next() (byte, bool) {
	if p.esc != 0 {
		b := p.esc
		p.esc = 0
		return b, true
	}
	for p.t < len(p.toks) {
		if p.i == -1 {
			p.i = 0
			return '/', true
		}
		tok := p.toks[p.t]
		if p.i == len(tok) {
			p.t, p.i = p.t+1, -1
			continue
		}
		c := tok[p.i]
		p.i++
		switch c {
		case '~':
			p.esc = '0'
			return '~', true
		case '/':
			p.esc = '1'
			return '~', true
		}
		return c, true
	}
	return 0, false
}

// hasPlaceholder reports whether any string value in doc holds a
// placeholder; without one no error is looked up for a placeholder.
func hasPlaceholder(doc any) bool {
	switch v := doc.(type) {
	case string:
		return placeholderRe.MatchString(v)
	case map[string]any:
		for _, e := range v {
			if hasPlaceholder(e) {
				return true
			}
		}
	case []any:
		for _, e := range v {
			if hasPlaceholder(e) {
				return true
			}
		}
	}
	return false
}

// MaxConfigBytes, MaxConfigDepth, MaxConfigValues, MaxConfigKeyBytes and
// MaxConfigNumberBytes with MaxConfigExponent bound what a caller of
// ValidateConfig can cost with a config: the console checks configs from
// any of its callers, and its container's memory limit is 256Mi. A config
// over any of them is not checked (a sentinel error below). They are found
// by one scan of the raw bytes before the config is decoded. They bound
// the config, not the schema: inside them the worst configs measured
// (TestValidateConfigWorstCost, TestValidateConfigNumberCost) stay under
// 120 MB of heap in use, but time grows with the schema's width (in one
// measurement on a laptop, a number enum of about 100 values against
// 10,000 numbers took about 1.5 to 2.5 s). Without them cost grows with
// the errors times their depth and key lengths, and with numbers'
// exponents (the library reads every number into a big.Rat).
// ConfigCollectLimit bounds the errors collected. The console also runs
// one check at a time.
//
// They do not bound the schema: CheckSchema's limits do (MaxSchemaBytes),
// and MaxCheckBytes and MaxRegexSteps bound the config and schema
// together, estimated from the schema's weight and regex weight and the
// config's values, depth and bytes (see MaxSchemaWeight and
// MaxRegexSteps). CheckRenderedConfig, the operator's check at run start,
// has the wider MaxRendered limits in place of the first three, and the
// same MaxCheckBytes and MaxRegexSteps.
const (
	// MaxConfigBytes is the most bytes a config may have.
	MaxConfigBytes = 256 << 10
	// MaxConfigDepth is how deeply objects and arrays may nest.
	MaxConfigDepth = 32
	// MaxConfigValues is how many JSON values a config may hold: every
	// object, array, string, number, true, false and null, itself
	// included; object keys do not count.
	MaxConfigValues = 10000
	// MaxConfigKeyBytes is the longest an object key may be: its raw bytes
	// between the quotes, so a multi-byte character counts its UTF-8
	// bytes and an escape such as \u00e9 counts six.
	MaxConfigKeyBytes = 256
	// MaxConfigNumberBytes is the longest a number may be, as written.
	MaxConfigNumberBytes = 64
	// MaxConfigExponent is the largest absolute exponent a number may
	// have, by value (1e0400 is 400).
	MaxConfigExponent = 400
)

// The errors of ValidateConfig for a config over one of its limits: it is
// not checked. None quotes the config.
var (
	ErrConfigTooLarge       = fmt.Errorf("config is larger than %d KiB: not checked", MaxConfigBytes>>10)
	ErrConfigTooDeep        = fmt.Errorf("config nests objects and arrays more than %d deep: not checked", MaxConfigDepth)
	ErrConfigTooManyValues  = fmt.Errorf("config holds more than %d values: not checked", MaxConfigValues)
	ErrConfigKeyTooLong     = fmt.Errorf("config has a key longer than %d bytes: not checked", MaxConfigKeyBytes)
	ErrConfigNumberTooLarge = fmt.Errorf("config has a number longer than %d bytes or with an exponent over %d: not checked",
		MaxConfigNumberBytes, MaxConfigExponent)
	ErrConfigTooCostly = errors.New("config is too large to check against this schema: not checked")
)

// checkShape is ErrConfigTooDeep, ErrConfigTooManyValues,
// ErrConfigKeyTooLong or ErrConfigNumberTooLarge (in that order) when
// data is over the limit, else nil.
func checkShape(data []byte) error {
	d := scanShape(data)
	switch {
	case d.depth > MaxConfigDepth:
		return ErrConfigTooDeep
	case d.values > MaxConfigValues:
		return ErrConfigTooManyValues
	case d.longestKey > MaxConfigKeyBytes:
		return ErrConfigKeyTooLong
	case d.bigNumber:
		return ErrConfigNumberTooLarge
	}
	return nil
}

// shape is what scanShape measures.
type shape struct {
	depth      int  // deepest nesting of objects and arrays
	values     int  // values: objects, arrays, strings, numbers, literals
	longestKey int  // the longest object key's raw bytes between quotes
	bigNumber  bool // a number over MaxConfigNumberBytes or MaxConfigExponent
	numbers    int  // values that are numbers
}

// scanShape measures the JSON text data in one pass, without decoding it
// or allocating. It is exact on valid JSON; on invalid JSON its counts
// mean nothing, and the decoder refuses the text afterwards. A string is
// a key when the next character after it (white space skipped) is ':'.
func scanShape(data []byte) shape {
	var s shape
	d := 0
	scalar := false // inside a number or literal
	pending := -1   // raw length of a string not yet known to be a key
	// The number being read: its length, whether its exponent has begun,
	// and the exponent's value, which stops growing past
	// MaxConfigExponent so it cannot overflow.
	number, numLen, inExp, exp := false, 0, false, 0
	flush := func() {
		if pending >= 0 {
			s.values++
			pending = -1
		}
	}
	for i := 0; i < len(data); i++ {
		c := data[i]
		switch c {
		case ' ', '\t', '\n', '\r':
			scalar = false
		case '"':
			flush()
			scalar = false
			start := i + 1
			for i++; i < len(data) && data[i] != '"'; i++ {
				if data[i] == '\\' {
					i++
				}
			}
			pending = min(i, len(data)) - start
		case ':':
			if pending >= 0 {
				s.longestKey = max(s.longestKey, pending)
				pending = -1
			}
			scalar = false
		case '{', '[':
			flush()
			s.values++
			d++
			s.depth = max(s.depth, d)
			scalar = false
		case '}', ']', ',':
			flush()
			if c != ',' {
				d--
			}
			scalar = false
		default:
			flush()
			if !scalar {
				s.values++
				scalar = true
				number = c == '-' || '0' <= c && c <= '9'
				numLen, inExp, exp = 0, false, 0
				if number {
					s.numbers++
				}
			}
			if !number {
				break
			}
			numLen++
			switch {
			case c == 'e' || c == 'E':
				inExp = true
			case inExp && '0' <= c && c <= '9' && exp <= MaxConfigExponent:
				exp = exp*10 + int(c-'0')
			}
			if numLen > MaxConfigNumberBytes || exp > MaxConfigExponent {
				s.bigNumber = true
			}
		}
	}
	flush()
	return s
}

// ConfigErrorLimit is the most errors ValidateConfig returns: the first by
// path and message of those collected.
const ConfigErrorLimit = 1000

// ConfigCollectLimit is how many errors ValidateConfig collects before it
// stops looking (a schema's required list times the caller's objects
// could otherwise multiply). Past it, the errors returned are the first
// ConfigErrorLimit of those collected, not necessarily the first of all.
// The errors of anyOf branches that were looked at count too. Stopping
// only refuses more: a config that only a later anyOf or oneOf branch or
// contains item would excuse (a placeholder) may be refused, never the
// reverse.
const ConfigCollectLimit = 20000

// configWalk collects the errors of a validation error tree over doc.
type configWalk struct {
	doc any
	// placeholders is set when a string value in doc holds a placeholder.
	placeholders bool
	// excused is set when an error was dropped for a placeholder.
	excused bool
	// collected counts the errors made; full is set past
	// ConfigCollectLimit, and the walk then stops.
	collected int
	full      bool
}

// keep counts errs as collected and returns them.
func (w *configWalk) keep(errs []locError) []locError {
	w.collected += len(errs)
	if w.collected > ConfigCollectLimit {
		w.full = true
	}
	return errs
}

// errors are the errors of ve; base is the instance location of its
// nearest ancestor. The library validates a property name (propertyNames)
// and decoded content (contentSchema) on their own, so such an error has
// no location in the config and its causes are located in the name or
// the content: it is one error at base, its causes unread.
func (w *configWalk) errors(ve *jsonschema.ValidationError, base []string) []locError {
	if w.full {
		return nil
	}
	switch ve.ErrorKind.(type) {
	case *kind.PropertyNames:
		// base holds the object with the name; the library does not say
		// which object, so neither does the error (nor the name).
		return w.keep([]locError{{loc: base, msg: "property name not allowed"}})
	case *kind.ContentSchema:
		if w.placeholderExcuses(&jsonschema.ValidationError{InstanceLocation: base, ErrorKind: ve.ErrorKind}) {
			w.excused = true
			return nil
		}
		return w.keep([]locError{{loc: base, msg: "does not match the schema"}})
	}
	if w.placeholderExcuses(ve) {
		w.excused = true
		return nil
	}
	switch k := ve.ErrorKind.(type) {
	case *kind.AnyOf, *kind.Contains:
		return w.anyBranch(ve, "must match one of the allowed schemas")
	case *kind.OneOf:
		if k.Subschemas == nil {
			return w.anyBranch(ve, "must match one of the allowed schemas")
		}
	}
	if len(ve.Causes) == 0 {
		return w.keep(leafErrors(ve))
	}
	var out []locError
	for _, c := range ve.Causes {
		if w.full {
			break
		}
		out = append(out, w.errors(c, ve.InstanceLocation)...)
	}
	return out
}

// anyBranch is the error of a keyword met by any one of its causes: none
// when the errors of one cause are all excused, else one error at the
// keyword's location (the branches' own errors would contradict each
// other).
func (w *configWalk) anyBranch(ve *jsonschema.ValidationError, msg string) []locError {
	for _, c := range ve.Causes {
		// A branch cut short by the collect limit is not met.
		if len(w.errors(c, ve.InstanceLocation)) == 0 && !w.full {
			return nil
		}
	}
	if len(ve.Causes) == 0 {
		return w.keep(leafErrors(ve))
	}
	return w.keep([]locError{{loc: ve.InstanceLocation, msg: msg}})
}

// placeholderExcuses reports whether the value ve is about stands for a
// placeholder that excuses ve: one that is the whole string excuses any
// error, one within a string excuses a string constraint's.
func (w *configWalk) placeholderExcuses(ve *jsonschema.ValidationError) bool {
	if !w.placeholders {
		return false
	}
	s, ok := at(w.doc, ve.InstanceLocation).(string)
	if !ok || !placeholderRe.MatchString(s) {
		return false
	}
	if exactRe.MatchString(s) {
		return true
	}
	switch k := ve.ErrorKind.(type) {
	case *kind.MinLength, *kind.MaxLength, *kind.Pattern, *kind.Format,
		*kind.ContentEncoding, *kind.ContentMediaType, *kind.ContentSchema:
		return true
	case *kind.Enum:
		// The rendered value is a string: only a string may be allowed.
		return slices.ContainsFunc(k.Want, func(v any) bool { _, ok := v.(string); return ok })
	case *kind.Const:
		_, ok := k.Want.(string)
		return ok
	}
	return false
}

// at is the value at loc in doc; nil when there is none.
func at(doc any, loc []string) any {
	cur := doc
	for _, tok := range loc {
		switch v := cur.(type) {
		case map[string]any:
			cur = v[tok]
		case []any:
			i, err := strconv.Atoi(tok)
			if err != nil || i < 0 || i >= len(v) {
				return nil
			}
			cur = v[i]
		default:
			return nil
		}
	}
	return cur
}

// pointerEscape escapes one JSON Pointer reference token.
var pointerEscape = strings.NewReplacer("~", "~0", "/", "~1")

// pointer is the JSON Pointer of loc.
func pointer(loc []string) string {
	var b strings.Builder
	for _, tok := range loc {
		b.WriteByte('/')
		b.WriteString(pointerEscape.Replace(tok))
	}
	return b.String()
}

// leafErrors are the errors of one failed keyword, each its location and
// the keyword (configText words it, from the keyword and the schema's own
// values, when it is kept). An error about named properties (missing,
// not allowed) is one per property, at its pointer.
func leafErrors(ve *jsonschema.ValidationError) []locError {
	here := ve.InstanceLocation
	each := func(props []string) []locError {
		out := make([]locError, 0, len(props))
		for _, p := range props {
			out = append(out, locError{loc: append(here[:len(here):len(here)], p), kind: ve.ErrorKind, prop: p})
		}
		return out
	}
	switch k := ve.ErrorKind.(type) {
	case *kind.Required:
		return each(k.Missing)
	case *kind.Dependency:
		return each(k.Missing)
	case *kind.DependentRequired:
		return each(k.Missing)
	case *kind.AdditionalProperties:
		return each(k.Properties)
	}
	return []locError{{loc: here, kind: ve.ErrorKind}}
}

// ratText writes a schema's number as a JSON number would read.
func ratText(r *big.Rat) string {
	if r == nil {
		return "?"
	}
	if r.IsInt() {
		return r.Num().String()
	}
	f, _ := r.Float64()
	return strconv.FormatFloat(f, 'g', -1, 64)
}
