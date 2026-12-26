package params

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp/syntax"
	"slices"
	"strconv"
	"strings"
)

// MaxSchemaBytes, MaxSchemaDepth, MaxSchemaValues, MaxSchemaRequired,
// MaxSchemaEnum, MaxSchemaBranches and MaxSchemaNameBytes bound what a
// schema can cost, with the config number limits (MaxConfigNumberBytes,
// MaxConfigExponent) on every number a schema holds: a rill's config
// schema and a pipeline's params schema are written by whoever installs
// the rill or writes the pipeline, and are compiled and evaluated in the
// shared operator and console. Bytes, depth, values and numbers are found
// by one scan of the raw bytes before the schema is decoded (scanShape,
// which judges a number on its text as written, as for a config); names by
// a walk of the whole decoded schema; required, enums and branches by
// CheckSchema's walk of the decoded schema, where a schema is expected.
// With the subset (see CheckSchema) and the budget (MaxCheckBytes,
// MaxRegexSteps, MaxNumberComparisons), the worst schemas against the
// worst configs stay under 64 MB of heap and 2 s (TestLimitsBoundCost).
const (
	// MaxSchemaBytes is the most bytes a schema may have.
	MaxSchemaBytes = 64 << 10
	// MaxSchemaDepth is how deeply a schema's objects and arrays may nest.
	MaxSchemaDepth = 32
	// MaxSchemaValues is how many JSON values a schema may hold, counted
	// as for MaxConfigValues.
	MaxSchemaValues = 5000
	// MaxSchemaRequired is the most names in one required.
	MaxSchemaRequired = 100
	// MaxSchemaEnum is the most entries in one enum.
	MaxSchemaEnum = 1000
	// MaxSchemaBranches is the most members in one oneOf.
	MaxSchemaBranches = 32
	// MaxSchemaPatternBytes is the most bytes in one pattern.
	MaxSchemaPatternBytes = 256
	// MaxSchemaPatternInst is the largest one pattern may compile to,
	// counted by patternInst.
	MaxSchemaPatternInst = 1000
	// MaxSchemaPatternRanges is the most ranges one character class of a
	// pattern may hold: a class is matched by a search of its ranges
	// (\pL, 659 ranges, matched about 6 times slower than '.'). Patterns
	// are ASCII (patternAllowed), so only a negated class reaches 65.
	MaxSchemaPatternRanges = 64
	// MaxSchemaPatternInstTotal is the most a schema's patterns may
	// compile to together, counted by patternInst: the library keeps
	// every compiled pattern, about 50 bytes per instruction (1,953
	// patterns of 1,000 instructions, as many as 64 KiB holds, took 107 MB
	// to compile).
	MaxSchemaPatternInstTotal = 20000
	// MaxSchemaNameBytes is the longest an object member's name may be,
	// anywhere in a schema (a property's name, a key inside a const, enum,
	// default or example), and a name in a required list, counted by
	// nameBytes. The library keeps a location for every schema below a
	// property, its path of names, so names multiply with depth and
	// children: 8 nested names of 4,000 bytes above 1,320 children took
	// 422 MB to compile. At this limit the worst schema measured (14
	// nested names above 2,485 children) compiles in under 30 MB and
	// 0.3 s (TestLimitsBoundCost).
	MaxSchemaNameBytes = 64
)

// MaxRenderedBytes, MaxRenderedDepth and MaxRenderedValues bound a node's
// config after params are rendered into it, as CheckRenderedConfig checks
// it. They are wider than the config limits: a param rendered whole into a
// field adds its own size and depth. Keys and numbers have the config
// limits (MaxConfigKeyBytes, MaxConfigNumberBytes, MaxConfigExponent).
const (
	// MaxRenderedBytes is the most bytes a rendered config may have.
	MaxRenderedBytes = 512 << 10
	// MaxRenderedDepth is how deeply its objects and arrays may nest.
	MaxRenderedDepth = 48
	// MaxRenderedValues is how many JSON values it may hold.
	MaxRenderedValues = 20000
)

// MaxSchemaWeight and MaxCheckBytes bound what a check of a document
// against a schema can cost, whatever shape the schema takes within the
// limits and the subset. The library builds every error it finds before any is
// dropped, so its memory grows with the schema's parts a value faces
// (schemaWeight), with the document's values, and with their depth (each
// error carries its location and a chain of the errors around it).
// checkBytes estimates that memory, and a document whose estimate passes
// MaxCheckBytes is not checked against the schema.
//
// The estimate is (weight + CheckBytesA) x values x (CheckBytesB +
// CheckBytesC x depth) bytes, depth and values by scanShape. Its constants
// were fitted on a laptop to the worst shapes when schemas could recurse
// (wide required lists checked at every level of documents up to 48
// deep, anyOf of anyOf, a 1000-number enum), where measured peaks
// (HeapAlloc sampled every 5 ms) stayed at or under about 51 MB. Inside
// the subset a schema reaches at most MaxSchemaDepth levels of a
// document, and the worst pairs measured (a oneOf of 32 wide required
// lists, the items of 32 members, oneOfs at nine successive locations, a
// 1000-number enum, 100 required names under items at depths 3 to 31,
// params filled by a default) peak at or under about 25 MB and 0.6 s, and
// oneOfs of 32 members of one failing keyword at about 40 MB (with
// MemberWeight); number comparisons cost time rather than memory, and
// have their own budget (MaxNumberComparisons). See TestLimitsBoundCost.
// A starter rill's schema (weight up to 7) leaves a 10,000-value document
// of depth 8 more than 1.5x room.
const (
	// MaxSchemaWeight is the heaviest a schema may be. No value of a
	// schema adds more than 1+MemberWeight to its weight (an empty oneOf
	// member), so MaxSchemaValues keeps it at or under this; the check is
	// a backstop.
	MaxSchemaWeight = (1 + MemberWeight) * MaxSchemaValues
	// MemberWeight is what each oneOf member adds to the weight at its
	// location, beside its own weight. The library builds an error for
	// every member that fails, with the error of its keyword below it,
	// and a value at a shallow depth costs more per error than A, B and C
	// give one unit of weight (they were fitted on required lists, which
	// weigh a name each and fail once). Fitted to the members that cost
	// the most per unit, a single failing keyword each (type, const,
	// enum, a bound, a length): 32 such members under items took 45 to 78
	// MB with 1 (a top-level array, as many values as the budget gave),
	// and with 4 take at most about 40 MB (TestLimitsBoundCost).
	MemberWeight = 4
	// MaxCheckBytes is the most checkBytes may be for a document to be
	// checked against a schema.
	MaxCheckBytes = 32 << 20
	// CheckBytesA, CheckBytesB and CheckBytesC are the constants of
	// checkBytes: a failing value costs memory even under a light schema
	// (A), and more the deeper it is (B, C).
	CheckBytesA = 1
	CheckBytesB = 10
	CheckBytesC = 33
)

// MaxNumberComparisons bounds the time number comparisons take to check
// a document. The library reads both numbers of each comparison (an enum
// entry, a const, a bound, a uniqueItems pair) into a big.Rat, again
// every time, which takes up to about 10 µs a comparison at the number
// limits (64 characters, exponents of 400, on both sides; measured on a
// laptop). numberComparisons, the schema's number weight
// (schemaNumberWeight) times the document's numbers (scanShape), bounds
// the comparisons made, and a document whose comparisons pass
// MaxNumberComparisons is not checked. The worst pairs inside it (32
// members' consts or enums, an enum of 100, 32 members' bounds or
// uniqueItems, against numbers at the limits) take about 0.6 s
// (TestLimitsBoundCost). A 10-entry number enum takes 5,000 numbers; no
// starter rill compares numbers but csv-json, whose uniqueItems takes a
// config of 10,000 numbers.
const MaxNumberComparisons = 50_000

// MaxRegexSteps bounds the time patterns take to check a document. Go's
// regexp matches a string in time proportional to its length and the
// pattern's program, at worst about 6.3 ns per unit of patternInst and
// byte (measured on a laptop: unanchored patterns that keep every thread
// alive; '.' 6.1 ns per instruction, a class of 64 ranges 12.5 ns, counted
// 2). regexSteps is the schema's regex weight (schemaRegexWeight)
// times the document's bytes, an upper bound on the instructions run for
// every string, and a document whose steps pass MaxRegexSteps is not
// checked. The worst pairs inside it take about 0.9 s (TestLimitsBoundCost).
// A real config is never mostly one patterned string: every starter rill
// takes a 64 KiB config with 1.5x room (the http rill's credential
// pattern counts 762, 3x).
const MaxRegexSteps = 150_000_000

// MaxMessagePointerBytes and MaxMessageBytes bound the messages of
// Effective and CheckRenderedConfig, which the operator writes to a Run's
// status, and the locations ValidateConfig returns. A document inside
// the limits can hold errors by the thousand at locations of kilobytes
// (32 levels of 256-byte keys): a message names the first errors only,
// and how many more there are.
const (
	// MaxMessagePointerBytes is the longest a location (a JSON Pointer)
	// is written in a message or a ConfigError; a longer one is cut to
	// this many bytes and ends in "…".
	MaxMessagePointerBytes = 256
	// MaxMessageBytes is the longest the message of Effective or
	// CheckRenderedConfig may be; a longer one is cut and ends in "…".
	MaxMessageBytes = 8 << 10
	// MaxErrorMessageBytes is the longest one error's text may be, in a
	// message or a ConfigError; a longer one is cut and ends in "…".
	MaxErrorMessageBytes = 1 << 10
)

// schemaCost is what CheckSchema finds a schema inside the limits costs:
// its weight (schemaWeight), its regex weight (schemaRegexWeight) and its
// number weight (schemaNumberWeight).
type schemaCost struct {
	weight, regex, number int
}

// CheckSchema is nil for an empty or null schema and for one inside the
// limits and the subset; else an error naming the limit, or the keyword
// outside the subset. It does not compile the schema. A schema that is
// not JSON is nil: the decoder refuses it later.
//
// The subset (see subsetKeywords) has no references or identifiers:
// every schema object applies at one place, so what a schema can cost is
// known from the schema alone (schemaWeight). A schema outside it is
// refused with a subsetError (IsSubsetError), which the checks report as
// an invalid schema.
func CheckSchema(schema []byte) error {
	_, err := schemaCheck(schema)
	return err
}

// schemaCheck is CheckSchema, and the schema's cost when it is inside the
// limits and the subset (zero for an empty, null or not JSON schema).
func schemaCheck(schema []byte) (schemaCost, error) {
	if len(bytes.TrimSpace(schema)) == 0 {
		return schemaCost{}, nil
	}
	if len(schema) > MaxSchemaBytes {
		return schemaCost{}, fmt.Errorf("schema is larger than %d KiB", MaxSchemaBytes>>10)
	}
	d := scanShape(schema)
	switch {
	case d.depth > MaxSchemaDepth:
		return schemaCost{}, fmt.Errorf("schema nests more than %d deep", MaxSchemaDepth)
	case d.values > MaxSchemaValues:
		return schemaCost{}, fmt.Errorf("schema holds more than %d values", MaxSchemaValues)
	case d.bigNumber:
		return schemaCost{}, fmt.Errorf("schema has a number longer than %d characters or with an exponent over %d",
			MaxConfigNumberBytes, MaxConfigExponent)
	}
	doc, err := decode(schema)
	if err != nil || doc == nil {
		return schemaCost{}, nil
	}
	longName := fmt.Errorf("schema has a name longer than %d bytes", MaxSchemaNameBytes)
	if hasLongName(doc) {
		return schemaCost{}, longName
	}
	var w subsetWalk
	w.schema(doc, true, false)
	switch {
	case w.err != nil:
		return schemaCost{}, w.err
	case w.name:
		return schemaCost{}, longName
	case w.required:
		return schemaCost{}, fmt.Errorf("schema has a required list of more than %d names", MaxSchemaRequired)
	case w.enum:
		return schemaCost{}, fmt.Errorf("schema has an enum of more than %d entries", MaxSchemaEnum)
	case w.branches:
		return schemaCost{}, fmt.Errorf("schema has more than %d members in one oneOf", MaxSchemaBranches)
	}
	weight := schemaWeight(doc)
	if weight > MaxSchemaWeight {
		return schemaCost{}, errors.New("schema is too heavy to check documents against")
	}
	return schemaCost{weight: weight, regex: schemaRegexWeight(doc, w.inst), number: schemaNumberWeight(doc)}, nil
}

// patternInst is the size of the program the pattern p compiles to,
// parsed as the library's regexp engine (Go's regexp.Compile) parses it:
// its instructions, a character class (an instruction matching a rune
// against ranges, case folding included) counting 2, as it takes up to
// twice as long to match. It is -1 if p does not parse, and
// MaxSchemaPatternInst+1 if a class holds more than
// MaxSchemaPatternRanges ranges. Go's parser refuses a repeat count over
// 1000 and nested repeats that would expand past it, so a pattern within
// MaxSchemaPatternBytes compiles to at most about 36,000 instructions and
// 7 MB before it is counted.
func patternInst(p string) int {
	re, err := syntax.Parse(p, syntax.Perl)
	if err != nil {
		return -1
	}
	prog, err := syntax.Compile(re.Simplify())
	if err != nil {
		return -1
	}
	n := 0
	for _, in := range prog.Inst {
		n++
		if in.Op == syntax.InstRune {
			if len(in.Rune) > 2*MaxSchemaPatternRanges {
				return MaxSchemaPatternInst + 1
			}
			n++
		}
	}
	return n
}

// patternAllowed is nil for a pattern Go's parser takes without case
// folding or Unicode tables, both unbounded in time (one pattern of 246
// bytes, (?i) over wide ranges, took 96 ms to parse): printable ASCII
// bytes only, a group opened only as ( or (?:, and no escape naming a
// Unicode class (\p, \P) or a code point above 0x7F (\x, \x{…}, octal).
// It scans p before p is parsed, item by item as Go's parser does, so that
// \(? or [(?] is not a group: escapes, \Q…\E, and in a class a ] first
// (a literal), [:name:] (one item), \d and the like, and ranges (whose
// upper end is one character, [ included). What does not parse, the
// parser refuses after.
func patternAllowed(p string) error {
	const (
		chars = subsetError("schema has a pattern with characters that are not allowed")
		flags = subsetError("schema has a pattern that uses flags or named groups, which are not allowed")
	)
	for i := range len(p) {
		if p[i] < 0x20 || p[i] > 0x7e {
			return chars
		}
	}
	// char is the end of the character at p[i] in a class, and false if
	// it is an escape not allowed.
	char := func(i int) (int, bool) {
		if i < len(p) && p[i] == '\\' {
			n := escapeLen(p[i:])
			return i + n, n > 0
		}
		return i + 1, true
	}
	class, first, ok := false, false, true
	for i := 0; i < len(p) && ok; {
		switch c := p[i]; {
		case class && c == ']' && !first:
			class = false
			i++
		case class:
			first = false
			if strings.HasPrefix(p[i:], "[:") {
				if j := strings.Index(p[i+2:], ":]"); j >= 0 {
					i += j + 4
					break
				}
			}
			if c == '\\' && i+1 < len(p) && strings.IndexByte("dDsSwW", p[i+1]) >= 0 {
				i += 2
				break
			}
			if i, ok = char(i); ok && i+1 < len(p) && p[i] == '-' && p[i+1] != ']' {
				i, ok = char(i + 1)
			}
		case c == '\\' && strings.HasPrefix(p[i:], `\Q`):
			_, rest, _ := strings.Cut(p[i+2:], `\E`)
			i = len(p) - len(rest)
		case c == '\\':
			i, ok = char(i)
		case c == '[':
			class, first = true, true
			i++
			if strings.HasPrefix(p[i:], "^") {
				i++
			}
		case strings.HasPrefix(p[i:], "(?") && !strings.HasPrefix(p[i:], "(?:"):
			return flags
		default:
			i++
		}
	}
	if !ok {
		return chars
	}
	return nil
}

// escapeLen is how many bytes the escape at the start of e (a backslash)
// takes, and 0 if it names a Unicode class or a code point above 0x7F. An
// escape the parser refuses counts 2 (or 1 at the end): the parser
// refuses it after.
func escapeLen(e string) int {
	if len(e) < 2 {
		return 1
	}
	isHex := func(s string) bool {
		return s != "" && !strings.ContainsFunc(s, func(r rune) bool {
			return !('0' <= r && r <= '9' || 'a' <= r && r <= 'f' || 'A' <= r && r <= 'F')
		})
	}
	// ascii is the escape's length n if the digits name a code point of
	// at most 0x7F, else 0.
	ascii := func(digits string, base, n int) int {
		digits = strings.TrimLeft(digits, "0")
		if digits == "" {
			return n
		}
		if v, err := strconv.ParseUint(digits, base, 64); err != nil || v > 0x7f {
			return 0
		}
		return n
	}
	switch c := e[1]; {
	case c == 'p' || c == 'P':
		return 0
	case c == 'x' && strings.HasPrefix(e, `\x{`):
		if end := strings.IndexByte(e, '}'); end > 0 && isHex(e[3:end]) {
			return ascii(e[3:end], 16, end+1)
		}
	case c == 'x':
		if len(e) >= 4 && isHex(e[2:4]) {
			return ascii(e[2:4], 16, 4)
		}
	case '0' <= c && c <= '7':
		n := 2
		for n < 4 && n < len(e) && '0' <= e[n] && e[n] <= '7' {
			n++
		}
		return ascii(e[1:n], 8, n)
	}
	return 2
}

// subsetKeywords are the keywords a schema may use (the spec's Amendment
// 1): annotations, and validation keywords that each apply once at their
// location. Keys starting with "x-" are annotations too, and $schema is
// allowed at the root only.
var subsetKeywords = map[string]bool{
	"title": true, "description": true, "default": true, "examples": true, "$comment": true,
	"deprecated": true, "readOnly": true, "writeOnly": true,
	"type": true, "enum": true, "const": true,
	"properties": true, "required": true, "additionalProperties": true, "minProperties": true, "maxProperties": true,
	"items": true, "minItems": true, "maxItems": true, "uniqueItems": true,
	"minLength": true, "maxLength": true, "pattern": true, "format": true,
	"minimum": true, "maximum": true, "exclusiveMinimum": true, "exclusiveMaximum": true, "multipleOf": true,
	"oneOf": true,
}

// subsetError is CheckSchema's error for a schema outside the subset.
type subsetError string

func (e subsetError) Error() string { return string(e) }

// IsSubsetError reports whether err is CheckSchema's error for a schema
// outside the subset.
func IsSubsetError(err error) bool {
	var e subsetError
	return errors.As(err, &e)
}

// keywordNotAllowed is the error for the key k at a schema position. The
// key is schema vocabulary, not content, but it is named only when it is
// a plain name: 1 to 40 bytes of letters, digits, $, _ and -.
func keywordNotAllowed(k string) error {
	if len(k) == 0 || len(k) > 40 || strings.ContainsFunc(k, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '$' || r == '_' || r == '-')
	}) {
		return subsetError("schema uses a keyword that is not allowed")
	}
	return subsetError(fmt.Sprintf("schema uses the keyword %q, which is not allowed", k))
}

// formNotAllowed is the error for the keyword k, of the subset, with a
// value of a kind the subset does not allow.
func formNotAllowed(k string) error {
	return subsetError(fmt.Sprintf("schema uses the keyword %q in a form that is not allowed", k))
}

// nameBytes is the length of the name n in a JSON Pointer: its bytes,
// each ~ and / counted twice (escaped as ~0 and ~1).
func nameBytes(n string) int {
	return len(n) + strings.Count(n, "~") + strings.Count(n, "/")
}

// hasLongName reports whether the decoded data v holds an object member
// whose name is longer than MaxSchemaNameBytes (nameBytes), at any depth.
func hasLongName(v any) bool {
	switch v := v.(type) {
	case map[string]any:
		for k, e := range v {
			if nameBytes(k) > MaxSchemaNameBytes || hasLongName(e) {
				return true
			}
		}
	case []any:
		return slices.ContainsFunc(v, hasLongName)
	}
	return false
}

// subsetWalk is the state of CheckSchema's walk: the first keyword or form
// outside the subset or pattern limit passed (patterns are parsed as they
// are met, so the walk stops at the first one over a limit), which list
// limits the schema is over, whether a required list holds a name longer
// than MaxSchemaNameBytes, the instructions of its patterns together,
// and each pattern's instructions (patternInst), kept so that a pattern
// is parsed once.
type subsetWalk struct {
	err                            error
	required, enum, branches, name bool
	patternInst                    int
	inst                           map[string]int
}

// schema checks the schema v and every schema below it, keys in sorted
// order so the first error found is always the same. root is true for
// the document's root, member for a member of a oneOf. A boolean schema
// has nothing to check. The walk stops at the first error.
func (w *subsetWalk) schema(v any, root, member bool) {
	s, ok := v.(map[string]any)
	if !ok || w.err != nil {
		return
	}
	isSchema := func(v any) bool {
		switch v.(type) {
		case map[string]any, bool:
			return true
		}
		return false
	}
	for _, k := range slices.Sorted(maps.Keys(s)) {
		if w.err != nil {
			return
		}
		v := s[k]
		switch {
		case k == "$schema":
			// Only 2020-12: older drafts assert format, which no limit
			// here bounds.
			if !root {
				w.err = keywordNotAllowed(k)
			} else if v != metaschema2020 && v != metaschema2020+"#" {
				w.err = formNotAllowed(k)
			}
		case strings.HasPrefix(k, "x-"):
		case !subsetKeywords[k]:
			w.err = keywordNotAllowed(k)
		case k == "properties":
			m, ok := v.(map[string]any)
			if !ok {
				w.err = formNotAllowed(k)
				return
			}
			for _, p := range slices.Sorted(maps.Keys(m)) {
				if !isSchema(m[p]) {
					w.err = formNotAllowed(k)
					return
				}
				w.schema(m[p], false, false)
			}
		case k == "items" || k == "additionalProperties":
			if !isSchema(v) {
				w.err = formNotAllowed(k)
				return
			}
			w.schema(v, false, false)
		case k == "oneOf":
			l, ok := v.([]any)
			if !ok || len(l) == 0 || member {
				w.err = formNotAllowed(k)
				return
			}
			for _, m := range l {
				if _, ok := m.(map[string]any); !ok {
					w.err = formNotAllowed(k)
					return
				}
			}
			if len(l) > MaxSchemaBranches {
				w.branches = true
			}
			for _, m := range l {
				w.schema(m, false, true)
			}
		case k == "required":
			l, ok := v.([]any)
			if !ok || slices.ContainsFunc(l, func(e any) bool { _, ok := e.(string); return !ok }) {
				w.err = formNotAllowed(k)
				return
			}
			if len(l) > MaxSchemaRequired {
				w.required = true
			}
			if slices.ContainsFunc(l, func(e any) bool { return nameBytes(e.(string)) > MaxSchemaNameBytes }) {
				w.name = true
			}
		case k == "enum":
			l, ok := v.([]any)
			if !ok || len(l) == 0 || slices.ContainsFunc(l, func(e any) bool {
				switch e.(type) {
				case map[string]any, []any:
					return true
				}
				return false
			}) {
				w.err = formNotAllowed(k)
				return
			}
			if len(l) > MaxSchemaEnum {
				w.enum = true
			}
		case k == "pattern":
			p, ok := v.(string)
			switch {
			case !ok:
				w.err = formNotAllowed(k)
			case len(p) > MaxSchemaPatternBytes:
				w.err = fmt.Errorf("schema has a pattern longer than %d bytes", MaxSchemaPatternBytes)
			default:
				if w.err = patternAllowed(p); w.err != nil {
					return
				}
				n, seen := w.inst[p]
				if !seen {
					n = patternInst(p)
					if w.inst == nil {
						w.inst = map[string]int{}
					}
					w.inst[p] = n
				}
				w.patternInst += n
				switch {
				case n < 0:
					w.err = subsetError("schema has a pattern that is not a valid regular expression")
				case n > MaxSchemaPatternInst:
					w.err = errors.New("schema has a pattern that is too complex")
				case w.patternInst > MaxSchemaPatternInstTotal:
					w.err = errors.New("schema's patterns are too complex together")
				}
			}
		case k == "type":
			switch t := v.(type) {
			case string:
			case []any:
				if slices.ContainsFunc(t, func(e any) bool { _, ok := e.(string); return !ok }) {
					w.err = formNotAllowed(k)
				}
			default:
				w.err = formNotAllowed(k)
			}
		}
	}
}

// metaschema2020 is the only $schema a schema may name.
const metaschema2020 = "https://json-schema.org/draft/2020-12/schema"

// validationKeywords are the subset's keywords that can each fail once at
// their location, apart from required, enum and oneOf, which weigh by
// their entries.
var validationKeywords = []string{"type", "enum", "const", "minProperties", "maxProperties", "additionalProperties",
	"minItems", "maxItems", "uniqueItems", "minLength", "maxLength", "pattern", "format",
	"minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf"}

// countValues is how many JSON values the decoded data v holds, itself
// included.
func countValues(v any) int {
	n := 1
	switch v := v.(type) {
	case map[string]any:
		for _, e := range v {
			n += countValues(e)
		}
	case []any:
		for _, e := range v {
			n += countValues(e)
		}
	}
	return n
}

// checkBytes estimates the memory, in bytes, of checking the JSON text
// doc against a schema of the given weight (see MaxCheckBytes), with
// values and depth by scanShape. A document counts as at least one value.
func checkBytes(weight int, doc []byte) int {
	d := scanShape(doc)
	return (weight + CheckBytesA) * max(d.values, 1) * (CheckBytesB + CheckBytesC*d.depth)
}

// regexSteps bounds the regexp instructions run checking the JSON text
// doc against a schema of the given regex weight (see MaxRegexSteps).
func regexSteps(regex int, doc []byte) int {
	return regex * len(doc)
}

// numberComparisons bounds the number comparisons made checking the JSON
// text doc against a schema of the given number weight (see
// MaxNumberComparisons), with the document's numbers by scanShape.
func numberComparisons(number int, doc []byte) int {
	return number * scanShape(doc).numbers
}

// tooCostly reports whether checking the JSON text doc against a schema of
// cost c passes MaxCheckBytes, MaxRegexSteps or MaxNumberComparisons.
func tooCostly(c schemaCost, doc []byte) bool {
	return checkBytes(c.weight, doc) > MaxCheckBytes || regexSteps(c.regex, doc) > MaxRegexSteps ||
		numberComparisons(c.number, doc) > MaxNumberComparisons
}

// schemaWeight is the heaviest weight any single value of a document can
// face under the decoded schema doc, a schema inside the subset: how many
// errors the library may build at one instance location. A schema's
// weight is the larger of what it weighs at its own location and what a
// child value can face:
//
//   - at its own location (here): its own weight, plus MemberWeight for
//     each member of its oneOf and each member's weight here. Its own
//     weight is 1, plus the names in its required, plus 1 for each
//     validation keyword present (validationKeywords), plus the values
//     its enum and const hold beyond the first (each entry is compared
//     whole);
//   - for a child value: every schema at the location (the schema and its
//     oneOf members, all of which the library evaluates) gives the child
//     at most one of its children, and those add up: for an object's
//     value, each gives its heaviest property or its schema-valued
//     additionalProperties; for an array's item, its items.
//
// A value is an object or an array, not both, so the two sides are not
// added. The boolean schema true weighs 0 and false 1. Past
// MaxSchemaWeight the weight is MaxSchemaWeight+1.
func schemaWeight(doc any) int {
	return min(weights{own: ownWeight, falseSchema: 1, member: MemberWeight}.weigh(doc), MaxSchemaWeight+1)
}

// schemaRegexWeight is the most regexp instructions a single string of a
// document can face under the decoded schema doc, a schema inside the
// subset and the pattern limits: added up and taken through children as
// schemaWeight is, a schema's own weight being its pattern's instructions
// (patternInst, as CheckSchema's walk recorded it in inst: the pattern is
// not parsed again), a oneOf member and the boolean schemas adding
// nothing. It is at most MaxSchemaPatternInstTotal.
func schemaRegexWeight(doc any, inst map[string]int) int {
	return weights{own: func(s map[string]any) int {
		p, ok := s["pattern"].(string)
		if !ok {
			return 0
		}
		return max(inst[p], 0)
	}}.weigh(doc)
}

// schemaNumberWeight is the most number comparisons a single number of a
// document can cause under the decoded schema doc, a schema inside the
// subset: added up and taken through children as schemaWeight is, a
// schema's own weight being numberOwnWeight, a oneOf member and the
// boolean schemas adding nothing, and what numberCarry gives added to
// every value below the schema.
func schemaNumberWeight(doc any) int {
	return weights{own: numberOwnWeight, carry: numberCarry}.weigh(doc)
}

// boundKeywords are the subset's keywords that compare a number with a
// number of the schema.
var boundKeywords = []string{"minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf"}

// numberOwnWeight is how many comparisons the schema s makes with a
// number at its own location. The library reads both sides of each into
// a big.Rat, again every time: an enum that holds a number compares a
// number with every entry (strings too); a const with the number, and
// when it holds arrays or objects, writes them out as text first (each
// value counts); each bound once.
func numberOwnWeight(s map[string]any) int {
	n := 0
	if l, ok := s["enum"].([]any); ok && slices.ContainsFunc(l, func(e any) bool { _, ok := e.(json.Number); return ok }) {
		n += len(l)
	}
	if c, ok := s["const"]; ok {
		n += countValues(c)
	}
	for _, k := range boundKeywords {
		if _, ok := s[k]; ok {
			n++
		}
	}
	return n
}

// uniqueItemsComparisons is what uniqueItems counts per number of an
// array's items, nested numbers included. The library compares every pair
// of an array of up to 20 items (190 pairs of 20: 9.5 per item, each
// reading two of the document's numbers, about 7 µs at the limits), and
// reads each number of a longer array once, to hash it. Counted 5: the
// worst pair inside MaxNumberComparisons, 32 members with uniqueItems
// against arrays of 20 numbers at the limits, takes about 0.6 s, and a
// single uniqueItems takes an array of the most numbers a config holds.
const uniqueItemsComparisons = 5

// numberCarry is how many comparisons the schema s makes with each number
// below its location: a const that holds arrays or objects is compared
// with a value of the same shape number by number (one each), and
// uniqueItems compares an array's items (uniqueItemsComparisons).
func numberCarry(s map[string]any) int {
	n := 0
	switch s["const"].(type) {
	case map[string]any, []any:
		n++
	}
	if s["uniqueItems"] == true {
		n += uniqueItemsComparisons
	}
	return n
}

// weights is a measure that weigh takes through a schema: own is a schema
// object's own weight, falseSchema the boolean schema false's, member
// what each oneOf member adds at its location, and carry (if set) what a
// schema object adds to every value below its location.
type weights struct {
	own, carry          func(map[string]any) int
	falseSchema, member int
}

// weigh is the weight of the schema v under w (see schemaWeight). Every
// schema object is weighed once: the subset has no references. The sum
// cannot overflow: no value of a schema adds more than its own weight
// once, and CheckSchema's limits bound those.
func (w weights) weigh(v any) int {
	s, ok := v.(map[string]any)
	if !ok {
		if v == false {
			return w.falseSchema
		}
		return 0
	}
	group := []map[string]any{s}
	if l, ok := s["oneOf"].([]any); ok {
		for _, m := range l {
			if m, ok := m.(map[string]any); ok {
				group = append(group, m)
			}
		}
	}
	here := (len(group) - 1) * w.member
	object, array, carry := 0, 0, 0
	for _, g := range group {
		here += w.own(g)
		if w.carry != nil {
			carry += w.carry(g)
		}
		heaviest := 0
		if m, ok := g["properties"].(map[string]any); ok {
			for _, p := range m {
				heaviest = max(heaviest, w.weigh(p))
			}
		}
		if a, ok := g["additionalProperties"].(map[string]any); ok {
			heaviest = max(heaviest, w.weigh(a))
		}
		object += heaviest
		array += w.weigh(g["items"])
	}
	return max(here, carry+max(object, array))
}

// ownWeight is the weight of the schema s's own keywords (see
// schemaWeight).
func ownWeight(s map[string]any) int {
	n := 1
	if l, ok := s["required"].([]any); ok {
		n += len(l)
	}
	for _, k := range validationKeywords {
		if _, ok := s[k]; ok {
			n++
		}
	}
	if l, ok := s["enum"].([]any); ok && len(l) > 0 {
		n += countValues(l) - 2
	}
	if c, ok := s["const"]; ok {
		n += countValues(c) - 1
	}
	return n
}

// CheckParamsShape applies the config limits (MaxConfigBytes, MaxConfigDepth,
// MaxConfigValues, MaxConfigKeyBytes, number limits) to run params.
func CheckParamsShape(params []byte) error {
	return checkLimits(params, "params", "are", "nest", "hold", "have", shapeLimits{MaxConfigBytes, MaxConfigDepth, MaxConfigValues})
}

// checkRenderedShape applies the rendered-config limits to a node's
// config after params are rendered into it.
func checkRenderedShape(config []byte) error {
	return checkLimits(config, "config, after params are rendered,", "is", "nests", "holds", "has",
		shapeLimits{MaxRenderedBytes, MaxRenderedDepth, MaxRenderedValues})
}

// shapeLimits are the size, depth and value limits of checkLimits.
type shapeLimits struct {
	bytes, depth, values int
}

// checkLimits is an error naming the first limit data is over (bytes,
// depth, values, key length, number size, in that order), else nil. The
// error starts with subject and uses the verbs given, so it reads as a
// sentence for a plural subject as for a singular one.
func checkLimits(data []byte, subject, is, nests, holds, has string, l shapeLimits) error {
	if len(data) > l.bytes {
		return fmt.Errorf("%s %s larger than %d KiB", subject, is, l.bytes>>10)
	}
	d := scanShape(data)
	switch {
	case d.depth > l.depth:
		return fmt.Errorf("%s %s objects and arrays more than %d deep", subject, nests, l.depth)
	case d.values > l.values:
		return fmt.Errorf("%s %s more than %d values", subject, holds, l.values)
	case d.longestKey > MaxConfigKeyBytes:
		return fmt.Errorf("%s %s a key longer than %d bytes", subject, has, MaxConfigKeyBytes)
	case d.bigNumber:
		return fmt.Errorf("%s %s a number longer than %d bytes or with an exponent over %d",
			subject, has, MaxConfigNumberBytes, MaxConfigExponent)
	}
	return nil
}
