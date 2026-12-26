package params

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/santhosh-tekuri/jsonschema/v6/kind"
)

// locError is an error while they are collected: its location as tokens,
// and either a fixed text (msg) or the failed keyword (kind), with the
// property an error about named properties is about (prop). It holds no
// text of its own: the text is made only for the errors a message or an
// answer keeps (selectErrors), from the keyword's fields cut to
// MaxMessagePointerBytes, so collecting costs the same whatever strings
// the schema or the document hold.
type locError struct {
	loc  []string
	msg  string
	kind jsonschema.ErrorKind
	prop string
}

// keptError is an error a message or an answer keeps, with its text.
type keptError struct {
	loc  []string
	text string
}

// selectErrors is the first limit errors of found by location, then by
// text, without repeats (the same location and text), and how many errors
// are left (rest). Errors are ordered by location without text; text is
// made, by words (msg when the error has a fixed text), only for the
// errors at the locations it keeps from, one location at a time. An error
// left at a location no error was kept from is counted without its text,
// so two such errors with the same text count twice. found is reordered.
func selectErrors(found []locError, limit int, words func(locError) string) (kept []keptError, rest int) {
	slices.SortStableFunc(found, func(a, b locError) int { return comparePointers(a.loc, b.loc) })
	text := func(e locError) string {
		if e.kind == nil {
			return e.msg
		}
		return capText(words(e), MaxErrorMessageBytes)
	}
	for i := 0; i < len(found); {
		j := i + 1
		for j < len(found) && slices.Equal(found[j].loc, found[i].loc) {
			j++
		}
		if len(kept) >= limit {
			rest += j - i
			i = j
			continue
		}
		group := make([]keptError, j-i)
		for k, e := range found[i:j] {
			group[k] = keptError{loc: e.loc, text: text(e)}
		}
		slices.SortFunc(group, func(a, b keptError) int { return strings.Compare(a.text, b.text) })
		group = slices.CompactFunc(group, func(a, b keptError) bool { return a.text == b.text })
		n := min(len(group), limit-len(kept))
		kept = append(kept, group[:n]...)
		rest += len(group) - n
		i = j
	}
	return kept, rest
}

// libraryText is the text of the failed keyword k as the library words it
// (LocalizedString), with every string the schema or the document
// supplies cut to MaxMessagePointerBytes before it is put in, and a list
// stopped past MaxErrorMessageBytes: for a short value the text is the
// library's. A keyword whose text holds no such string is worded by the
// library.
func libraryText(e locError) string {
	switch k := e.kind.(type) {
	case *kind.Pattern:
		return quoteCut(k.Got) + " does not match pattern " + quoteCut(k.Want)
	case *kind.Const:
		switch k.Want.(type) {
		case []any, map[string]any:
			return "'const' failed"
		}
		return "value must be " + displayCut(k.Want)
	case *kind.Enum:
		for _, v := range k.Want {
			switch v.(type) {
			case []any, map[string]any:
				return "'enum' failed"
			}
		}
		if len(k.Want) == 1 {
			return "value must be " + displayCut(k.Want[0])
		}
		return "value must be one of " + joinCut(len(k.Want), func(i int) string { return displayCut(k.Want[i]) })
	case *kind.Required:
		if len(k.Missing) == 1 {
			return "missing property " + quoteCut(k.Missing[0])
		}
		return "missing properties " + joinCut(len(k.Missing), func(i int) string { return quoteCut(k.Missing[i]) })
	case *kind.Dependency:
		return "properties " + joinCut(len(k.Missing), func(i int) string { return quoteCut(k.Missing[i]) }) +
			" required, if " + quoteCut(k.Prop) + " exists"
	case *kind.DependentRequired:
		return "properties " + joinCut(len(k.Missing), func(i int) string { return quoteCut(k.Missing[i]) }) +
			" required, if " + quoteCut(k.Prop) + " exists"
	case *kind.AdditionalProperties:
		// The library lists them in map order.
		props := slices.Sorted(slices.Values(k.Properties))
		return "additional properties " + joinCut(len(props), func(i int) string { return quoteCut(props[i]) }) + " not allowed"
	case *kind.PropertyNames:
		return "invalid propertyName " + quoteCut(k.Property)
	case *kind.Format:
		msg := "<nil>"
		if k.Err != nil {
			msg = capText(k.Err.Error(), MaxMessagePointerBytes)
		}
		return displayCut(k.Got) + " is not valid " + capText(k.Want, MaxMessagePointerBytes) + ": " + msg
	}
	return strings.ReplaceAll(e.kind.LocalizedString(printer), "\n", " ")
}

// configText is the text of a ValidateConfig or CheckRenderedConfig error,
// made from the keyword and the schema's own values, never from the
// config's, each string cut to MaxMessagePointerBytes before it is put in.
func configText(e locError) string {
	cut := func(s string) string { return capText(s, MaxMessagePointerBytes) }
	switch k := e.kind.(type) {
	case *kind.Required:
		return "required: " + cut(e.prop)
	case *kind.Dependency:
		return "required when " + cut(k.Prop) + " is set: " + cut(e.prop)
	case *kind.DependentRequired:
		return "required when " + cut(k.Prop) + " is set: " + cut(e.prop)
	case *kind.AdditionalProperties, *kind.FalseSchema:
		return "not allowed"
	case *kind.Type:
		return "must be " + cut(strings.Join(k.Want, " or "))
	case *kind.Enum:
		return "must be one of the allowed values"
	case *kind.Const:
		return "must be the allowed value"
	case *kind.Format:
		return "must be a valid " + cut(k.Want)
	case *kind.Pattern:
		return "must match the pattern " + cut(k.Want)
	case *kind.MinLength:
		return fmt.Sprintf("must be at least %d characters long", k.Want)
	case *kind.MaxLength:
		return fmt.Sprintf("must be at most %d characters long", k.Want)
	case *kind.Minimum:
		return "must be at least " + ratText(k.Want)
	case *kind.Maximum:
		return "must be at most " + ratText(k.Want)
	case *kind.ExclusiveMinimum:
		return "must be greater than " + ratText(k.Want)
	case *kind.ExclusiveMaximum:
		return "must be less than " + ratText(k.Want)
	case *kind.MultipleOf:
		return "must be a multiple of " + ratText(k.Want)
	case *kind.MinProperties:
		return fmt.Sprintf("must have at least %d properties", k.Want)
	case *kind.MaxProperties:
		return fmt.Sprintf("must have at most %d properties", k.Want)
	case *kind.MinItems:
		return fmt.Sprintf("must have at least %d items", k.Want)
	case *kind.MaxItems:
		return fmt.Sprintf("must have at most %d items", k.Want)
	case *kind.AdditionalItems:
		return "must have fewer items"
	case *kind.UniqueItems:
		return "must not have equal items"
	case *kind.MinContains:
		return fmt.Sprintf("must have at least %d items that match", k.Want)
	case *kind.MaxContains:
		return fmt.Sprintf("must have at most %d items that match", k.Want)
	case *kind.Contains, *kind.AnyOf:
		return "must match one of the allowed schemas"
	case *kind.OneOf:
		return "must match exactly one of the allowed schemas"
	case *kind.Not:
		return "must not match the schema"
	case *kind.ContentEncoding:
		return "must be " + cut(k.Want) + " encoded"
	case *kind.ContentMediaType:
		return "must be of media type " + cut(k.Want)
	}
	return "does not match the schema"
}

// quoteBody is s escaped as the library quotes it (as a Go string, a
// double quote unescaped, ' escaped), without the quotes.
func quoteBody(s string) string {
	q := strconv.Quote(s)
	q = strings.ReplaceAll(q, `\"`, `"`)
	return strings.ReplaceAll(q[1:len(q)-1], `'`, `\'`)
}

// quoteCut is s cut to MaxMessagePointerBytes, then quoted as the library
// quotes it.
func quoteCut(s string) string {
	return "'" + quoteBody(capText(s, MaxMessagePointerBytes)) + "'"
}

// displayCut is v as the library displays a value (a string quoted, an
// object or array as "value", anything else as %v), cut as quoteCut cuts.
func displayCut(v any) string {
	switch v := v.(type) {
	case string:
		return quoteCut(v)
	case []any, map[string]any:
		return "value"
	}
	return capText(fmt.Sprint(v), MaxMessagePointerBytes)
}

// joinCut is the n items item gives, joined by ", ", stopped with "…"
// once past MaxErrorMessageBytes: the items after are not made.
func joinCut(n int, item func(i int) string) string {
	var b strings.Builder
	for i := range n {
		if i > 0 {
			b.WriteString(", ")
		}
		if b.Len() > MaxErrorMessageBytes {
			b.WriteString("…")
			break
		}
		b.WriteString(item(i))
	}
	return b.String()
}
