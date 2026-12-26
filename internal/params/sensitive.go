package params

import (
	"errors"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/santhosh-tekuri/jsonschema/v6/kind"
	"golang.org/x/text/message"
)

// Masked is what a sensitive param's value is replaced with.
const Masked = "***"

// hiddenKind is the error kind that stands for every validation error of a
// sensitive param: it says the value does not match and nothing else.
type hiddenKind struct{}

func (hiddenKind) KeywordPath() []string { return nil }

func (hiddenKind) LocalizedString(*message.Printer) string {
	return "does not match the schema (value hidden)"
}

// nameKind stands for an error of a property name (propertyNames): the
// library checks the name on its own, and its message quotes the name.
type nameKind struct{}

func (nameKind) KeywordPath() []string { return nil }

func (nameKind) LocalizedString(*message.Printer) string {
	return "property name not allowed"
}

// hideSensitive returns a validation error in which every error at or
// below a sensitive location (paths) is one hiddenKind error at that
// location (the instance's own location, an array element by its index;
// for the whole document, the root), so that no message quotes its value
// (a pattern, enum, const or format error does). A property name error
// (propertyNames), which the library locates at the root and words with
// the name, is one nameKind error at the object it is about (as far as
// known), its causes dropped; one of a sensitive param's subschema is
// hidden as above. Errors that are not validation errors are returned as
// they are; err is not changed.
//
// doc is the instance validated; a location is matched in it failing
// closed, as RedactPaths matches (see sensitiveAt).
func hideSensitive(err error, paths Paths, doc any) error {
	var ve *jsonschema.ValidationError
	if !errors.As(err, &ve) {
		return err
	}
	return hideIn(ve, paths, doc, nil)
}

// hideIn is ve hidden (see hideSensitive); base is the instance location
// of its nearest ancestor.
func hideIn(ve *jsonschema.ValidationError, paths Paths, doc any, base []string) *jsonschema.ValidationError {
	hidden := func(loc []string) *jsonschema.ValidationError {
		return &jsonschema.ValidationError{SchemaURL: ve.SchemaURL, InstanceLocation: slices.Clone(loc), ErrorKind: hiddenKind{}}
	}
	if n := sensitiveAt(paths, ve.InstanceLocation, doc); n >= 0 {
		return hidden(ve.InstanceLocation[:n])
	}
	if _, ok := ve.ErrorKind.(*kind.PropertyNames); ok {
		loc := base
		if len(loc) == 0 {
			if p, ok := paramOfSchema(ve.SchemaURL); ok {
				loc = []string{p}
			}
		}
		if n := sensitiveAt(paths, loc, doc); n >= 0 {
			return hidden(loc[:n])
		}
		return &jsonschema.ValidationError{SchemaURL: ve.SchemaURL, InstanceLocation: slices.Clip(loc), ErrorKind: nameKind{}}
	}
	out := *ve
	out.Causes = make([]*jsonschema.ValidationError, len(ve.Causes))
	for i, c := range ve.Causes {
		out.Causes[i] = hideIn(c, paths, doc, ve.InstanceLocation)
	}
	return &out
}

// sensitiveAt is the length of the shortest prefix of the instance
// location loc that is at a location of paths, or -1 when there is none.
// It matches failing closed, as RedactPaths does, walking doc (the
// instance) along loc: in an object a token matches the member of its
// name and "*" every member, in an array every token matches every
// element, and a scalar where a path has tokens left is at that path. So a
// property literally named "*" marked sensitive hides the errors of all
// its siblings (it masks more, never less). Where doc does not hold loc, a
// token matches the same name or is "*".
func sensitiveAt(paths Paths, loc []string, doc any) int {
	n := -1
	for _, path := range paths {
		if m := matchAt(path, loc, doc); m >= 0 && (n < 0 || m < n) {
			n = m
		}
	}
	return n
}

// matchAt is the length of the prefix of loc at path in doc (see
// sensitiveAt), or -1.
func matchAt(path, loc []string, doc any) int {
	cur, held := doc, true
	for i, tok := range path {
		if i == len(loc) {
			switch cur.(type) {
			case map[string]any, []any:
				return -1
			}
			if held {
				return i
			}
			return -1
		}
		switch c := cur.(type) {
		case []any:
			k, err := strconv.Atoi(loc[i])
			held = err == nil && k >= 0 && k < len(c)
			cur = nil
			if held {
				cur = c[k]
			}
			continue
		case map[string]any:
			cur, held = c[loc[i]]
		default:
			cur, held = nil, false
		}
		if tok != loc[i] && tok != wildcard {
			return -1
		}
	}
	return len(path)
}

// paramOfSchema is the top-level param whose subschema holds the schema
// location u: the token after "#/properties/".
func paramOfSchema(u string) (string, bool) {
	_, frag, ok := strings.Cut(u, "#")
	if !ok {
		return "", false
	}
	if f, err := url.PathUnescape(frag); err == nil {
		frag = f
	}
	rest, ok := strings.CutPrefix(frag, "/properties/")
	if !ok {
		return "", false
	}
	tok, _, _ := strings.Cut(rest, "/")
	return strings.NewReplacer("~1", "/", "~0", "~").Replace(tok), true
}
