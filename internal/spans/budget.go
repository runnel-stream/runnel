package spans

import (
	"errors"

	"google.golang.org/protobuf/encoding/protowire"
)

// The budget of one OTLP export request from the network, checked by
// Budget on the wire before the request is decoded: decoding allocates
// some hundred bytes for every span, key-value or list entry however
// short it is on the wire (two bytes for an empty one), so the body's
// size alone does not bound what decoding holds.
const (
	// MaxRequestSpans is the most spans of one request.
	MaxRequestSpans = 4096
	// MaxRequestElements is the most elements of one request in all:
	// resource spans, scope spans, spans, events, links, key-values
	// (attributes of resources, scopes, spans, events and links, and the
	// entries of key-value lists), array entries, and entity refs with
	// their keys.
	MaxRequestElements = 262_144
	// MaxValueDepth is the deepest an AnyValue may be nested: an
	// attribute's value is at depth 1, an entry of its array or key-value
	// list at 2.
	MaxValueDepth = 8
)

var (
	// ErrOverBudget is a request of more spans or elements than allowed,
	// or of values nested deeper than MaxValueDepth.
	ErrOverBudget = errors.New("spans: request over budget")
	// ErrMalformed is a request that is not valid protobuf wire data.
	ErrMalformed = errors.New("spans: malformed request")
)

// Field numbers of the OTLP messages walked, as in
// go.opentelemetry.io/proto/otlp v1.10.0 (TestBudgetMatchesDecoded
// guards them).
const (
	fieldRequestResourceSpans = 1 // ExportTraceServiceRequest.resource_spans

	fieldResourceSpansResource   = 1 // ResourceSpans.resource
	fieldResourceSpansScopeSpans = 2 // ResourceSpans.scope_spans

	fieldResourceAttributes = 1 // Resource.attributes
	fieldResourceEntityRefs = 3 // Resource.entity_refs

	fieldEntityRefIDKeys          = 3 // EntityRef.id_keys
	fieldEntityRefDescriptionKeys = 4 // EntityRef.description_keys

	fieldScopeSpansScope = 1 // ScopeSpans.scope
	fieldScopeSpansSpans = 2 // ScopeSpans.spans

	fieldScopeAttributes = 3 // InstrumentationScope.attributes

	fieldSpanAttributes = 9  // Span.attributes
	fieldSpanEvents     = 11 // Span.events
	fieldSpanLinks      = 13 // Span.links

	fieldEventAttributes = 3 // Span.Event.attributes
	fieldLinkAttributes  = 4 // Span.Link.attributes

	fieldKeyValueValue = 2 // KeyValue.value

	fieldAnyValueArray  = 5 // AnyValue.array_value
	fieldAnyValueKvlist = 6 // AnyValue.kvlist_value

	fieldArrayValues  = 1 // ArrayValue.values
	fieldKvlistValues = 1 // KeyValueList.values
)

// Budget walks b, the wire form of an ExportTraceServiceRequest, without
// decoding it and without allocating, and returns its spans; err is
// ErrOverBudget past maxSpans spans, past maxElements elements (see
// MaxRequestElements) or with AnyValues nested deeper than MaxValueDepth,
// and ErrMalformed for wire data that is not protobuf. With an error,
// spans is those seen before the walk stopped (the one past maxSpans
// included). A field of a counted message with a wire type other than
// its own is skipped, as proto.Unmarshal keeps it as an unknown field;
// Budget does not check what Unmarshal checks besides (UTF-8 of strings).
func Budget(b []byte, maxSpans, maxElements int) (spans int, err error) {
	w := walker{maxSpans: maxSpans, maxElements: maxElements}
	err = w.request(b)
	return w.spans, err
}

// walker counts the spans and elements of one request against its
// budget.
type walker struct {
	spans, elements       int
	maxSpans, maxElements int
}

// element counts one element.
func (w *walker) element() error {
	w.elements++
	if w.elements > w.maxElements {
		return ErrOverBudget
	}
	return nil
}

// fields calls fn with every length-delimited field of the message b, in
// order, and skips its other fields.
func fields(b []byte, fn func(num protowire.Number, v []byte) error) error {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return ErrMalformed
		}
		b = b[n:]
		if typ != protowire.BytesType {
			n = protowire.ConsumeFieldValue(num, typ, b)
			if n < 0 {
				return ErrMalformed
			}
			b = b[n:]
			continue
		}
		v, n := protowire.ConsumeBytes(b)
		if n < 0 {
			return ErrMalformed
		}
		b = b[n:]
		if err := fn(num, v); err != nil {
			return err
		}
	}
	return nil
}

func (w *walker) request(b []byte) error {
	return fields(b, func(num protowire.Number, v []byte) error {
		if num != fieldRequestResourceSpans {
			return nil
		}
		if err := w.element(); err != nil {
			return err
		}
		return w.resourceSpans(v)
	})
}

func (w *walker) resourceSpans(b []byte) error {
	return fields(b, func(num protowire.Number, v []byte) error {
		switch num {
		case fieldResourceSpansResource:
			return w.resource(v)
		case fieldResourceSpansScopeSpans:
			if err := w.element(); err != nil {
				return err
			}
			return w.scopeSpans(v)
		}
		return nil
	})
}

func (w *walker) resource(b []byte) error {
	return fields(b, func(num protowire.Number, v []byte) error {
		switch num {
		case fieldResourceAttributes:
			return w.keyValue(v, 1)
		case fieldResourceEntityRefs:
			if err := w.element(); err != nil {
				return err
			}
			return fields(v, func(num protowire.Number, _ []byte) error {
				if num == fieldEntityRefIDKeys || num == fieldEntityRefDescriptionKeys {
					return w.element()
				}
				return nil
			})
		}
		return nil
	})
}

func (w *walker) scopeSpans(b []byte) error {
	return fields(b, func(num protowire.Number, v []byte) error {
		switch num {
		case fieldScopeSpansScope:
			return fields(v, func(num protowire.Number, v []byte) error {
				if num == fieldScopeAttributes {
					return w.keyValue(v, 1)
				}
				return nil
			})
		case fieldScopeSpansSpans:
			w.spans++
			if w.spans > w.maxSpans {
				return ErrOverBudget
			}
			if err := w.element(); err != nil {
				return err
			}
			return w.span(v)
		}
		return nil
	})
}

func (w *walker) span(b []byte) error {
	return fields(b, func(num protowire.Number, v []byte) error {
		var attrs protowire.Number
		switch num {
		case fieldSpanAttributes:
			return w.keyValue(v, 1)
		case fieldSpanEvents:
			attrs = fieldEventAttributes
		case fieldSpanLinks:
			attrs = fieldLinkAttributes
		default:
			return nil
		}
		if err := w.element(); err != nil {
			return err
		}
		return fields(v, func(num protowire.Number, v []byte) error {
			if num == attrs {
				return w.keyValue(v, 1)
			}
			return nil
		})
	})
}

// keyValue counts the key-value b, whose value is at depth.
func (w *walker) keyValue(b []byte, depth int) error {
	if err := w.element(); err != nil {
		return err
	}
	return fields(b, func(num protowire.Number, v []byte) error {
		if num == fieldKeyValueValue {
			return w.anyValue(v, depth)
		}
		return nil
	})
}

// anyValue counts the entries of the AnyValue b at depth.
func (w *walker) anyValue(b []byte, depth int) error {
	if depth > MaxValueDepth {
		return ErrOverBudget
	}
	return fields(b, func(num protowire.Number, v []byte) error {
		switch num {
		case fieldAnyValueArray:
			return fields(v, func(num protowire.Number, v []byte) error {
				if num != fieldArrayValues {
					return nil
				}
				if err := w.element(); err != nil {
					return err
				}
				return w.anyValue(v, depth+1)
			})
		case fieldAnyValueKvlist:
			return fields(v, func(num protowire.Number, v []byte) error {
				if num == fieldKvlistValues {
					return w.keyValue(v, depth+1)
				}
				return nil
			})
		}
		return nil
	})
}
