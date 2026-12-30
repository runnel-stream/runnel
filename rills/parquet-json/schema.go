package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"

	"runnel.stream/runnel/rills/internal/rill"
)

const (
	// maxSchemaDepth is how deep columns may nest.
	maxSchemaDepth = 64
	// maxNodes bounds the columns and groups of a schema.
	maxNodes = 100_000
	// maxNameBytes bounds the name of a column or a group.
	maxNameBytes = 4096
	// maxShown is how many bytes of a name or a path an error shows.
	maxShown = 200
	// maxNamed is how many columns an error lists.
	maxNamed = 50
)

type kind int

const (
	kindLeaf  kind = iota
	kindGroup      // an object
	kindList       // a group whose repeated child holds the items
	kindMap        // a group whose repeated child holds keys and values
)

// node is a column or a group of columns.
type node struct {
	name           string
	parent         *node  // nil: the root
	key            []byte // `"name":`
	kind           kind
	repetition     format.FieldRepetitionType
	maxRep, maxDef int
	children       []*node
	leaves         []*leaf // under it
	leaf           *leaf   // its own, when kindLeaf
	// wrapped: this repeated group only wraps a list's element, its child.
	wrapped bool
}

// leaf is a column that holds values.
type leaf struct {
	node           *node
	chunk          int // its place in a row group
	typ            format.Type
	width          int
	maxRep, maxDef int
	write          func(dst, value []byte) ([]byte, error)
	col            column
}

// path is the column's name with those of the groups it is in, for an error.
// It is put together only there: a schema may hold long names many times
// over.
func (l *leaf) path() string {
	var names []string
	for n := l.node; n.parent != nil; n = n.parent {
		names = append(names, n.name)
	}
	slices.Reverse(names)
	return shown(strings.Join(names, "."))
}

// shown is a name for an error, cut when it is long.
func shown(name string) string {
	if len(name) <= maxShown {
		return name
	}
	cut := maxShown
	for cut > 0 && !utf8.RuneStart(name[cut]) {
		cut--
	}
	return name[:cut] + "..."
}

// buildSchema makes the tree of a file's schema, and counts its leaves.
func buildSchema(elems []element) (*node, int, error) {
	b := &builder{elems: elems}
	if elems[0].typ >= 0 {
		return nil, 0, errors.New("the footer is damaged: its schema does not start with a group")
	}
	elems[0].repetition = format.Required
	root, err := b.node(nil, 0)
	if err != nil {
		return nil, 0, err
	}
	if b.next != len(elems) {
		return nil, 0, errors.New("the footer is damaged: its schema holds columns outside of its root")
	}
	return root, b.leaves, nil
}

type builder struct {
	elems        []element
	next, leaves int
}

func (b *builder) node(parent *node, depth int) (*node, error) {
	if b.next >= len(b.elems) {
		return nil, errors.New("the footer is damaged: its schema ends too early")
	}
	if depth > maxSchemaDepth {
		return nil, fmt.Errorf("its columns nest deeper than %d levels", maxSchemaDepth)
	}
	e := b.elems[b.next]
	b.next++
	quoted, err := rill.Marshal(e.name)
	if err != nil {
		return nil, err
	}
	n := &node{name: e.name, parent: parent, key: append(quoted, ':'), kind: kindGroup, repetition: e.repetition}
	if parent != nil {
		n.maxRep, n.maxDef = parent.maxRep, parent.maxDef
	}
	switch e.repetition {
	case format.Optional:
		n.maxDef++
	case format.Repeated:
		n.maxDef++
		n.maxRep++
	}
	if e.typ >= 0 {
		if e.children > 0 {
			return nil, fmt.Errorf("the footer is damaged: column %q has both a type and columns", shown(e.name))
		}
		l := &leaf{node: n, chunk: b.leaves, typ: e.typ, width: width(e.typ, e.typeLength), maxRep: n.maxRep, maxDef: n.maxDef}
		b.leaves++
		if e.typ == format.FixedLenByteArray && (e.typeLength <= 0 || e.typeLength > maxPageBytes) {
			return nil, fmt.Errorf("column %q has values of %d bytes, which is not valid", shown(e.name), e.typeLength)
		}
		if l.write, err = renderer(e); err != nil {
			return nil, fmt.Errorf("column %q: %w", shown(e.name), err)
		}
		n.kind, n.leaf, n.leaves = kindLeaf, l, []*leaf{l}
		return n, nil
	}
	if e.children <= 0 {
		return nil, fmt.Errorf("the group %q has no columns, which is not supported", shown(e.name))
	}
	seen := map[string]bool{}
	for range e.children {
		c, err := b.node(n, depth+1)
		if err != nil {
			return nil, err
		}
		if seen[c.name] {
			return nil, fmt.Errorf("two columns of the same group are named %q", shown(c.name))
		}
		seen[c.name] = true
		n.children = append(n.children, c)
		n.leaves = append(n.leaves, c.leaves...)
	}
	n.setKind(e)
	return n, nil
}

// setKind tells lists and maps from other groups. A group that is marked as
// one but does not have its shape stays an object.
func (n *node) setKind(e element) {
	if len(n.children) != 1 || n.children[0].repetition != format.Repeated {
		return
	}
	rep := n.children[0]
	conv := deprecated.ConvertedType(e.converted)
	switch {
	case e.logical.id == logicalList || e.logical.id == 0 && conv == deprecated.List:
		n.kind = kindList
		// The names are those old writers gave a group that is the element
		// itself (Parquet's LogicalTypes.md, "Backward-compatibility rules").
		rep.wrapped = rep.kind == kindGroup && len(rep.children) == 1 &&
			rep.children[0].repetition != format.Repeated &&
			rep.name != "array" && rep.name != n.name+"_tuple"
	case e.logical.id == logicalMap || e.logical.id == 0 && (conv == deprecated.Map || conv == deprecated.MapKeyValue):
		if rep.kind != kindLeaf && len(rep.children) <= 2 && rep.children[0].repetition != format.Repeated {
			rep.kind = kindGroup
			n.kind = kindMap
		}
	}
}

// choose leaves only the named columns at the top of the schema.
func (n *node) choose(names []string) error {
	var kept []*node
	var leaves []*leaf
	for _, c := range n.children {
		if slices.Contains(names, c.name) {
			kept = append(kept, c)
			leaves = append(leaves, c.leaves...)
		}
	}
	for _, name := range names {
		if slices.ContainsFunc(kept, func(c *node) bool { return c.name == name }) {
			continue
		}
		var has []string
		for _, c := range n.children[:min(len(n.children), maxNamed)] {
			has = append(has, fmt.Sprintf("%q", shown(c.name)))
		}
		more := ""
		if d := len(n.children) - maxNamed; d > 0 {
			more = fmt.Sprintf(" and %d more", d)
		}
		return fmt.Errorf("columns: the file has no column %q; it has %s%s", name, strings.Join(has, ", "), more)
	}
	n.children, n.leaves = kept, leaves
	return nil
}
