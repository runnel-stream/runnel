package main

import (
	"bytes"
	"errors"

	"github.com/parquet-go/parquet-go/format"
)

// maxRowBytes bounds one row of the output, which is held in memory. A
// variable for the tests.
var maxRowBytes = 256 << 20

var errDisagree = errors.New("its columns do not agree on the shape of the row: the file is damaged")

// row puts rows together from the columns: each column stands at its next
// entry, whose levels say how much of the path to a value is there
// (definition) and which list goes on (repetition).
type row struct{ buf []byte }

// write appends the row the columns of root stand at, and leaves them at
// the next one.
func (r *row) write(root *node) error {
	for _, l := range root.leaves {
		if l.col.end || l.col.rep != 0 {
			return errDisagree
		}
	}
	return r.object(root)
}

// field writes a child of a group: a list, when it repeats.
func (r *row) field(n *node) error {
	if n.repetition == format.Repeated {
		return r.repeated(n, '[', ']', func() error { return r.content(n) })
	}
	return r.value(n)
}

// value writes a node that does not repeat, or null.
func (r *row) value(n *node) error {
	if n.repetition == format.Optional && n.leaves[0].col.def < n.maxDef {
		r.buf = append(r.buf, "null"...)
		return absent(n)
	}
	return r.content(n)
}

// absent goes past the entry that says that n is not there. All columns
// under n must say so.
func absent(n *node) error {
	for _, l := range n.leaves {
		if l.col.end || l.col.def != n.maxDef-1 {
			return errDisagree
		}
		if err := l.col.advance(); err != nil {
			return err
		}
	}
	return nil
}

func (r *row) content(n *node) error {
	switch n.kind {
	case kindGroup:
		return r.object(n)
	case kindList:
		elem := n.children[0]
		return r.repeated(elem, '[', ']', func() error {
			if elem.wrapped {
				return r.field(elem.children[0])
			}
			return r.content(elem)
		})
	case kindMap:
		entry := n.children[0]
		return r.repeated(entry, '{', '}', func() error { return r.entry(entry) })
	}
	c := &n.leaf.col
	if c.end || c.def != c.maxDef {
		return errDisagree
	}
	v, err := c.vals.next()
	if err != nil {
		return c.wrap(err)
	}
	if r.buf, err = n.leaf.write(r.buf, v); err != nil {
		return c.wrap(err)
	}
	if err := fits(r.buf, 0); err != nil { // a number, which is short
		return err
	}
	return c.advance()
}

func (r *row) object(n *node) error {
	r.buf = append(r.buf, '{')
	for i, c := range n.children {
		if i > 0 {
			r.buf = append(r.buf, ',')
		}
		if err := fits(r.buf, len(c.key)); err != nil {
			return err
		}
		r.buf = append(r.buf, c.key...)
		if err := r.field(c); err != nil {
			return err
		}
	}
	r.buf = append(r.buf, '}')
	return nil
}

// entry writes a map's key and value. JSON keys are strings: another key is
// the text of its JSON.
func (r *row) entry(n *node) error {
	at := len(r.buf)
	if err := r.field(n.children[0]); err != nil {
		return err
	}
	if r.buf[at] != '"' {
		key := bytes.Clone(r.buf[at:])
		var err error
		if r.buf, err = appendQuoted(r.buf[:at], key); err != nil {
			return err
		}
	}
	r.buf = append(r.buf, ':')
	if len(n.children) == 1 {
		r.buf = append(r.buf, "null"...)
		return nil
	}
	return r.field(n.children[1])
}

// repeated writes the items of n with emit.
func (r *row) repeated(n *node, open, end byte, emit func() error) error {
	r.buf = append(r.buf, open)
	first := &n.leaves[0].col
	if first.def < n.maxDef {
		r.buf = append(r.buf, end)
		return absent(n)
	}
	for i := 0; ; i++ {
		if i > 0 {
			r.buf = append(r.buf, ',')
			if err := fits(r.buf, 0); err != nil {
				return err
			}
		}
		if err := emit(); err != nil {
			return err
		}
		more := first.rep == n.maxRep
		for _, l := range n.leaves {
			// Every column goes on, with an element, or none does.
			if l.col.rep > n.maxRep || (l.col.rep == n.maxRep) != more || more && l.col.def < n.maxDef {
				return errDisagree
			}
		}
		if !more {
			r.buf = append(r.buf, end)
			return nil
		}
	}
}
