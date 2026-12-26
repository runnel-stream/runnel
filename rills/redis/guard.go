package main

import (
	"bytes"
	"errors"
	"net"
	"strconv"
	"sync/atomic"
	"syscall"
)

var (
	// errTooLarge is what a connection reports for an answer over the limit.
	errTooLarge = errors.New("the server's answer is too large")
	// errProtocol is what it reports for an answer the client must not see:
	// types it did not ask for can make it recurse or allocate without end.
	errProtocol = errors.New("the server's answer is not one a Redis server gives")
)

const (
	// maxHeader is what is kept of a line: a length has at most 20
	// characters, its type and the line's end.
	maxHeader = 24
	// maxNesting is how deep arrays may be in each other. The answer to
	// HELLO is the deepest, with 4.
	maxNesting = 8
	// elementBytes is the least an element of an array takes in the answers
	// that have large ones: "$0\r\n\r\n".
	elementBytes = 6
)

// guard bounds the answer to each request. The client makes room for a
// string or an array as soon as the server names its length, up to 512 MB
// for one string, so checking what the client returns would be too late.
type guard struct {
	left     atomic.Int64 // bytes the answer may still have
	elements atomic.Int64 // that its arrays may still announce, all together
	failed   atomic.Pointer[error]
}

func (g *guard) allow(limit int64) {
	g.left.Store(limit)
	g.elements.Store(min(limit, limitMaxValueBytes+answerExtra) / elementBytes)
	g.failed.Store(nil)
}

// err is why an answer was refused since allow; nil if none was.
func (g *guard) err() error {
	if p := g.failed.Load(); p != nil {
		return *p
	}
	return nil
}

// guardedConn reads the lengths in the server's answers (RESP, version 2)
// before the client does, and fails the connection at one that goes over the
// limit.
type guardedConn struct {
	net.Conn
	g      *guard
	header []byte  // the start of the current line; empty inside a string
	long   bool    // the line has more than header
	skip   int64   // bytes left of the current string and its line end
	open   []int64 // the arrays around it: how many elements each still lacks
	failed error
}

// plainConn is a guardedConn without TLS. The client can look whether the
// server has closed it, which it cannot with TLS.
type plainConn struct {
	*guardedConn
	syscall.Conn
}

func newGuardedConn(conn net.Conn, g *guard) net.Conn {
	c := &guardedConn{Conn: conn, g: g}
	if raw, ok := conn.(syscall.Conn); ok {
		return plainConn{c, raw}
	}
	return c
}

func (c *guardedConn) Read(p []byte) (int, error) {
	if c.failed != nil {
		return 0, c.failed
	}
	n, err := c.Conn.Read(p)
	if c.g.left.Add(-int64(n)) < 0 {
		c.failed = errTooLarge
	} else {
		c.failed = c.follow(p[:n])
	}
	if c.failed != nil {
		c.g.failed.Store(&c.failed)
		return 0, c.failed
	}
	return n, err
}

// follow goes on with b.
func (c *guardedConn) follow(b []byte) error {
	for len(b) > 0 {
		if c.skip > 0 {
			n := min(c.skip, int64(len(b)))
			c.skip -= n
			b = b[n:]
			continue
		}
		line, rest, whole := bytes.Cut(b, []byte{'\n'})
		keep := min(len(line), maxHeader-len(c.header))
		c.header = append(c.header, line[:keep]...)
		c.long = c.long || keep < len(line)
		if !whole {
			return nil
		}
		if err := c.line(int64(len(rest))); err != nil {
			return err
		}
		c.header, c.long, b = c.header[:0], false, rest
	}
	return nil
}

// line looks at a whole line, after which read bytes are there already.
func (c *guardedConn) line(read int64) error {
	if len(c.header) == 0 {
		return errProtocol
	}
	kind := c.header[0]
	switch kind {
	case '+', '-', ':':
		c.complete()
		return nil
	case '$', '*':
	default:
		return errProtocol
	}
	// What is not kept could change the number.
	n, err := strconv.ParseInt(string(bytes.TrimSuffix(c.header[1:], []byte{'\r'})), 10, 64)
	if c.long || err != nil || n < -1 {
		return errProtocol
	}
	if kind == '$' {
		if n > c.g.left.Load()+read {
			return errTooLarge
		}
		if n >= 0 {
			c.skip = n + 2
		}
		c.complete()
		return nil
	}
	if n <= 0 {
		c.complete()
		return nil
	}
	// The client makes room for all of them now.
	if n > c.g.elements.Load() {
		return errTooLarge
	}
	c.g.elements.Add(-n)
	if len(c.open) == maxNesting {
		return errProtocol
	}
	c.open = append(c.open, n)
	return nil
}

// complete counts a value in the array it is in, and an array that has all
// its elements in the one around it.
func (c *guardedConn) complete() {
	for i := len(c.open) - 1; i >= 0; i-- {
		if c.open[i]--; c.open[i] > 0 {
			return
		}
		c.open = c.open[:i]
	}
}
