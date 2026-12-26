// Command stamp copies stdin to stdout line by line and appends to every
// line, before its LF, a tab and 8 random hex digits of its own, then a tab
// and 8 random hex digits drawn once per process; a last line without an LF
// is stamped all the same and stays without one. Its output is therefore
// different every time, for tests of a step that is not deterministic, and
// shows which lines one process wrote.
package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
)

func main() {
	if err := stamp(os.Stdin, os.Stdout, rand.Uint32, rand.Uint32()); err != nil {
		fmt.Fprintln(os.Stderr, "stamp:", err)
		os.Exit(1)
	}
}

// stamp copies r to w, stamping every line with a value from next and the
// process token proc.
func stamp(r io.Reader, w io.Writer, next func() uint32, proc uint32) error {
	br, bw := bufio.NewReaderSize(r, 64<<10), bufio.NewWriterSize(w, 64<<10)
	for {
		l, rerr := br.ReadBytes('\n')
		if len(l) > 0 {
			lf := l[len(l)-1] == '\n'
			if lf {
				l = l[:len(l)-1]
			}
			if _, err := fmt.Fprintf(bw, "%s\t%08x\t%08x", l, next(), proc); err != nil {
				return err
			}
			if lf {
				if err := bw.WriteByte('\n'); err != nil {
					return err
				}
			}
		}
		if errors.Is(rerr, io.EOF) {
			return bw.Flush()
		}
		if rerr != nil {
			return rerr
		}
	}
}
