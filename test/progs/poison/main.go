// Command poison copies stdin to stdout line by line and misbehaves on one
// chosen line, for tests of failing batches:
//
//	poison -line X [-hang] [-grow]
//
// -line is required (exit 2 without it).
// On reading a line equal to X (without its LF) it writes "poison: X" to
// stderr and exits 1; with -hang it sleeps for ever instead; with -grow it
// allocates memory without bound. Lines before X are copied to stdout (and
// flushed) first; X itself is not copied.
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// run is the command with args; it returns the exit code, except that
// -hang and -grow never return.
func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("poison", flag.ContinueOnError)
	fs.SetOutput(stderr)
	line := fs.String("line", "", "the poisonous line, without its LF (required)")
	hang := fs.Bool("hang", false, "sleep for ever on the line instead of exiting 1")
	grow := fs.Bool("grow", false, "allocate memory without bound on the line instead of exiting 1")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	set := false
	fs.Visit(func(f *flag.Flag) { set = set || f.Name == "line" })
	if !set {
		fmt.Fprintln(stderr, "poison: -line is required")
		fs.Usage()
		return 2
	}
	hit, err := copyUntil(stdin, stdout, *line)
	if err != nil {
		fmt.Fprintln(stderr, "poison:", err)
		return 2
	}
	if !hit {
		return 0
	}
	fmt.Fprintln(stderr, "poison:", *line)
	switch {
	case *hang:
		for {
			time.Sleep(time.Hour)
		}
	case *grow:
		var hoard [][]byte
		for {
			b := make([]byte, 16<<20)
			for i := range b {
				b[i] = byte(i)
			}
			hoard = append(hoard, b)
		}
	}
	return 1
}

// copyUntil copies r to w line by line until a line equal to poison (without
// its LF), which it reports with hit. Everything copied is flushed first.
func copyUntil(r io.Reader, w io.Writer, poison string) (hit bool, err error) {
	br, bw := bufio.NewReader(r), bufio.NewWriter(w)
	for {
		l, rerr := br.ReadBytes('\n')
		if len(l) > 0 {
			body := l
			if body[len(body)-1] == '\n' {
				body = body[:len(body)-1]
			}
			if string(body) == poison {
				return true, bw.Flush()
			}
			if _, err := bw.Write(l); err != nil {
				return false, err
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return false, bw.Flush()
			}
			return false, rerr
		}
	}
}
