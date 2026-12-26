// Command devnull is the devnull rill: a sink that reads its input and
// discards it.
package main

import (
	"fmt"
	"io"
	"os"
)

func main() {
	os.Exit(run(os.Stdin, os.Stdout, os.Stderr))
}

// run discards stdin; stdout is never written (any stdout would fail a node
// without outputs).
func run(stdin io.Reader, _ io.Writer, stderr io.Writer) int {
	n, err := io.Copy(io.Discard, stdin)
	if err != nil {
		fmt.Fprintf(stderr, "devnull: reading stdin: %v\n", err)
		return 1
	}
	fmt.Fprintf(stderr, "devnull: discarded %d bytes\n", n)
	return 0
}
