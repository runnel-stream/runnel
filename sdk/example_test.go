package sdk_test

import (
	"bytes"
	"fmt"
	"os"
	"strings"

	"runnel.stream/runnel/sdk"
)

// A worker-mode node that upper-cases its records. It loads what it needs
// once, then creates the Worker, which announces that the node is ready,
// and handles batch after batch; Next acknowledges each batch when
// the input runs dry, and returns false at stdin EOF, when the node is done.
func ExampleWorker() {
	in := strings.NewReader("alpha\nbeta\n")     // os.Stdin in a real node
	w := sdk.NewWorker(in, os.Stdout, os.Stdout) // nil, nil, nil: stdin, stdout, stderr
	model := bytes.ToUpper                       // loaded once, used for every record
	for {
		rec, ok := w.Next()
		if !ok {
			break
		}
		if _, err := w.Write(append(model(rec), '\n')); err != nil {
			break
		}
	}
	if err := w.Err(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	// Output:
	// {"runnel":"ready"}
	// ALPHA
	// BETA
	// {"runnel":"batch","in":{"lines":2},"out":{"bytes":11}}
}
