// Command worker is a worker-mode node for tests, built on the SDK:
//
//	worker -calls FILE [-load D] [-per-record D] [-fail-line X]
//	       [-ports P,Q,… [-unclaimed-line Y]] [-fail-before-ready N] [-no-ready]
//
// It sleeps -load once (loading a model), then announces that it is ready
// (the SDK's NewWorker does), then for each record sleeps
// -per-record, appends the record and an LF to FILE (the count of model
// calls) and writes the record upper-cased. On a record equal to X it exits
// 3 before writing anything for it. At stdin EOF it exits 0.
//
// With -ports, the n-th record (from 0) is claimed for port n mod the number
// of ports, with a route message by lines for even n and by bytes for odd
// n; the output of a record equal to Y is written but not claimed.
//
// With -fail-before-ready N it exits N after -load, before it is ready (a
// model that cannot be loaded). With -no-ready it talks the protocol by
// hand, as a program without the SDK does, and never says it is ready.
package main

import (
	"bufio"
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"runnel.stream/runnel/sdk"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	fs.SetOutput(stderr)
	load := fs.Duration("load", 0, "time to load the model, once")
	perRecord := fs.Duration("per-record", 0, "time per record")
	calls := fs.String("calls", "", "file to append every record to (required)")
	failLine := fs.String("fail-line", "", "exit 3 on this record")
	portList := fs.String("ports", "", "comma-separated output ports to claim records for, in turn")
	unclaimed := fs.String("unclaimed-line", "", "with -ports: do not claim the output of this record")
	failBeforeReady := fs.Int("fail-before-ready", 0, "exit with this code after -load, before announcing ready (0: never)")
	noReady := fs.Bool("no-ready", false, "talk the protocol without the SDK and never announce ready")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *calls == "" {
		fmt.Fprintln(stderr, "worker: -calls is required")
		return 2
	}
	failSet, unclaimedSet := false, false
	fs.Visit(func(f *flag.Flag) {
		failSet = failSet || f.Name == "fail-line"
		unclaimedSet = unclaimedSet || f.Name == "unclaimed-line"
	})
	var ports []string
	if *portList != "" {
		ports = strings.Split(*portList, ",")
	}
	f, err := os.OpenFile(*calls, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		fmt.Fprintln(stderr, "worker:", err)
		return 2
	}
	defer f.Close()
	time.Sleep(*load)
	if *failBeforeReady != 0 {
		fmt.Fprintln(stderr, "worker: the model cannot be loaded")
		return *failBeforeReady
	}
	var w records
	if *noReady {
		w = newHandWorker(stdin, stdout, stderr)
	} else {
		w = sdk.NewWorker(stdin, stdout, stderr)
	}
	for n := 0; ; n++ {
		rec, ok := w.Next()
		if !ok {
			break
		}
		if failSet && string(rec) == *failLine {
			fmt.Fprintln(stderr, "worker: failing on", *failLine)
			return 3
		}
		time.Sleep(*perRecord)
		if _, err := f.Write(append(bytes.Clone(rec), '\n')); err != nil {
			fmt.Fprintln(stderr, "worker:", err)
			return 2
		}
		out := append(bytes.ToUpper(rec), '\n')
		if len(ports) > 0 && !(unclaimedSet && string(rec) == *unclaimed) {
			c := sdk.Count{Lines: 1}
			if n%2 == 1 {
				c = sdk.Count{Bytes: uint64(len(out))}
			}
			if err := sdk.Route(stderr, ports[n%len(ports)], c); err != nil {
				fmt.Fprintln(stderr, "worker:", err)
				return 2
			}
		}
		if _, err := w.Write(out); err != nil {
			break
		}
	}
	if err := w.Err(); err != nil {
		fmt.Fprintln(stderr, "worker:", err)
		return 1
	}
	return 0
}

// records is what the worker needs of sdk.Worker.
type records interface {
	Next() ([]byte, bool)
	Write(p []byte) (int, error)
	Err() error
}

// handWorker is sdk.Worker without the ready message: it acknowledges the
// records read so far, with the output written so far, whenever no further
// record is buffered, and at EOF.
type handWorker struct {
	in             *bufio.Reader
	out            *bufio.Writer
	ctl            io.Writer
	lines, written uint64
	unacked, eof   bool
	err            error
}

func newHandWorker(in io.Reader, out, ctl io.Writer) *handWorker {
	return &handWorker{in: bufio.NewReader(in), out: bufio.NewWriter(out), ctl: ctl}
}

func (w *handWorker) Next() ([]byte, bool) {
	if w.eof || w.err != nil {
		w.ack()
		return nil, false
	}
	if buf, _ := w.in.Peek(w.in.Buffered()); bytes.IndexByte(buf, '\n') < 0 {
		w.ack()
	}
	rec, err := w.in.ReadBytes('\n')
	if err != nil {
		if !errors.Is(err, io.EOF) {
			w.err = err
			return nil, false
		}
		w.eof = true
		if len(rec) == 0 {
			w.ack()
			return nil, false
		}
	}
	w.lines++
	w.unacked = true
	return bytes.TrimSuffix(rec, []byte{'\n'}), true
}

func (w *handWorker) Write(p []byte) (int, error) {
	n, err := w.out.Write(p)
	w.written += uint64(n)
	if err != nil && w.err == nil {
		w.err = err
	}
	return n, err
}

func (w *handWorker) Err() error { return w.err }

func (w *handWorker) ack() {
	if !w.unacked || w.err != nil {
		return
	}
	if err := w.out.Flush(); err != nil {
		w.err = err
		return
	}
	if _, err := fmt.Fprintf(w.ctl, `{"runnel":"batch","in":{"lines":%d},"out":{"bytes":%d}}`+"\n", w.lines, w.written); err != nil {
		w.err = err
		return
	}
	w.unacked = false
}
