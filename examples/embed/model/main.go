// Command model stands in for an embedding model in a parallel Runnel node
// that runs in worker mode. It shows how such a node is written with the Go
// SDK (runnel.stream/runnel/sdk): load once, then turn record after record into
// output, and let the SDK acknowledge each batch.
//
//	model [-load 5s] [-per-record 20ms] [-dim 64]
//	model -gen N [-text-bytes 512]
//
// In the first form it reads ndjson records {"id":…,"text":…} on stdin and
// writes {"id":…,"vector":[…]} on stdout: dim numbers derived from a hash
// of the text, so the same text always gets the same vector. It sleeps
// -load once before the first record (loading the model) and -per-record
// for each record (the model call), and sends one metric control message
// named model_calls per record. A malformed record is a failure of the
// process, not a record to skip.
//
// In the second form it writes N records with ids 0 to N-1 and a text of
// about -text-bytes bytes each, the same on every run, and exits: the
// example pipeline's source.
//
// It uses the standard library and the SDK only; no network, no real model.
package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"strings"
	"time"

	"runnel.stream/runnel/sdk"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// input is a record of the node's input. Pointers tell a missing member
// from an empty one; the id is passed through as it was written. A missing
// or null id, or a missing or null text, makes the record malformed.
type input struct {
	ID   json.RawMessage `json:"id"`
	Text *string         `json:"text"`
}

type output struct {
	ID     json.RawMessage `json:"id"`
	Vector []float32       `json:"vector"`
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("model", flag.ContinueOnError)
	fs.SetOutput(stderr)
	load := fs.Duration("load", 5*time.Second, "time to load the model, once")
	perRecord := fs.Duration("per-record", 20*time.Millisecond, "time of one model call")
	dim := fs.Int("dim", 64, "dimensions of a vector")
	gen := fs.Int("gen", -1, "write this many records and exit (the source)")
	textBytes := fs.Int("text-bytes", 512, "with -gen: the length of each text")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 || *dim < 1 {
		fmt.Fprintln(stderr, "usage: model [-load D] [-per-record D] [-dim N] | model -gen N [-text-bytes N]")
		return 2
	}
	if *gen >= 0 {
		if err := generate(stdout, *gen, *textBytes); err != nil {
			fmt.Fprintln(stderr, "model:", err)
			return 1
		}
		return 0
	}

	// Load the model once per process. In worker mode the process lives
	// for many batches, so this cost is paid once per pod, not per batch.
	// A real model is loaded here; a load that fails is charged to the
	// pod's first batch.
	time.Sleep(*load)

	// nil, nil, nil would mean stdin, stdout and stderr; they are passed in
	// so that the test can run the loop over pipes.
	w := sdk.NewWorker(stdin, stdout, stderr)
	var offset int64 // bytes of this process's input before the record
	for {
		// Next returns the next record. Before it would wait for more
		// input — the shim has sent the whole batch and waits — it flushes
		// what Write wrote and acknowledges every record so far: that
		// acknowledgement commits the batch. At stdin EOF, which means
		// the node is done, it returns false.
		rec, ok := w.Next()
		if !ok {
			break
		}
		var in input
		if err := json.Unmarshal(rec, &in); err != nil || len(in.ID) == 0 || string(in.ID) == "null" || in.Text == nil {
			if err == nil {
				err = fmt.Errorf(`need members "id" and "text"`)
			}
			// The offset counts from the start of this process, which
			// has read many batches; the run's failure message names the
			// batch's offset in the node's input.
			fmt.Fprintf(stderr, "model: malformed record at byte %d of this process's input: %v\n", offset, err)
			return 1
		}
		offset += int64(len(rec)) + 1

		time.Sleep(*perRecord) // the model call
		vec := embed(*in.Text, *dim)
		// Control messages go to stderr; the shim passes metric lines on
		// to the pod's log. The calls are counted per process: a batch
		// that runs again (after a pod was lost) calls the model again.
		if err := sdk.Metric(stderr, "model_calls", 1, "counter"); err != nil {
			// Not the Worker's error, so w.Err would not report it: fail
			// here, with nothing of this batch acknowledged.
			fmt.Fprintln(stderr, "model:", err)
			return 1
		}
		line, err := json.Marshal(output{ID: in.ID, Vector: vec})
		if err != nil {
			fmt.Fprintln(stderr, "model:", err)
			return 1
		}
		// Output goes through Write only, so that the acknowledgement
		// counts it.
		if _, err := w.Write(append(line, '\n')); err != nil {
			break
		}
	}
	if err := w.Err(); err != nil {
		fmt.Fprintln(stderr, "model:", err)
		return 1
	}
	return 0
}

// embed is the stand-in model: a unit vector of dim numbers drawn from a
// generator seeded with the SHA-256 of text. PCG is fully specified, so the
// vector is the same on every platform. The explicit float64 conversions
// keep the compiler from fusing a multiply and an add into one FMA, which
// arm64 does and amd64 does not, and which rounds differently.
func embed(text string, dim int) []float32 {
	h := sha256.Sum256([]byte(text))
	r := rand.New(rand.NewPCG(binary.LittleEndian.Uint64(h[0:8]), binary.LittleEndian.Uint64(h[8:16])))
	v := make([]float64, dim)
	var norm float64
	for i := range v {
		v[i] = float64(r.Float64()*2) - 1
		norm += float64(v[i] * v[i])
	}
	norm = math.Sqrt(norm)
	out := make([]float32, dim)
	for i := range v {
		out[i] = float32(v[i] / norm)
	}
	return out
}

var words = strings.Fields(`alpha bravo charlie delta echo foxtrot golf hotel india
	juliet kilo lima mike november oscar papa quebec romeo sierra tango uniform
	victor whiskey xray yankee zulu river stone cloud ember forest harbour
	lantern meadow orchard pebble quartz saddle thistle valley willow`)

// generate writes n records {"id":i,"text":…}, each text about textBytes
// long, made of words drawn from a generator seeded with i.
func generate(w io.Writer, n, textBytes int) error {
	bw := bufio.NewWriter(w)
	for i := range n {
		r := rand.New(rand.NewPCG(uint64(i), 0x6d666c6f77))
		var text strings.Builder
		for text.Len() < textBytes {
			if text.Len() > 0 {
				text.WriteByte(' ')
			}
			text.WriteString(words[r.IntN(len(words))])
		}
		if _, err := fmt.Fprintf(bw, "{\"id\":%d,\"text\":%q}\n", i, text.String()); err != nil {
			return err
		}
	}
	return bw.Flush()
}
