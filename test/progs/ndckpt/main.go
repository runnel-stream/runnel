// Command ndckpt is a non-deterministic checkpointing transformer, for
// tests: for input line i it writes k random lines (k in 1..3)
//
//	<i> <attempt-id> <j>/<k>
//
// for j = 1..k, where attempt-id is unique to the process instance (pid and
// start time) and i counts input lines from 0 across restarts: it continues
// from the state file the shim provides. After every -every input lines it
// emits a checkpoint with process-relative in/out line counts and state
// {"line": <next i>}. With -ports it routes the k lines of each input line,
// together, to one of the named ports, chosen at random.
//
//	ndckpt -every N [-ports a,b,...]
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/shim"
)

func main() {
	every := flag.Uint64("every", 1000, "input lines between checkpoints; 0 never checkpoints")
	portList := flag.String("ports", "", "comma-separated output ports to route each input line's lines to at random")
	flag.Parse()
	var ports []string
	if *portList != "" {
		ports = strings.Split(*portList, ",")
	}
	if err := run(*every, ports); err != nil {
		fmt.Fprintln(os.Stderr, "ndckpt:", err)
		os.Exit(1)
	}
}

// stateLine returns the next input line index recorded in the state file,
// or 0 without one.
func stateLine() (uint64, error) {
	data, err := os.ReadFile(os.Getenv(shim.EnvStateFile))
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var st struct {
		Line uint64 `json:"line"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		return 0, fmt.Errorf("state file: %w", err)
	}
	return st.Line, nil
}

func run(every uint64, ports []string) error {
	base, err := stateLine()
	if err != nil {
		return err
	}
	started := time.Now()
	id := strconv.Itoa(os.Getpid()) + "-" + strconv.FormatInt(started.UnixNano(), 10)
	rng := rand.New(rand.NewPCG(uint64(started.UnixNano()), uint64(os.Getpid())))
	in := bufio.NewReaderSize(os.Stdin, 64<<10)
	out := bufio.NewWriterSize(os.Stdout, 64<<10)
	ctl := bufio.NewWriter(os.Stderr)
	var n, lines uint64 // input lines read and output lines written by this process
	var buf []byte
	for {
		line, err := in.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			// A line longer than the buffer: consume the rest of it.
			for errors.Is(err, bufio.ErrBufferFull) {
				_, err = in.ReadSlice('\n')
			}
		}
		if len(line) > 0 {
			i := base + n
			k := 1 + rng.IntN(3)
			if len(ports) > 0 {
				if err := route(ctl, ports[rng.IntN(len(ports))], k); err != nil {
					return err
				}
			}
			for j := 1; j <= k; j++ {
				buf = strconv.AppendUint(buf[:0], i, 10)
				buf = append(buf, ' ')
				buf = append(buf, id...)
				buf = append(buf, ' ')
				buf = strconv.AppendInt(buf, int64(j), 10)
				buf = append(buf, '/')
				buf = strconv.AppendInt(buf, int64(k), 10)
				buf = append(buf, '\n')
				if _, err := out.Write(buf); err != nil {
					return err
				}
			}
			n++
			lines += uint64(k)
			if every > 0 && n%every == 0 {
				if err := out.Flush(); err != nil {
					return err
				}
				if err := checkpoint(ctl, n, lines, base+n); err != nil {
					return err
				}
			}
		}
		if errors.Is(err, io.EOF) {
			if err := out.Flush(); err != nil {
				return err
			}
			return ctl.Flush()
		}
		if err != nil {
			return err
		}
	}
}

// route writes a control line claiming the next k stdout lines for port.
func route(ctl *bufio.Writer, port string, k int) error {
	b, err := json.Marshal(map[string]any{names.ControlKey: "route", "port": port, "lines": k})
	if err != nil {
		return err
	}
	_, err = ctl.Write(append(b, '\n'))
	return err
}

// checkpoint writes a checkpoint control line: in and out lines of this
// process, and the next input line index as state.
func checkpoint(ctl *bufio.Writer, in, out, next uint64) error {
	b, err := json.Marshal(map[string]any{
		names.ControlKey: "checkpoint",
		"in":             map[string]uint64{"lines": in},
		"out":            map[string]uint64{"lines": out},
		"state":          map[string]uint64{"line": next},
	})
	if err != nil {
		return err
	}
	if _, err := ctl.Write(append(b, '\n')); err != nil {
		return err
	}
	return ctl.Flush()
}
