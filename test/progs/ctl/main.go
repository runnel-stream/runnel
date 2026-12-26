// Command ctl copies stdin to stdout line by line and follows a small script
// from its arguments, so tests can make a process route, checkpoint, sleep or
// exit at a chosen point:
//
//	ctl route=<first-byte-ranges:port,...> ckpt-every=<n lines>
//	    exit-after=<n lines>:<code> sleep-per-line=<duration> ignore-stdin
//	    discard metric=<name> log=<text> count-file=<path>
//
// route=a-h:eu,i-z:us claims each line for the port whose range holds its
// first byte. ckpt-every=N emits a checkpoint after every N lines with
// process-relative in/out line counts (out 0 with discard) and state {"lines": total}, where total
// continues from the state file the shim provides. ignore-stdin never reads
// stdin and waits to be killed. discard reads stdin but writes nothing to
// stdout, as a loader node without outputs does. metric=NAME emits the
// counter metric NAME with value 1 for every line; log=TEXT a log message
// TEXT. count-file=PATH appends
// one byte to PATH for every line handled; a SIGTERM then waits for the
// line being handled, flushes and exits 143, so that PATH counts exactly
// the lines whose output and control messages were written.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/shim"
)

type portRange struct {
	lo, hi byte
	port   string
}

type script struct {
	routes      []portRange
	ckptEvery   uint64
	exitAfter   uint64
	exitCode    int
	sleep       time.Duration
	ignoreStdin bool
	discard     bool
	metric      string
	log         string
	countFile   string
}

func main() {
	s, err := parse(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "ctl:", err)
		os.Exit(2)
	}
	if s.ignoreStdin {
		for {
			time.Sleep(time.Hour)
		}
	}
	if err := run(s); err != nil {
		fmt.Fprintln(os.Stderr, "ctl:", err)
		os.Exit(1)
	}
}

func parse(args []string) (script, error) {
	var s script
	for _, a := range args {
		key, val, _ := strings.Cut(a, "=")
		var err error
		switch key {
		case "route":
			for _, r := range strings.Split(val, ",") {
				rng, port, ok := strings.Cut(r, ":")
				lo, hi, ok2 := strings.Cut(rng, "-")
				if !ok || !ok2 || len(lo) != 1 || len(hi) != 1 || port == "" {
					return s, fmt.Errorf("bad route %q", r)
				}
				s.routes = append(s.routes, portRange{lo[0], hi[0], port})
			}
		case "ckpt-every":
			s.ckptEvery, err = strconv.ParseUint(val, 10, 64)
		case "exit-after":
			n, code, _ := strings.Cut(val, ":")
			if s.exitAfter, err = strconv.ParseUint(n, 10, 64); err == nil {
				s.exitCode, err = strconv.Atoi(code)
			}
		case "sleep-per-line":
			s.sleep, err = time.ParseDuration(val)
		case "ignore-stdin":
			s.ignoreStdin = true
		case "discard":
			s.discard = true
		case "metric":
			s.metric = val
		case "log":
			s.log = val
		case "count-file":
			s.countFile = val
		default:
			err = errors.New("unknown argument")
		}
		if err != nil {
			return s, fmt.Errorf("%s: %w", a, err)
		}
	}
	return s, nil
}

// stateLines returns the line total recorded in the state file, if any.
func stateLines() uint64 {
	data, err := os.ReadFile(os.Getenv(shim.EnvStateFile))
	if err != nil {
		return 0
	}
	var st struct {
		Lines uint64 `json:"lines"`
	}
	_ = json.Unmarshal(data, &st)
	return st.Lines
}

func run(s script) error {
	base := stateLines()
	in := bufio.NewReaderSize(os.Stdin, 64<<10)
	var stdout io.Writer = os.Stdout
	if s.discard {
		stdout = io.Discard
	}
	out := bufio.NewWriterSize(stdout, 64<<10)
	ctl := bufio.NewWriter(os.Stderr)
	flush := func() error {
		if err := out.Flush(); err != nil {
			return err
		}
		return ctl.Flush()
	}
	control := func(m map[string]any) error {
		m[names.ControlKey] = m["kind"]
		delete(m, "kind")
		b, err := json.Marshal(m)
		if err != nil {
			return err
		}
		_, err = ctl.Write(append(b, '\n'))
		return err
	}
	var metricLine []byte // written to stderr for every line
	for _, m := range []map[string]any{
		{names.ControlKey: "metric", "name": s.metric, "value": 1, "kind": "counter"},
		{names.ControlKey: "log", "msg": s.log, "level": "info"},
	} {
		if m["name"] == "" || m["msg"] == "" {
			continue
		}
		b, err := json.Marshal(m)
		if err != nil {
			return err
		}
		metricLine = append(metricLine, append(b, '\n')...)
	}
	var (
		mu    sync.Mutex // held while a line is handled
		count *os.File
	)
	if s.countFile != "" {
		f, err := os.OpenFile(s.countFile, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
		if err != nil {
			return err
		}
		count = f
		sigs := make(chan os.Signal, 1)
		signal.Notify(sigs, syscall.SIGTERM)
		go func() {
			<-sigs
			mu.Lock()
			_ = flush()
			os.Exit(128 + int(syscall.SIGTERM))
		}()
	}
	var n uint64
	for {
		line, err := in.ReadBytes('\n')
		mu.Lock()
		if len(line) > 0 {
			n++
			if len(s.routes) > 0 {
				port, ok := route(s.routes, line[0])
				if !ok {
					return fmt.Errorf("no route for line %d starting %q", n, line[0])
				}
				if err := control(map[string]any{"kind": "route", "port": port, "lines": 1}); err != nil {
					return err
				}
			}
			if _, err := out.Write(line); err != nil {
				return err
			}
			if metricLine != nil {
				if _, err := ctl.Write(metricLine); err != nil {
					return err
				}
			}
			if s.ckptEvery > 0 && n%s.ckptEvery == 0 {
				if err := out.Flush(); err != nil {
					return err
				}
				// A discarding ctl wrote no stdout: its checkpoint covers none
				// (out 0), or the shim would wait for stdout that never comes.
				outLines := n
				if s.discard {
					outLines = 0
				}
				if err := control(map[string]any{"kind": "checkpoint",
					"in": map[string]uint64{"lines": n}, "out": map[string]uint64{"lines": outLines},
					"state": map[string]uint64{"lines": base + n}}); err != nil {
					return err
				}
			}
			if s.exitAfter > 0 && n == s.exitAfter {
				if err := flush(); err != nil {
					return err
				}
				os.Exit(s.exitCode)
			}
			if count != nil {
				if err := flush(); err != nil {
					return err
				}
				if _, err := count.Write([]byte{'.'}); err != nil {
					return err
				}
			}
			if s.sleep > 0 {
				if err := flush(); err != nil {
					return err
				}
				mu.Unlock()
				time.Sleep(s.sleep)
				mu.Lock()
			}
		}
		mu.Unlock()
		if errors.Is(err, io.EOF) {
			return flush()
		}
		if err != nil {
			return err
		}
	}
}

func route(routes []portRange, b byte) (string, bool) {
	for _, r := range routes {
		if b >= r.lo && b <= r.hi {
			return r.port, true
		}
	}
	return "", false
}
