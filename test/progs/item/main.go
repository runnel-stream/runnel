// Command item stands in for the program of a queue's pipeline, for the
// kind tests of queues. It reads its node config (names.ConfigFile, which
// the pipeline fills from the item's params) and does what its mode says:
//
//	{"mode": "ok"}                  exit 0 at once
//	{"mode": "fail"}                print "no face found" on stderr, exit 1
//	{"mode": "sleep", "seconds": N} sleep N seconds, then exit 0
//
// "seconds" may be a number or a string of digits. SIGTERM or SIGINT ends
// it at once with exit 0 during a sleep, so that a cancelled run's pod goes
// promptly. A missing or malformed config, or an unknown mode, exits 2.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"runnel.stream/runnel/internal/names"
)

// failMessage is what a failing item prints, the kind tests' "node's
// message".
const failMessage = "no face found"

type config struct {
	Mode    string          `json:"mode"`
	Seconds json.RawMessage `json:"seconds"`
}

func main() {
	path := names.ConfigFile
	if len(os.Args) > 1 {
		path = os.Args[1]
	}
	data, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "item:", err)
		os.Exit(2)
	}
	var c config
	if err := json.Unmarshal(data, &c); err != nil {
		fmt.Fprintln(os.Stderr, "item: config:", err)
		os.Exit(2)
	}
	switch c.Mode {
	case "ok":
		fmt.Println("ok")
	case "fail":
		fmt.Fprintln(os.Stderr, failMessage)
		os.Exit(1)
	case "sleep":
		secs, err := seconds(c.Seconds)
		if err != nil {
			fmt.Fprintln(os.Stderr, "item: seconds:", err)
			os.Exit(2)
		}
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
		select {
		case <-time.After(time.Duration(secs) * time.Second):
			fmt.Println("slept", secs)
		case s := <-stop:
			fmt.Println("stopped by", s)
		}
	default:
		fmt.Fprintf(os.Stderr, "item: unknown mode %q\n", c.Mode)
		os.Exit(2)
	}
}

// seconds reads a count of seconds given as a number or a string of
// digits; absent or null is 0.
func seconds(raw json.RawMessage) (int64, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		raw = json.RawMessage(s)
	}
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s is not a number of seconds", raw)
	}
	return n, nil
}
