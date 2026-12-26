// Command ticker is a checkpointing source, for tests: it writes one line
// per interval holding a sequence number and, after each, a checkpoint whose
// state is the next sequence number.
//
//	ticker -interval D -count N [-stamp] [-checkpoints=false] [-graceful]
//
// It starts from the sequence number in the state file the shim provides,
// or 0, and stops once it has written line N-1 (-count 0 never stops).
// -stamp appends the wall-clock time of the write in Unix nanoseconds to
// each line ("<seq> <nanos>"). -checkpoints=false writes no checkpoints, for
// a node in replay mode. -graceful exits 0 on SIGTERM or SIGINT, as a
// program with a graceful-shutdown handler does.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/shim"
)

// state is the checkpoint state.
type state struct {
	Next uint64 `json:"next"`
}

func main() {
	interval := flag.Duration("interval", time.Second, "time between lines")
	count := flag.Uint64("count", 0, "stop before this sequence number; 0 never stops")
	stamp := flag.Bool("stamp", false, "append the write time in Unix nanoseconds")
	checkpoints := flag.Bool("checkpoints", true, "emit a checkpoint after every line")
	graceful := flag.Bool("graceful", false, "exit 0 on SIGTERM or SIGINT")
	flag.Parse()
	if *graceful {
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
		go func() {
			<-stop
			os.Exit(0)
		}()
	}
	if err := run(*interval, *count, *stamp, *checkpoints); err != nil {
		fmt.Fprintln(os.Stderr, "ticker:", err)
		os.Exit(1)
	}
}

// resume returns the sequence number recorded in the state file, or 0.
func resume() (uint64, error) {
	data, err := os.ReadFile(os.Getenv(shim.EnvStateFile))
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var st state
	if err := json.Unmarshal(data, &st); err != nil {
		return 0, fmt.Errorf("state file: %w", err)
	}
	return st.Next, nil
}

func run(interval time.Duration, count uint64, stamp, checkpoints bool) error {
	seq, err := resume()
	if err != nil {
		return err
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	// lines counts this process's lines: checkpoint counts are relative to
	// the process instance.
	var lines uint64
	for ; count == 0 || seq < count; seq++ {
		<-t.C
		line := fmt.Sprint(seq)
		if stamp {
			line += fmt.Sprintf(" %d", time.Now().UnixNano())
		}
		if _, err := fmt.Println(line); err != nil {
			return err
		}
		lines++
		if !checkpoints {
			continue
		}
		ck, err := json.Marshal(map[string]any{
			names.ControlKey: shim.KindCheckpoint,
			"out":            map[string]uint64{"lines": lines},
			"state":          state{Next: seq + 1},
		})
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(os.Stderr, "%s\n", ck); err != nil {
			return err
		}
	}
	return nil
}
