// Command filter is the filter rill: a transform that keeps the rows for
// which a JavaScript expression is true and drops the others.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/dop251/goja"

	"runnel.stream/runnel/rills/internal/jsvm"
	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Where string `json:"where"`
	// TimeoutMs bounds the expression's time on one row; 0 means
	// jsvm.DefaultTimeout.
	TimeoutMs int `json:"timeoutMs"`
}

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := filterRows(ctx, configPath, stdin, stdout, stderr); err != nil {
		fmt.Fprintf(stderr, "filter: %v\n", err)
		return 1
	}
	return 0
}

func filterRows(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	if cfg.Where == "" {
		return errors.New("config: where is required: a JavaScript expression over row and line")
	}
	where, err := goja.Compile("where", "("+cfg.Where+"\n)", true)
	if err != nil {
		return fmt.Errorf("config: where %q: %v", cfg.Where, err)
	}
	timeout, err := jsvm.Timeout(cfg.TimeoutMs)
	if err != nil {
		return err
	}
	// Stopping the node interrupts an expression that is running.
	vm := jsvm.New(ctx)
	defer vm.Close()
	w := bufio.NewWriterSize(stdout, 64<<10)
	flush := func() error {
		if err := w.Flush(); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
		return nil
	}
	var read, kept, dropped int64
	err = rill.Lines(ctx, stdin, flush, func(line []byte) error {
		read++
		if err := setRow(vm.Runtime, line); err != nil {
			return fmt.Errorf("line %d: %v", read, err)
		}
		keep, err := isTrue(vm, where, timeout)
		if err != nil {
			return fmt.Errorf("line %d: where %q: %v", read, cfg.Where, err)
		}
		if !keep {
			dropped++
			return nil
		}
		kept++
		if _, err := w.Write(line); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
		return nil
	})
	if err != nil && ctx.Err() == nil {
		_ = w.Flush()
		return err
	}
	// Stopped (possibly while the expression ran): pass on what was kept.
	if err := flush(); err != nil {
		return err
	}
	fmt.Fprintf(stderr, "filter: read %d rows, kept %d, dropped %d\n", read, kept, dropped)
	return nil
}

// isTrue runs where on the row bound in vm. It may take timeout; past it
// the expression is interrupted and isTrue fails.
func isTrue(vm *jsvm.VM, where *goja.Program, timeout time.Duration) (bool, error) {
	var keep bool
	err := vm.Bounded(timeout, func() error {
		v, err := vm.RunProgram(where)
		if err != nil {
			return err
		}
		keep = v.ToBoolean()
		return nil
	})
	return keep, err
}

// setRow binds row (the line parsed as JSON, or the line as a string when it
// is not JSON) and line (the line as a string, without LF).
func setRow(vm *goja.Runtime, line []byte) error {
	text := string(line[:len(line)-1])
	var row any
	if err := json.Unmarshal(line, &row); err != nil {
		row = text
	}
	if err := vm.Set("row", row); err != nil {
		return err
	}
	return vm.Set("line", text)
}
