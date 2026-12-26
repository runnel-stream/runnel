// Command router is the router rill: a transform that sends each input row
// to the first route whose JavaScript filter is true for it, else to the
// default port, else drops it.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/dop251/goja"

	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/rills/internal/jsvm"
	"runnel.stream/runnel/rills/internal/rill"
)

type route struct {
	Port   string `json:"port"`
	Filter string `json:"filter"`
}

type config struct {
	Routes  []route `json:"routes"`
	Default string  `json:"default"`
	// TimeoutMs bounds the filters' time on one row; 0 means
	// jsvm.DefaultTimeout.
	TimeoutMs int `json:"timeoutMs"`
}

// compiled is a route with its filter compiled.
type compiled struct {
	route
	prog *goja.Program
}

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := routeRows(ctx, configPath, stdin, stdout, stderr); err != nil {
		fmt.Fprintf(stderr, "router: %v\n", err)
		return 1
	}
	return 0
}

func routeRows(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	routes, err := compile(cfg)
	if err != nil {
		return err
	}
	timeout, err := jsvm.Timeout(cfg.TimeoutMs)
	if err != nil {
		return err
	}
	// Stopping the node interrupts a filter that is running.
	vm := jsvm.New(ctx)
	defer vm.Close()
	r := rill.NewRouter(stdout, stderr)
	var dropped int64
	err = rill.Lines(ctx, stdin, r.Flush, func(line []byte) error {
		if err := setRow(vm.Runtime, line); err != nil {
			return err
		}
		port, err := pick(vm, routes, cfg.Default, timeout)
		if err != nil {
			return err
		}
		if port == "" {
			dropped++
			return nil
		}
		return r.Write(port, line)
	})
	if err != nil && ctx.Err() == nil {
		return err
	}
	// Stopped (possibly while a filter ran): pass on what was routed.
	if err := r.Flush(); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	if dropped > 0 {
		fmt.Fprintf(stderr, "router: dropped %d rows that matched no route (no default port)\n", dropped)
	}
	return nil
}

// pick returns the port of the first route whose filter is true for the
// row bound in vm, else def. The filters together may take timeout; past it
// they are interrupted and pick fails naming the route that was running.
func pick(vm *jsvm.VM, routes []compiled, def string, timeout time.Duration) (string, error) {
	port := def
	err := vm.Bounded(timeout, func() error {
		for i, rt := range routes {
			v, err := vm.RunProgram(rt.prog)
			if err != nil {
				return fmt.Errorf("routes[%d] (port %q): filter %q: %v", i, rt.Port, rt.Filter, err)
			}
			if v.ToBoolean() {
				port = rt.Port
				return nil
			}
		}
		return nil
	})
	return port, err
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

func compile(cfg config) ([]compiled, error) {
	if len(cfg.Routes) == 0 && cfg.Default == "" {
		return nil, errors.New("config: routes is empty and there is no default port")
	}
	if cfg.Default != "" && !pipeline.ValidPortName(cfg.Default) {
		return nil, fmt.Errorf("config: default: port %q is not a valid port name (%s)", cfg.Default, pipeline.PortNamePattern)
	}
	out := make([]compiled, len(cfg.Routes))
	for i, rt := range cfg.Routes {
		if !pipeline.ValidPortName(rt.Port) {
			return nil, fmt.Errorf("config: routes[%d]: port %q is not a valid port name (%s)", i, rt.Port, pipeline.PortNamePattern)
		}
		if rt.Filter == "" {
			return nil, fmt.Errorf("config: routes[%d] (port %q): filter is empty", i, rt.Port)
		}
		prog, err := goja.Compile(fmt.Sprintf("routes[%d]", i), "("+rt.Filter+"\n)", true)
		if err != nil {
			return nil, fmt.Errorf("config: routes[%d] (port %q): filter %q: %v", i, rt.Port, rt.Filter, err)
		}
		out[i] = compiled{route: rt, prog: prog}
	}
	return out, nil
}
