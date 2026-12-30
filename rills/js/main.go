// Command js is the js rill: a transform that runs a JavaScript function
// over its input, transform(row) for each row or process(lines) for each
// batch of lines. The code's global storage reads, writes and lists GCS and
// S3 objects (storage.go).
package main

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dop251/goja"

	"runnel.stream/runnel/rills/internal/jsvm"
	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Code string `json:"code"`
	// TimeoutMs bounds one call of the function, and the code's top level
	// once at start; 0 means jsvm.DefaultTimeout.
	TimeoutMs int `json:"timeoutMs"`
	// Region is that of the s3:// buckets; "" takes AWS_REGION or
	// AWS_DEFAULT_REGION.
	Region string `json:"region"`
	// MaxReadBytes is the largest object storage.read takes, MaxListItems
	// the longest listing of storage.list; absent: the defaults.
	MaxReadBytes *int64 `json:"maxReadBytes"`
	MaxListItems *int   `json:"maxListItems"`
}

const (
	defaultReadBytes = 16 << 20
	maxReadBytes     = 1 << 30
	defaultListItems = 10_000
	maxListItems     = 1_000_000
)

// limits are the most bytes storage.read and the most objects storage.list
// return.
func (c config) limits() (readBytes int64, listItems int, err error) {
	readBytes, listItems = defaultReadBytes, defaultListItems
	if c.MaxReadBytes != nil {
		readBytes = *c.MaxReadBytes
	}
	if c.MaxListItems != nil {
		listItems = *c.MaxListItems
	}
	if readBytes < 1 || readBytes > maxReadBytes {
		return 0, 0, fmt.Errorf("config: maxReadBytes is %d, want 1 to %d", readBytes, maxReadBytes)
	}
	if listItems < 1 || listItems > maxListItems {
		return 0, 0, fmt.Errorf("config: maxListItems is %d, want 1 to %d", listItems, maxListItems)
	}
	return readBytes, listItems, nil
}

// maxBatch is the most lines one process call is given.
const maxBatch = 1000

func main() {
	// The author of the Pipeline sets the env: GODEBUG could make the
	// program print the credential it sends.
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := transform(ctx, configPath, stdin, stdout); err != nil {
		fmt.Fprintf(stderr, "js: %v\n", err)
		return 1
	}
	return 0
}

// script is the loaded code: the function it defines and the helpers to
// move values in and out of the VM.
type script struct {
	ctx       context.Context // the node's
	vm        *jsvm.VM
	timeout   time.Duration
	fn        goja.Callable
	batch     bool // process(lines) rather than transform(row)
	parse     goja.Callable
	stringify goja.Callable
	guard     goja.Callable // calls inner; see guarded
	inner     func()
	replacer  goja.Value      // for stringify; see refusePromises
	rejected  []*goja.Promise // in this call, and not handled yet
	rest      time.Duration   // what this call has left of timeout
	out       *bufio.Writer
}

func transform(ctx context.Context, configPath string, stdin io.Reader, stdout io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	if strings.TrimSpace(cfg.Code) == "" {
		return errors.New("config: code is required")
	}
	timeout, err := jsvm.Timeout(cfg.TimeoutMs)
	if err != nil {
		return err
	}
	if _, _, err := cfg.limits(); err != nil {
		return err
	}
	prog, err := goja.Compile("code", cfg.Code, true)
	if err != nil {
		return fmt.Errorf("config: code: %v", err)
	}
	vm := jsvm.New(ctx)
	defer vm.Close()
	closeClients, err := installStorage(ctx, vm, cfg)
	if err != nil {
		return err
	}
	defer closeClients()
	s := &script{ctx: ctx, vm: vm, timeout: timeout, out: bufio.NewWriterSize(stdout, 64<<10)}
	vm.SetPromiseRejectionTracker(s.track)
	if err := s.refusePromises(); err != nil {
		return err
	}
	s.guard, _ = goja.AssertFunction(vm.ToValue(func(goja.FunctionCall) goja.Value {
		s.inner()
		return nil
	}))
	if err := vm.Bounded(timeout, func() error {
		if _, err := vm.RunProgram(prog); err != nil {
			return err
		}
		return s.unhandled()
	}); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("code: %v", err)
	}
	if err := s.bind(); err != nil {
		return err
	}
	var batch []string
	first := 1 // the line number of batch[0]
	n := 0     // lines read
	flushBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		lines := make([]any, len(batch))
		for i, l := range batch {
			lines[i] = l
		}
		err := s.call(fmt.Sprintf("process(lines %d to %d)", first, first+len(batch)-1), vm.ToValue(lines))
		batch, first = batch[:0], n+1
		return err
	}
	flush := func() error {
		if err := flushBatch(); err != nil {
			return err
		}
		if err := s.out.Flush(); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
		return nil
	}
	err = rill.Lines(ctx, stdin, flush, func(line []byte) error {
		n++
		text := string(line[:len(line)-1])
		if s.batch {
			batch = append(batch, text)
			if len(batch) == maxBatch {
				return flushBatch()
			}
			return nil
		}
		row, err := s.row(text)
		if err != nil {
			return fmt.Errorf("line %d: %v", n, err)
		}
		return s.call(fmt.Sprintf("transform(line %d)", n), row)
	})
	if ctx.Err() != nil {
		// Stopped: pass on what was written, drop the rest.
		_ = s.out.Flush()
		return nil
	}
	if err != nil {
		_ = s.out.Flush()
		return err
	}
	return flush()
}

// bind finds the function the code defines and the JSON helpers.
func (s *script) bind() error {
	t, isT := goja.AssertFunction(s.vm.Get("transform"))
	p, isP := goja.AssertFunction(s.vm.Get("process"))
	switch {
	case isT && isP:
		return errors.New("config: code defines both transform and process; define one")
	case isT:
		s.fn = t
	case isP:
		s.fn, s.batch = p, true
	default:
		for _, name := range []string{"transform", "process"} {
			if v := s.vm.Get(name); v != nil && !goja.IsUndefined(v) {
				return fmt.Errorf("config: code: %s is not a function", name)
			}
		}
		return errors.New("config: code must define function transform(row) or function process(lines)")
	}
	j := s.vm.Get("JSON").ToObject(s.vm.Runtime)
	s.parse, _ = goja.AssertFunction(j.Get("parse"))
	s.stringify, _ = goja.AssertFunction(j.Get("stringify"))
	return nil
}

// row is the line parsed as JSON, or the line as a string when it is not
// JSON.
func (s *script) row(text string) (goja.Value, error) {
	var v goja.Value
	err := s.vm.Bounded(s.timeout, func() error {
		var err error
		v, err = s.parse(goja.Undefined(), s.vm.ToValue(text))
		return err
	})
	if err != nil {
		var ex *goja.Exception
		if errors.As(err, &ex) {
			return s.vm.ToValue(text), nil // not JSON
		}
		return nil, err
	}
	return v, nil
}

// call calls the function with arg and writes what it returns. It writes
// only once the call has ended well: a failure, a timeout or a stop in it,
// one in a promise included, writes nothing. Then each row is made and
// written before the next, so that a large result is not held twice; one
// that cannot be made fails the call after the rows before it.
func (s *script) call(what string, arg goja.Value) error {
	s.rest = s.timeout
	var v goja.Value
	err := s.step(func() (err error) {
		// The jobs of the promises the code made run before this returns.
		if v, err = s.fn(goja.Undefined(), arg); err != nil {
			return err
		}
		if len(s.rejected) > 0 && s.returnsPromise(v) {
			return errPromise // tells more than its rejection
		}
		return nil
	})
	if err == nil {
		err = s.write(v)
	}
	if err != nil {
		return fmt.Errorf("%s: %v", what, err)
	}
	return nil
}

// step runs a part of a call in the time the call has left. The time the
// output takes between two steps is not the code's and does not count. The
// error is the node's context's when the node was stopped: the code may
// have run on without its results.
func (s *script) step(f func() error) error {
	s.rejected = nil
	start := time.Now()
	err := s.vm.BoundedRest(s.timeout, s.rest, func() error {
		if err := f(); err != nil {
			return err
		}
		return s.unhandled()
	})
	s.rest -= time.Since(start)
	if err == nil {
		err = s.ctx.Err()
	}
	return err
}

// track keeps the rejected promises nothing handles.
func (s *script) track(p *goja.Promise, op goja.PromiseRejectionOperation) {
	if op == goja.PromiseRejectionReject {
		s.rejected = append(s.rejected, p)
		return
	}
	s.rejected = slices.DeleteFunc(s.rejected, func(q *goja.Promise) bool { return q == p })
}

// unhandled is the failure of the first promise that was rejected and not
// handled: without it an error in one would vanish.
func (s *script) unhandled() error {
	if len(s.rejected) == 0 {
		return nil
	}
	reason := "undefined"
	if err := s.guarded(func() {
		if v := s.rejected[0].Result(); v != nil {
			reason = v.String()
		}
	}); err != nil {
		return err
	}
	return fmt.Errorf("unhandled rejection: %s", reason)
}

// guarded runs f, which reads values of the code and so may run its getters:
// what they throw, and an interrupt, is the error rather than a Go panic.
func (s *script) guarded(f func()) error {
	s.inner = f
	_, err := s.guard(goja.Undefined())
	return err
}

var errPromise = errors.New("returned a promise; the function must not be async")

// refusePromises makes JSON.stringify throw for a promise, which it would
// write as {}. The property cannot be removed or replaced. s.replacer finds
// what gets past it in a row: a promise that an object's toJSON returned.
func (s *script) refusePromises() error {
	refuse := func(goja.FunctionCall) goja.Value {
		panic(s.vm.NewTypeError("a promise in the result; the function must not be async"))
	}
	s.replacer = s.vm.ToValue(func(call goja.FunctionCall) goja.Value {
		v := call.Argument(1)
		if o, ok := v.(*goja.Object); ok && o.ExportType() == promiseType {
			return refuse(call)
		}
		return v
	})
	proto := s.vm.Get("Promise").ToObject(s.vm.Runtime).Get("prototype").ToObject(s.vm.Runtime)
	return proto.DefineDataProperty("toJSON", s.vm.ToValue(refuse), goja.FLAG_FALSE, goja.FLAG_FALSE, goja.FLAG_FALSE)
}

// returnsPromise says whether v is a promise or an array with one among its
// first items.
func (s *script) returnsPromise(v goja.Value) (found bool) {
	o, ok := v.(*goja.Object)
	if !ok {
		return false
	}
	err := s.guarded(func() {
		if found = isPromise(o); found || o.ClassName() != "Array" {
			return
		}
		for i := range min(o.Get("length").ToInteger(), maxBatch) {
			if item, ok := o.Get(strconv.FormatInt(i, 10)).(*goja.Object); ok && isPromise(item) {
				found = true
				return
			}
		}
	})
	return found && err == nil
}

// write writes a returned value: nothing for null or undefined, each item
// of an array as a row, a string as it is, anything else as JSON.
func (s *script) write(v goja.Value) error {
	o, ok := v.(*goja.Object)
	if !ok || o.ClassName() != "Array" {
		return s.writeRow(func() (goja.Value, error) { return v, nil })
	}
	var i, n int64
	if err := s.step(func() error {
		return s.guarded(func() { n = o.Get("length").ToInteger() })
	}); err != nil {
		return err
	}
	next := func() (item goja.Value, err error) {
		gerr := s.guarded(func() {
			// Holes are passed over here. There may be billions, and no code
			// runs that the end of the time would interrupt.
			for holes := 1; i < n && isNothing(item); holes++ {
				if holes%1024 == 0 {
					if err = s.vm.Interrupted(); err != nil {
						return
					}
				}
				item = o.Get(strconv.FormatInt(i, 10))
				i++
			}
		})
		return item, cmp.Or(gerr, err)
	}
	for i < n {
		if err := s.writeRow(next); err != nil {
			return err
		}
	}
	return nil
}

func isNothing(v goja.Value) bool {
	return v == nil || goja.IsUndefined(v) || goja.IsNull(v)
}

// writeRow writes the value get gives as a row, or nothing for no value.
func (s *script) writeRow(get func() (goja.Value, error)) error {
	var text string
	var ok bool
	if err := s.step(func() error {
		v, err := get()
		if err != nil || isNothing(v) {
			return err
		}
		text, err = s.text(v)
		ok = err == nil
		return err
	}); err != nil || !ok {
		return err
	}
	if _, err := s.out.WriteString(text); err != nil {
		return err
	}
	if !strings.HasSuffix(text, "\n") {
		return s.out.WriteByte('\n')
	}
	return nil
}

// text is a value as a row: a string as it is, anything else as JSON.
func (s *script) text(v goja.Value) (string, error) {
	switch v := v.(type) {
	case goja.String:
		return v.String(), nil
	case *goja.Symbol:
		return v.String(), nil
	case *goja.Object:
		promise := false
		if err := s.guarded(func() { promise = isPromise(v) }); err != nil {
			return "", err
		}
		if promise {
			return "", errPromise
		}
	}
	// Not Export, which would run the getters a second time.
	j, err := s.stringify(goja.Undefined(), v, s.replacer)
	if err != nil {
		return "", err
	}
	if goja.IsUndefined(j) {
		return "", fmt.Errorf("returned a value JSON cannot hold (%s)", v.ExportType())
	}
	return j.String(), nil
}

var promiseType = reflect.TypeFor[*goja.Promise]()

// isPromise says whether o is a promise, or an object await would take for
// one.
func isPromise(o *goja.Object) bool {
	if o.ExportType() == promiseType {
		return true
	}
	then := o.Get("then")
	if then == nil {
		return false
	}
	_, ok := goja.AssertFunction(then)
	return ok
}
