// Package jsvm runs the starter rills' JavaScript (goja) with a time
// budget per call and an interrupt when the node is stopped.
package jsvm

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/dop251/goja"
)

// DefaultTimeout is a call's budget when the config sets none.
const DefaultTimeout = time.Second

// MaxTimeoutMs bounds a configured budget (ten minutes).
const MaxTimeoutMs = 600_000

// Timeout turns a config's timeoutMs into a budget: 0 is DefaultTimeout,
// below 0 or above MaxTimeoutMs is an error.
func Timeout(ms int) (time.Duration, error) {
	switch {
	case ms == 0:
		return DefaultTimeout, nil
	case ms < 0 || ms > MaxTimeoutMs:
		return 0, fmt.Errorf("config: timeoutMs is %d, want 0 to %d", ms, MaxTimeoutMs)
	}
	return time.Duration(ms) * time.Millisecond, nil
}

// VM is a goja runtime interrupted when its context ends.
type VM struct {
	*goja.Runtime
	node context.Context // the node's: its end is a stop
	done chan struct{}

	// Of the Bounded call in progress. The context is made when it is
	// first asked for: most calls never do.
	mu     sync.Mutex
	call   context.Context
	cancel context.CancelFunc
	why    string // why the code was interrupted, "" if it was not
	what   string // the first Go call that was cut off
}

// New returns a VM whose running code is interrupted when ctx ends. Close
// releases it.
func New(ctx context.Context) *VM {
	v := &VM{Runtime: goja.New(), node: ctx, done: make(chan struct{})}
	go func() {
		select {
		case <-ctx.Done():
			v.cut("stopped")
		case <-v.done:
		}
	}()
	return v
}

// Close stops watching the context.
func (v *VM) Close() { close(v.done) }

// CallContext is the context of the Bounded call in progress, for Go
// functions the code calls. It ends when the call's time is up or the node
// is stopped, each time after the code was interrupted, and with the call.
// Call it only from within Bounded.
func (v *VM) CallContext() context.Context {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.call == nil {
		// Not a child of the node's context: a stop must interrupt first.
		v.call, v.cancel = context.WithCancel(context.WithoutCancel(v.node))
		if v.why != "" {
			v.cancel()
		}
	}
	return v.call
}

// Cut tells that the Go call named what did not finish because CallContext
// ended. Bounded then fails naming it, even if the code carries on, as it
// can in a promise's job. The first of several is named.
func (v *VM) Cut(what string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.what == "" {
		v.what = what
	}
}

// Interrupted is why the code of the Bounded call in progress was
// interrupted, nil if it was not: for loops in Go, which run no code that
// would notice.
func (v *VM) Interrupted() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.why == "" {
		return nil
	}
	return errors.New(v.why)
}

func timedOut(d time.Duration) string { return fmt.Sprintf("timed out after %v", d) }

// cut interrupts the code first and ends its Go call second: once the Go
// call returns, no further line of the code runs, in a catch or elsewhere.
func (v *VM) cut(why string) {
	v.Interrupt(why)
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.why == "" {
		v.why = why
	}
	if v.cancel != nil {
		v.cancel()
	}
}

// Bounded runs f, which runs code in v, interrupting that code after d
// with the message "timed out after d". The interrupt is cleared before
// Bounded returns, so it never reaches the next call; that clears a stop
// interrupt too, so callers must check their context after each call to
// tell a stop from an error. When f took the CallContext and fails after
// the time was up, the error is the timeout, whatever the Go call that was
// cut off made of it; when f told of that call with Cut, Bounded fails
// whatever f returns, with "timed out after d, in " and its name.
func (v *VM) Bounded(d time.Duration, f func() error) error { return v.BoundedRest(d, d, f) }

// BoundedRest is Bounded for a later part of a call that has rest left of
// its d. With nothing left any code f runs is interrupted at once; Go
// functions that run none, such as JSON.stringify of plain data, still
// finish.
func (v *VM) BoundedRest(d, rest time.Duration, f func() error) error {
	v.mu.Lock()
	v.call, v.cancel, v.why, v.what = nil, nil, "", ""
	v.mu.Unlock()
	if v.node.Err() != nil {
		v.cut("stopped") // the call before may have cleared the interrupt
	}
	fired := make(chan struct{})
	if rest <= 0 {
		v.cut(timedOut(d)) // not left to the timer, which f could outrun
	}
	t := time.AfterFunc(rest, func() {
		v.cut(timedOut(d))
		close(fired)
	})
	err := f()
	late := !t.Stop()
	if late {
		<-fired // the interrupt is set; clear it only after
	}
	v.mu.Lock()
	used, why, what := v.call != nil, v.why, v.what
	if used {
		v.cancel()
	}
	v.mu.Unlock()
	v.ClearInterrupt()
	if !used || why == "" {
		return err
	}
	if what != "" {
		return fmt.Errorf("%s, in %s", why, what)
	}
	// An uncaught error of the Go call that was cut off reaches here as
	// that error, not as the interrupt.
	var in *goja.InterruptedError
	if late && err != nil && !errors.As(err, &in) {
		return errors.New(why)
	}
	return err
}
