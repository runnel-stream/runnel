package jsvm

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dop251/goja"
)

func TestTimeout(t *testing.T) {
	if d, err := Timeout(0); err != nil || d != DefaultTimeout {
		t.Fatalf("Timeout(0) = %v, %v", d, err)
	}
	if d, err := Timeout(250); err != nil || d != 250*time.Millisecond {
		t.Fatalf("Timeout(250) = %v, %v", d, err)
	}
	for _, ms := range []int{-1, MaxTimeoutMs + 1} {
		if _, err := Timeout(ms); err == nil {
			t.Errorf("Timeout(%d): want an error", ms)
		}
	}
}

func TestBoundedTimesOutAndClears(t *testing.T) {
	vm := New(context.Background())
	defer vm.Close()
	prog := MustCompile(t, "(function(){while(true){}})()")
	err := vm.Bounded(30*time.Millisecond, func() error {
		_, err := vm.RunProgram(prog)
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "timed out after 30ms") {
		t.Fatalf("err %v", err)
	}
	// The interrupt does not leak into the next call.
	err = vm.Bounded(time.Second, func() error {
		_, err := vm.RunString("1+1")
		return err
	})
	if err != nil {
		t.Fatalf("next call: %v", err)
	}
}

func TestStopInterrupts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	vm := New(ctx)
	defer vm.Close()
	done := make(chan error, 1)
	go func() {
		done <- vm.Bounded(time.Minute, func() error {
			_, err := vm.RunString("while(true){}")
			return err
		})
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("want an interrupt error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stop did not interrupt")
	}
}

// A Go call waiting on the call's context ends when time is up, and the
// code cannot carry on in its catch or finally.
func TestCallContextEndsWithTheTimer(t *testing.T) {
	for _, src := range []string{
		`wait()`,
		`try { wait() } catch (e) { 'swallowed' }`,
		`(function () { try { wait() } finally { return 'swallowed' } })()`,
		`[1].map(function () { return wait() })`,
	} {
		vm := New(context.Background())
		vm.Set("wait", func() error { c := vm.CallContext(); <-c.Done(); return c.Err() })
		err := vm.Bounded(30*time.Millisecond, func() error {
			_, err := vm.RunString(src)
			return err
		})
		if err == nil || !strings.Contains(err.Error(), "timed out after 30ms") {
			t.Errorf("%s: err %v", src, err)
		}
		// The next call has a context of its own.
		err = vm.Bounded(time.Second, func() error { return vm.CallContext().Err() })
		if err != nil {
			t.Errorf("%s: next call: %v", src, err)
		}
		vm.Close()
	}
}

// A call that starts after the stop is interrupted too: the interrupt of
// the stop may have been cleared with the call before.
func TestBoundedAfterStop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	vm := New(ctx)
	defer vm.Close()
	cancel()
	for range 2 {
		var callErr error
		err := vm.Bounded(time.Minute, func() error {
			callErr = vm.CallContext().Err()
			_, err := vm.RunString("while(true){}")
			return err
		})
		if err == nil || !strings.Contains(err.Error(), "stopped") || callErr == nil {
			t.Fatalf("err %v, call context %v", err, callErr)
		}
	}
}

// A Go call that was cut off is a failure although the code carried on, as
// a promise's job does, and the error names it.
func TestCutNamesTheCall(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	vm := New(ctx)
	defer vm.Close()
	wait := func() error {
		<-vm.CallContext().Done()
		vm.Cut("first")
		vm.Cut("second")
		return nil
	}
	if err := vm.Bounded(30*time.Millisecond, wait); err == nil || err.Error() != "timed out after 30ms, in first" {
		t.Errorf("timeout: %v", err)
	}
	if err := vm.Bounded(time.Second, func() error { return nil }); err != nil {
		t.Errorf("next call: %v", err)
	}
	time.AfterFunc(30*time.Millisecond, cancel)
	if err := vm.Bounded(time.Minute, wait); err == nil || err.Error() != "stopped, in first" {
		t.Errorf("stop: %v", err)
	}
}

// A part of a call has the rest of its time: with none left, code does not
// run, and what runs no code does.
func TestBoundedRest(t *testing.T) {
	vm := New(context.Background())
	defer vm.Close()
	run := func(src string) func() error {
		return func() error { _, err := vm.RunString(src); return err }
	}
	for _, rest := range []time.Duration{30 * time.Millisecond, 0, -time.Second} {
		start := time.Now()
		err := vm.BoundedRest(time.Minute, rest, run("while(true){}"))
		if err == nil || !strings.Contains(err.Error(), "timed out after 1m0s") || time.Since(start) > 3*time.Second {
			t.Errorf("rest %v: %v after %v", rest, err, time.Since(start))
		}
	}
	if err := vm.BoundedRest(time.Minute, 0, func() error { return nil }); err != nil {
		t.Errorf("no code: %v", err)
	}
	err := vm.BoundedRest(time.Minute, 0, func() error { return vm.Interrupted() })
	if err == nil || err.Error() != "timed out after 1m0s" {
		t.Errorf("Interrupted: %v", err)
	}
	if err := vm.Bounded(time.Minute, func() error { return vm.Interrupted() }); err != nil {
		t.Errorf("Interrupted in time: %v", err)
	}
}

func MustCompile(t *testing.T, src string) *goja.Program {
	t.Helper()
	p, err := goja.Compile("test", src, true)
	if err != nil {
		t.Fatal(err)
	}
	return p
}
