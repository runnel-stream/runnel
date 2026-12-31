package shim

import (
	"fmt"
	"os"
	"syscall"

	"runnel.stream/runnel/internal/wire"
)

// A stop signal (SIGTERM, SIGINT) received once the process has started
// means the attempt is being removed from outside: eviction, drain,
// preemption, deletion. Such an attempt never ends its streams, whatever
// its process does afterwards (R12): the signal is forwarded to the
// process's group, what the process writes until it exits is drained as
// for a failed process, and the end is reported as ERROR{exit} with
// ExitTerminated.

// onStop acts on a stop signal received while the process runs or after
// it exited. It returns the end to report at once, or nil to go on.
func (s *shim) onStop(sig os.Signal) *exitErr {
	switch {
	case s.held:
		// Nothing runs and nothing was written: the attempt ends quietly,
		// as stopped, and the next one waits anew.
		return &exitErr{code: ExitTerminated,
			err: fmt.Errorf("stopped by %s while waiting for the input to end; the process was not started", signalName(sig))}
	case s.failed != nil:
		// A second stop, or a stop while a failed process drains: report
		// now, before the pod's grace period runs out.
		s.logf("%s while draining; reporting without waiting further", signalName(sig))
		return s.failed
	case s.stopSig != nil:
		// A second stop while the process still runs: it is killed.
		s.logf("%s again while the process still runs; killing it", signalName(sig))
		return &exitErr{code: ExitTerminated,
			msg: &wire.ErrorMsg{Kind: wire.KindExit, ExitCode: 128 + int(syscall.SIGKILL),
				Message: fmt.Sprintf("stopped by %s; the process was still running after a second %s and was killed", signalName(s.stopSig), signalName(sig))},
			err: fmt.Errorf("stopped by %s; killing the process", signalName(sig))}
	}
	s.stopSig = sig
	if s.exited {
		// The process ended cleanly and its streams are being finished:
		// they are not ended now.
		s.startDrain(s.stopped("had exited before it: " + s.exitStatus))
		return nil
	}
	signalGroup(s.child, sig)
	return nil
}

// stopped is the end of an attempt told to stop whose process ended as
// status describes.
func (s *shim) stopped(status string) *exitErr {
	text := fmt.Sprintf("stopped by %s; process %s", signalName(s.stopSig), status)
	return &exitErr{code: ExitTerminated,
		msg: &wire.ErrorMsg{Kind: wire.KindExit, ExitCode: s.exitCode, Message: text},
		err: fmt.Errorf("%s", text)}
}

// processFailed is the end of a process that exited non-zero on its own.
// A code the shim reserves for its own verdicts becomes 1.
func processFailed(code int, status string) *exitErr {
	text := "process " + status
	if reservedExit(code) {
		text = fmt.Sprintf("%s; exit codes %d-%d are reserved for the shim, exiting 1", text, ExitNonDeterministic, ExitStartFailed)
		code = 1
	}
	return &exitErr{code: code,
		msg: &wire.ErrorMsg{Kind: wire.KindExit, ExitCode: code, Message: text},
		err: fmt.Errorf("%s", text)}
}

func signalName(sig os.Signal) string {
	switch sig {
	case syscall.SIGTERM:
		return "SIGTERM"
	case syscall.SIGINT:
		return "SIGINT"
	}
	return sig.String()
}
