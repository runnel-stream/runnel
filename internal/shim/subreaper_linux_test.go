package shim

import (
	"syscall"
	"testing"
)

// prSetChildSubreaper is PR_SET_CHILD_SUBREAPER of prctl(2).
const prSetChildSubreaper = 36

// becomeSubreaper makes the test process a child subreaper until the test
// ends: orphaned descendants are reparented to it, as they are to PID 1.
func becomeSubreaper(t *testing.T) bool {
	if _, _, e := syscall.RawSyscall(syscall.SYS_PRCTL, prSetChildSubreaper, 1, 0); e != 0 {
		t.Logf("prctl(PR_SET_CHILD_SUBREAPER): %v", e)
		return false
	}
	t.Cleanup(func() { _, _, _ = syscall.RawSyscall(syscall.SYS_PRCTL, prSetChildSubreaper, 0, 0) })
	return true
}
