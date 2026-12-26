//go:build darwin || linux

package local

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

// lock keeps other processes from changing the local cluster until unlock:
// a cluster that is being created looks like one whose creation was cut
// short, which Down deletes when asked to. The system releases it when the process ends,
// however it ends.
func lock(dir string) (unlock func(), err error) {
	f, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errLocked
		}
		return nil, &os.PathError{Op: "lock", Path: f.Name(), Err: err}
	}
	return func() { f.Close() }, nil
}
