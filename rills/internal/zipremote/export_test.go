package zipremote

import (
	"testing"
	"time"
)

// SetStallTimeout sets the stall timeout for Archives opened until t ends.
func SetStallTimeout(t testing.TB, d time.Duration) {
	old := stallTimeout
	stallTimeout = d
	t.Cleanup(func() { stallTimeout = old })
}
