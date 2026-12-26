//go:build !linux

package shim

import "testing"

// becomeSubreaper reports that this platform has no child subreaper.
func becomeSubreaper(*testing.T) bool { return false }
