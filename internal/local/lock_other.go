//go:build !darwin && !linux

package local

// lock does nothing here: two commands at once are not kept apart.
func lock(string) (unlock func(), err error) { return func() {}, nil }
