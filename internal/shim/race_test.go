//go:build race

package shim

// raceEnabled: the race detector slows every step by a different factor, so
// timings are not compared.
const raceEnabled = true
