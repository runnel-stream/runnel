// Package batch stores the batches of a parallel node in the object store:
// the chain of cuts of the node's input, the parts each execution of a batch
// writes, the commit marker that decides which execution's output counts,
// failure records, and the release records that place a committed batch's
// output in a port's stream. It treats input and output as bytes.
//
// Keys are built from a Key's namespace, run UID and node and from port
// names as given: the caller must have validated them (the coordinator's
// SafeName for names, the pipeline's port-name rule for ports). This package
// adds only a last guard, checkPort, which rejects a port name that is empty,
// "." or "..", or contains "/", so that a port is always one path element
// and cannot reach outside its directory. Executions are rendered from
// integers alone (Execution.String).
package batch

import (
	"fmt"
	"path"
	"strconv"
	"strings"

	"runnel.stream/runnel/internal/stream"
)

// Key identifies one node of one run.
type Key struct{ Prefix, Namespace, RunUID, Node string }

// Range is the input byte range [Start, End) of one batch. Start identifies
// the batch.
type Range struct{ Start, End uint64 }

// Execution identifies one attempt at one batch by one pod: the pod's replica
// slot and attempt, which the coordinator authenticated, and a counter kept
// by that pod's shim.
type Execution struct {
	Slot, Attempt int
	Seq           uint64
}

const (
	offsetDigits = 20 // as in internal/stream: keys sort numerically
	partExt      = ".part"

	batchesDir  = "batches/"
	cutDir      = "cut/"
	outDir      = "out/"
	commitDir   = "commit/"
	failDir     = "fail/"
	releasedDir = "released/"
	trimDir     = "trim/"
)

// String renders e as "s<slot>-a<attempt>-<seq>", built from the integers
// alone. Negative numbers render with a minus sign and do not parse back.
func (e Execution) String() string {
	return "s" + strconv.Itoa(e.Slot) + "-a" + strconv.Itoa(e.Attempt) + "-" + strconv.FormatUint(e.Seq, 10)
}

func (e Execution) valid() bool { return e.Slot >= 0 && e.Attempt >= 0 }

func (e Execution) check() error {
	if !e.valid() {
		return fmt.Errorf("batch: invalid execution %s", e)
	}
	return nil
}

// MarshalText encodes e as its String form.
func (e Execution) MarshalText() ([]byte, error) {
	if err := e.check(); err != nil {
		return nil, err
	}
	return []byte(e.String()), nil
}

// UnmarshalText decodes the String form of an execution.
func (e *Execution) UnmarshalText(b []byte) error {
	got, ok := ParseExecution(string(b))
	if !ok {
		return fmt.Errorf("batch: malformed execution %q", b)
	}
	*e = got
	return nil
}

// ParseExecution parses the String form of an execution. Every number must
// be canonical decimal (no sign, no leading zero), so an execution has
// exactly one rendering.
func ParseExecution(s string) (Execution, bool) {
	rest, ok := strings.CutPrefix(s, "s")
	if !ok {
		return Execution{}, false
	}
	fields := strings.Split(rest, "-")
	if len(fields) != 3 {
		return Execution{}, false
	}
	attempt, ok := strings.CutPrefix(fields[1], "a")
	if !ok {
		return Execution{}, false
	}
	slot, ok1 := parseCanonical(fields[0], strconv.IntSize-1)
	att, ok2 := parseCanonical(attempt, strconv.IntSize-1)
	seq, ok3 := parseCanonical(fields[2], 64)
	if !ok1 || !ok2 || !ok3 {
		return Execution{}, false
	}
	return Execution{Slot: int(slot), Attempt: int(att), Seq: seq}, true
}

// parseCanonical parses a canonical unsigned decimal of at most bits bits.
func parseCanonical(s string, bits int) (uint64, bool) {
	if s == "" || (len(s) > 1 && s[0] == '0') || !allDigits(s) {
		return 0, false
	}
	v, err := strconv.ParseUint(s, 10, bits)
	return v, err == nil
}

func allDigits(s string) bool {
	for _, c := range []byte(s) {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func offset(v uint64) string { return fmt.Sprintf("%0*d", offsetDigits, v) }

// parseOffset parses a fixed-width offset as written by offset.
func parseOffset(s string) (uint64, bool) {
	if len(s) != offsetDigits || !allDigits(s) {
		return 0, false
	}
	v, err := strconv.ParseUint(s, 10, 64)
	return v, err == nil
}

// batchesPrefix is the directory holding every batch object of a node:
// <prefix>/<ns>/runs/<run>/nodes/<node>/batches/
func batchesPrefix(k Key) string {
	return stream.NodePrefix(k.Prefix, k.Namespace, k.RunUID, k.Node) + batchesDir
}

// cutKey is the key of the cut of the batch starting at start:
// …/batches/cut/<start>.
func cutKey(k Key, start uint64) string {
	return batchesPrefix(k) + cutDir + offset(start)
}

// trimKey is the key of the trim marker naming the batch at inStart as the
// first one kept: …/batches/trim/<inStart>. It sits beside cut/, never
// above another key.
func trimKey(k Key, inStart uint64) string {
	return batchesPrefix(k) + trimDir + offset(inStart)
}

// executionPrefix is the directory of every part of execution e of the batch
// at start: …/batches/out/<start>/<execution>/.
func executionPrefix(k Key, start uint64, e Execution) string {
	return batchesPrefix(k) + outDir + offset(start) + "/" + e.String() + "/"
}

// PartKey is the key of part seq of port's output of execution e of the batch
// at start: …/batches/out/<start>/<execution>/<port>/<seq>.part.
func PartKey(k Key, start uint64, e Execution, port string, seq int) string {
	return executionPrefix(k, start, e) + port + "/" + fmt.Sprintf("%0*d", offsetDigits, seq) + partExt
}

// commitKey is the key of the commit marker of the batch at start:
// …/batches/commit/<start>.
func commitKey(k Key, start uint64) string {
	return batchesPrefix(k) + commitDir + offset(start)
}

// failureKey is the key of the failure record of execution e of the batch at
// start: …/batches/fail/<start>/<execution>.
func failureKey(k Key, start uint64, e Execution) string {
	return batchesPrefix(k) + failDir + offset(start) + "/" + e.String()
}

// ReleasedPrefix is the directory of port's release records; one LIST of it
// yields the port stream's offset index.
func ReleasedPrefix(k Key, port string) string {
	return stream.PortPrefix(k.Prefix, stream.Key{Namespace: k.Namespace, RunUID: k.RunUID, Node: k.Node, Port: port}) + releasedDir
}

// releaseKey is the key of the release record placing the output of the
// batch at inStart at offset outStart of port's stream:
// …/ports/<port>/released/<outStart>.<inStart>.
func releaseKey(k Key, port string, outStart, inStart uint64) string {
	return ReleasedPrefix(k, port) + offset(outStart) + "." + offset(inStart)
}

// ParseReleaseKey extracts the output and input offsets from the last path
// element of a release record key. ok is false if key is not well formed.
func ParseReleaseKey(key string) (outStart, inStart uint64, ok bool) {
	out, in, found := strings.Cut(path.Base(key), ".")
	if !found {
		return 0, 0, false
	}
	outStart, ok1 := parseOffset(out)
	inStart, ok2 := parseOffset(in)
	if !ok1 || !ok2 {
		return 0, 0, false
	}
	return outStart, inStart, true
}
