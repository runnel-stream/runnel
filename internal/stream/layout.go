// Package stream stores each output port of a pipeline node as an
// append-only byte stream made of immutable segment objects.
package stream

import (
	"fmt"
	"path"
	"strconv"
	"strings"
)

// Mode is how a node's output stream relates to its recovery.
type Mode string

const (
	ModeReplay     Mode = "replay"
	ModeCheckpoint Mode = "checkpoint"
	ModeAtomic     Mode = "atomic"
)

// Key identifies one port's stream.
type Key struct {
	Namespace, RunUID, Node, Port string
}

const (
	segmentExt    = ".seg"
	epochExt      = ".epoch"
	checkpointExt = ".json"
	epochDigits   = 10
	offsetDigits  = 20
	// attemptsDir holds a node's attempt records (AttemptKey); it lies
	// outside ports/ and batches/, which is what older readers look at.
	attemptsDir = "attempts/"
	// trimDir holds a stream's trim markers (TrimKey), beside its epoch
	// directories; it ends in neither segmentExt nor epochExt, so a reader
	// that predates trimming does not mistake a marker for a segment.
	trimDir = "trim"
	// successorDir holds a stream's successor keys (SuccessorKey), beside
	// its epoch directories and named like none of them; its keys end in
	// neither segmentExt nor epochExt, so no view, of this version or an
	// older one, mistakes one for a segment or a marker.
	successorDir = "next"
)

// NodePrefix is the directory holding every object of one node of a run:
// <prefix>/<ns>/runs/<run>/nodes/<node>/
func NodePrefix(prefix, ns, run, node string) string {
	return fmt.Sprintf("%s/%s/runs/%s/nodes/%s/", prefix, ns, run, node)
}

// PortPrefix is the directory holding every object of k's stream:
// <prefix>/<ns>/runs/<run>/nodes/<node>/ports/<port>/
func PortPrefix(prefix string, k Key) string {
	return NodePrefix(prefix, k.Namespace, k.RunUID, k.Node) + "ports/" + k.Port + "/"
}

// SegmentKey is the object key of the segment written by epoch starting at
// stream offset start. Zero padding makes keys sort numerically.
func SegmentKey(prefix string, k Key, epoch int, start uint64) string {
	return epochOffsetKey(prefix, k, epoch, start, segmentExt)
}

// EpochKey is the object key of the marker recording that epoch starts
// writing at stream offset start. Its presence truncates lower epochs at
// start even before epoch writes any segment.
func EpochKey(prefix string, k Key, epoch int, start uint64) string {
	return epochOffsetKey(prefix, k, epoch, start, epochExt)
}

func epochOffsetKey(prefix string, k Key, epoch int, start uint64, ext string) string {
	return PortPrefix(prefix, k) + fmt.Sprintf("%0*d/%0*d%s", epochDigits, epoch, offsetDigits, start, ext)
}

// SealedKey is the object key marking k's stream as complete.
func SealedKey(prefix string, k Key) string {
	return PortPrefix(prefix, k) + "sealed.json"
}

// TrimKey is the object key of the marker recording that k's stream
// begins at offset: <prefix>/<ns>/runs/<run>/nodes/<node>/ports/<port>/trim/<offset %020d>.
// Its body is a TrimMarker.
func TrimKey(prefix string, k Key, offset uint64) string {
	return PortPrefix(prefix, k) + fmt.Sprintf("%s/%0*d", trimDir, offsetDigits, offset)
}

// ParseTrimKey extracts the offset from a trim marker key (its last two
// path elements, trim/<offset %020d>). ok is false if key is not one.
func ParseTrimKey(key string) (offset uint64, ok bool) {
	name, dir := path.Base(key), path.Dir(key)
	if dir == "." || path.Base(dir) != trimDir || !allDigits(name, offsetDigits) {
		return 0, false
	}
	offset, err := strconv.ParseUint(name, 10, 64)
	return offset, err == nil
}

// SuccessorKey is the object key that says what came after epoch pred in
// k's stream (pred 0: before the first epoch):
// <prefix>/<ns>/runs/<run>/nodes/<node>/ports/<port>/next/<pred %010d>.
// Its body is a Successor.
func SuccessorKey(prefix string, k Key, pred int) string {
	return PortPrefix(prefix, k) + fmt.Sprintf("%s/%0*d", successorDir, epochDigits, pred)
}

// ParseSuccessorKey extracts the predecessor epoch from a successor key
// (its last two path elements, next/<pred %010d>). ok is false if key is
// not one.
func ParseSuccessorKey(key string) (pred int, ok bool) {
	name, dir := path.Base(key), path.Dir(key)
	if dir == "." || path.Base(dir) != successorDir || !allDigits(name, epochDigits) {
		return 0, false
	}
	pred, err := strconv.Atoi(name)
	return pred, err == nil
}

// CheckpointPrefix is the directory holding every checkpoint of a node:
// <prefix>/<ns>/runs/<run>/nodes/<node>/checkpoints/
func CheckpointPrefix(prefix, ns, run, node string) string {
	return NodePrefix(prefix, ns, run, node) + "checkpoints/"
}

// CheckpointKey is the object key of a node's checkpoint number seq:
// <prefix>/<ns>/runs/<run>/nodes/<node>/checkpoints/<%020d>.json
func CheckpointKey(prefix, ns, run, node string, seq uint64) string {
	return CheckpointPrefix(prefix, ns, run, node) + fmt.Sprintf("%0*d%s", offsetDigits, seq, checkpointExt)
}

// AttemptsPrefix is the directory holding a node's attempt records:
// <prefix>/<ns>/runs/<run>/nodes/<node>/attempts/
func AttemptsPrefix(prefix, ns, run, node string) string {
	return NodePrefix(prefix, ns, run, node) + attemptsDir
}

// AttemptKey is the object key recording that attempt of a node started:
// <prefix>/<ns>/runs/<run>/nodes/<node>/attempts/<attempt %010d>
func AttemptKey(prefix, ns, run, node string, attempt int) string {
	return AttemptsPrefix(prefix, ns, run, node) + fmt.Sprintf("%0*d", epochDigits, attempt)
}

// ParseSegmentKey extracts the epoch and start offset from the last two path
// elements of a segment key (<epoch %010d>/<start %020d>.seg). ok is false if
// key is not a well-formed segment key.
func ParseSegmentKey(key string) (epoch int, start uint64, ok bool) {
	return parseEpochOffsetKey(key, segmentExt)
}

// ParseEpochKey extracts the epoch and start offset from the last two path
// elements of an epoch-start marker key (<epoch %010d>/<start %020d>.epoch).
// ok is false if key is not a well-formed marker key.
func ParseEpochKey(key string) (epoch int, start uint64, ok bool) {
	return parseEpochOffsetKey(key, epochExt)
}

func parseEpochOffsetKey(key, ext string) (epoch int, start uint64, ok bool) {
	name, hasExt := strings.CutSuffix(path.Base(key), ext)
	dir := path.Dir(key)
	if !hasExt || dir == "." || !allDigits(name, offsetDigits) {
		return 0, 0, false
	}
	epochStr := path.Base(dir)
	if !allDigits(epochStr, epochDigits) {
		return 0, 0, false
	}
	start, err := strconv.ParseUint(name, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	e, err := strconv.Atoi(epochStr)
	if err != nil {
		return 0, 0, false
	}
	return e, start, true
}

func allDigits(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}
