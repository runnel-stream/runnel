package batch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// MaxMessageBytes caps Failure.Message; a longer message is cut at a UTF-8
// boundary.
const MaxMessageBytes = 1 << 10

// Part is one part object of a port's output, in the order written: part i
// of a port has sequence number i.
type Part struct {
	Len    uint64 `json:"len"`
	CRC32C uint32 `json:"crc32c"`
}

// PortOutput is one port's output of one execution of a batch: its length,
// its CRC-32C and its parts. A port with no output has no parts and is
// PortOutput{}.
type PortOutput struct {
	Bytes  uint64 `json:"bytes"`
	CRC32C uint32 `json:"crc32c"`
	Parts  []Part `json:"parts,omitempty"`
}

// Commit is the body of a batch's commit marker: the execution that won and
// its output per port.
type Commit struct {
	Execution Execution             `json:"execution"`
	Ports     map[string]PortOutput `json:"ports,omitempty"`
}

// Failure is a counted failure of one execution of a batch.
type Failure struct {
	Execution Execution `json:"execution"`
	ExitCode  int       `json:"exitCode"`
	Message   string    `json:"message,omitempty"` // at most MaxMessageBytes
	// Pod: the record was written for the operator's report of the pod's
	// death (coord ReplicaFailed), not for a shim's BATCH_FAILED, a time
	// limit or a commit conflict.
	Pod bool `json:"pod,omitempty"`
}

// releaseRecord is the body of a release record: the winner's output of the
// batch on one port, and the CRC-32C of the port's whole released stream
// through the end of this record (the previous record's value for an empty
// output). It encodes deterministically: the same record is the same bytes.
type releaseRecord struct {
	Execution Execution `json:"execution"`
	PortOutput
	StreamCRC32C uint32 `json:"streamCRC32C"`
}

// ErrConflict is wrapped by an error reporting that an object exists with
// other content than the one being written: a part with other bytes, a
// commit by the same execution with other content, a release record with
// another body, a sealed.json with other values. Writing again cannot
// succeed.
var ErrConflict = errors.New("conflict")

// ErrCorrupt is wrapped by an error reporting that an object in the store
// cannot be decoded or contradicts itself. Reading again cannot succeed.
var ErrCorrupt = errors.New("corrupt")

// errOtherBody is wrapped by release when the record exists with another
// body; it wraps ErrConflict.
var errOtherBody = fmt.Errorf("exists with another body (%w)", ErrConflict)

// cutRecord is the body of a cut.
type cutRecord struct {
	End uint64 `json:"end"`
}

// Cut records batch r and returns the batch that exists at r.Start: r, or the
// one an earlier writer recorded. Only the first writer at a start wins;
// whether r.Start is where the chain ends is the caller's business.
func Cut(ctx context.Context, s objstore.Store, k Key, r Range) (Range, error) {
	if r.End <= r.Start {
		return Range{}, fmt.Errorf("batch: cut [%d, %d) is empty", r.Start, r.End)
	}
	key := cutKey(k, r.Start)
	existing, err := putOnce(ctx, s, key, cutRecord{End: r.End})
	if err != nil || existing == nil {
		return r, err
	}
	end, err := decodeCut(key, r.Start, existing)
	if err != nil {
		return Range{}, err
	}
	return Range{Start: r.Start, End: end}, nil
}

// PutPart writes part seq of port's output of execution e of the batch at
// start. Writing the same bytes again is success; other bytes are an error
// (compared by size and CRC-32C, without downloading the part).
// An empty part is an error: parts are numbered without gaps from 0 and
// empty ones are not written.
func PutPart(ctx context.Context, s objstore.Store, k Key, start uint64, e Execution, port string, seq int, data []byte) error {
	if err := e.check(); err != nil {
		return err
	}
	if err := checkPort(port); err != nil {
		return err
	}
	if seq < 0 {
		return fmt.Errorf("batch: part %d: negative sequence number", seq)
	}
	if len(data) == 0 {
		return fmt.Errorf("batch: part %d of %s: empty", seq, e)
	}
	key := PartKey(k, start, e, port, seq)
	switch err := s.PutIfAbsent(ctx, key, data, wire.CRC32C(data)); {
	case err == nil:
		return nil
	case !errors.Is(err, objstore.ErrExists):
		return fmt.Errorf("batch: write %s: %w", key, err)
	}
	size, crc, err := s.Head(ctx, key)
	if err != nil {
		return fmt.Errorf("batch: head %s: %w", key, err)
	}
	if size != int64(len(data)) || crc != wire.CRC32C(data) {
		return fmt.Errorf("batch: %s exists with other bytes: %w", key, ErrConflict)
	}
	return nil
}

// CommitBatch creates the marker; won is false when another execution's
// marker exists, which is returned. The same execution committing the same
// content again wins again; with other content it is an error.
func CommitBatch(ctx context.Context, s objstore.Store, k Key, start uint64, c Commit) (winner Commit, won bool, err error) {
	if err := c.Execution.check(); err != nil {
		return Commit{}, false, err
	}
	for port, o := range c.Ports {
		if err := checkPort(port); err != nil {
			return Commit{}, false, err
		}
		if err := o.check(); err != nil {
			return Commit{}, false, fmt.Errorf("batch: commit of %s, port %s: %w", c.Execution, port, err)
		}
	}
	key := commitKey(k, start)
	data, err := encode(c)
	if err != nil {
		return Commit{}, false, err
	}
	existing, err := putOnce(ctx, s, key, c)
	if err != nil {
		return Commit{}, false, err
	}
	if existing == nil {
		return c, true, nil
	}
	var w Commit
	if err := decode(key, existing, &w); err != nil {
		return Commit{}, false, err
	}
	if w.Execution != c.Execution {
		return w, false, nil
	}
	if !bytes.Equal(existing, data) {
		return Commit{}, false, fmt.Errorf("batch: %s: %s committed other content: %w", key, c.Execution, ErrConflict)
	}
	return w, true, nil
}

// LoadCommit returns the commit marker of the batch at start; nil: none.
func LoadCommit(ctx context.Context, s objstore.Store, k Key, start uint64) (*Commit, error) {
	var c Commit
	if ok, err := load(ctx, s, commitKey(k, start), &c); !ok {
		return nil, err
	}
	return &c, nil
}

// RecordFailure records a counted failure of execution f.Execution of the
// batch at start. It is repeatable: a failure counts once per execution, and
// when one is already recorded (the same, or another report of the same
// execution) the first record stands.
func RecordFailure(ctx context.Context, s objstore.Store, k Key, start uint64, f Failure) error {
	if err := f.Execution.check(); err != nil {
		return err
	}
	f.Message = truncate(f.Message, MaxMessageBytes)
	data, err := encode(f)
	if err != nil {
		return err
	}
	key := failureKey(k, start, f.Execution)
	if err := s.PutIfAbsent(ctx, key, data, wire.CRC32C(data)); err != nil && !errors.Is(err, objstore.ErrExists) {
		return fmt.Errorf("batch: write %s: %w", key, err)
	}
	return nil
}

// LoadFailure returns the failure record of execution e of the batch at
// start; nil: none.
func LoadFailure(ctx context.Context, s objstore.Store, k Key, start uint64, e Execution) (*Failure, error) {
	if err := e.check(); err != nil {
		return nil, err
	}
	var f Failure
	if ok, err := load(ctx, s, failureKey(k, start, e), &f); !ok {
		return nil, err
	}
	return &f, nil
}

// release writes the release record of one port: the winner's parts at
// outStart of the port's stream, with streamCRC, the running CRC-32C of
// the stream through them. Repeatable: the same record again is success;
// another body at the same key is an error wrapping errOtherBody.
// Output.Release is the way to call it.
func release(ctx context.Context, s objstore.Store, k Key, port string, outStart, inStart uint64, streamCRC uint32, e Execution, o PortOutput) error {
	if err := e.check(); err != nil {
		return err
	}
	if err := checkPort(port); err != nil {
		return err
	}
	if err := o.check(); err != nil {
		return fmt.Errorf("batch: release of %s, port %s: %w", e, port, err)
	}
	r := releaseRecord{Execution: e, PortOutput: o, StreamCRC32C: streamCRC}
	data, err := encode(r)
	if err != nil {
		return err
	}
	key := releaseKey(k, port, outStart, inStart)
	existing, err := putOnce(ctx, s, key, r)
	if err != nil || existing == nil {
		return err
	}
	if !bytes.Equal(existing, data) {
		return fmt.Errorf("batch: %s %w", key, errOtherBody)
	}
	return nil
}

// DeleteExecution deletes every part of execution e of the batch at start.
// Its failure record, if any, is kept.
func DeleteExecution(ctx context.Context, s objstore.Store, k Key, start uint64, e Execution) error {
	objs, err := ExecutionObjects(ctx, s, k, start, e)
	if err != nil {
		return err
	}
	for _, o := range objs {
		if err := s.Delete(ctx, o.Key); err != nil {
			return fmt.Errorf("batch: delete %s: %w", o.Key, err)
		}
	}
	return nil
}

// ExecutionObjects lists the objects of execution e of the batch at start:
// its parts (its failure record lies elsewhere).
func ExecutionObjects(ctx context.Context, s objstore.Store, k Key, start uint64, e Execution) ([]objstore.ObjectInfo, error) {
	if err := e.check(); err != nil {
		return nil, err
	}
	dir := executionPrefix(k, start, e)
	objs, err := s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("batch: list %s: %w", dir, err)
	}
	return objs, nil
}

// check verifies that o's length and checksum are those of its parts and
// that no part is empty.
func (o PortOutput) check() error {
	var n uint64
	var crc uint32
	for i, p := range o.Parts {
		switch {
		case p.Len == 0:
			return fmt.Errorf("part %d is empty", i)
		case p.Len > math.MaxInt64 || n+p.Len < n:
			return fmt.Errorf("part %d of %d bytes overflows the output's length", i, p.Len)
		}
		n += p.Len
		crc = wire.CRC32CCombine(crc, p.CRC32C, int64(p.Len))
	}
	if n != o.Bytes || crc != o.CRC32C {
		return fmt.Errorf("output of %d bytes, crc32c %08x, does not match its parts (%d bytes, crc32c %08x)", o.Bytes, o.CRC32C, n, crc)
	}
	return nil
}

// checkPort rejects a port name that would not be one path element. Callers
// pass names already validated as port names; this guards the key layout.
func checkPort(port string) error {
	if port == "" || port == "." || port == ".." || strings.Contains(port, "/") {
		return fmt.Errorf("batch: invalid port name %q", port)
	}
	return nil
}

// truncate cuts s to at most n bytes at a UTF-8 boundary.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	i := n
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}

func encode(v any) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("batch: encode: %w", err)
	}
	return data, nil
}

func decode(key string, data []byte, v any) error {
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("batch: decode %s: %w (%w)", key, err, ErrCorrupt)
	}
	return nil
}

// putOnce creates key with the JSON encoding of v. When key already exists
// it returns the existing body instead; existing is nil when this call
// created the object.
func putOnce(ctx context.Context, s objstore.Store, key string, v any) (existing []byte, err error) {
	data, err := encode(v)
	if err != nil {
		return nil, err
	}
	switch err := s.PutIfAbsent(ctx, key, data, wire.CRC32C(data)); {
	case err == nil:
		return nil, nil
	case !errors.Is(err, objstore.ErrExists):
		return nil, fmt.Errorf("batch: write %s: %w", key, err)
	}
	existing, _, err = s.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("batch: read %s: %w", key, err)
	}
	return existing, nil
}

// load decodes the JSON object at key into v; ok is false (with a nil error)
// when key is absent.
func load(ctx context.Context, s objstore.Store, key string, v any) (ok bool, err error) {
	data, _, err := s.Get(ctx, key)
	if errors.Is(err, objstore.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("batch: read %s: %w", key, err)
	}
	if err := decode(key, data, v); err != nil {
		return false, err
	}
	return true, nil
}

func decodeCut(key string, start uint64, data []byte) (uint64, error) {
	var c cutRecord
	if err := decode(key, data, &c); err != nil {
		return 0, err
	}
	if c.End <= start {
		return 0, fmt.Errorf("batch: cut %s ends at %d, not after its start %d: %w", key, c.End, start, ErrCorrupt)
	}
	return c.End, nil
}
