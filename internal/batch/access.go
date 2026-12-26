package batch

import (
	"context"
	"fmt"
	"strings"

	"runnel.stream/runnel/internal/objstore"
)

// Newest returns the input start of the newest released batch of the port;
// ok is false when nothing is released.
func (o *Output) Newest() (inStart uint64, ok bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.recs) == 0 {
		return 0, false
	}
	return o.recs[len(o.recs)-1].in, true
}

// newestKey is the key of the newest release record; "" when there is none.
func (o *Output) newestKey() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.recs) == 0 {
		return ""
	}
	last := o.recs[len(o.recs)-1]
	return releaseKey(o.k, o.port, last.out, last.in)
}

// Err returns the inconsistency that broke o, or nil.
func (o *Output) Err() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.broken
}

// ListParts returns the parts of port's output of execution e of the batch
// at start that the store holds, in order: the run of sequence numbers from
// 0 without a gap (a part after a gap is not part of the durable output).
// It costs one LIST and one HEAD per part, for the checksums.
func ListParts(ctx context.Context, s objstore.Store, k Key, start uint64, e Execution, port string) ([]Part, error) {
	if err := e.check(); err != nil {
		return nil, err
	}
	if err := checkPort(port); err != nil {
		return nil, err
	}
	dir := executionPrefix(k, start, e) + port + "/"
	objs, err := s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("batch: list %s: %w", dir, err)
	}
	var parts []Part
	for _, obj := range objs {
		name, isPart := strings.CutSuffix(strings.TrimPrefix(obj.Key, dir), partExt)
		seq, ok := parseOffset(name)
		if !isPart || !ok || seq != uint64(len(parts)) {
			break
		}
		size, crc, err := s.Head(ctx, obj.Key)
		if err != nil {
			return nil, fmt.Errorf("batch: head %s: %w", obj.Key, err)
		}
		if size <= 0 {
			break
		}
		parts = append(parts, Part{Len: uint64(size), CRC32C: crc})
	}
	return parts, nil
}
