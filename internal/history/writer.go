package history

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"runnel.stream/runnel/internal/cost"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// ErrInvalid is wrapped by the error of a write whose values cannot make
// a key (an empty UID, a name with a slash, a zero RecordedAt, ...).
var ErrInvalid = errors.New("history: invalid")

// maxRunRetries is how many times PutRun moves a record on by 1 ns when
// its key holds another record (a leader change, a coarse clock).
const maxRunRetries = 8

// Writer writes history under <prefix>/history/ of a store, every object
// create-only. It is the coordinator's: nothing else holds the bucket.
type Writer struct {
	s           objstore.Store
	prefix      string
	coordinator string
	// mintSeq is the last sequence number of a mint chunk. It starts at
	// the Unix nanoseconds of NewWriter, so that a coordinator restarted
	// under the same name does not reuse the keys of its previous life.
	mintSeq atomic.Int64
	// costSeq is the last sequence number of a cost chunk, started as
	// mintSeq is.
	costSeq atomic.Int64
	// since is set once the index's since object is known to exist.
	since atomic.Bool
	// now is the clock of the index's since object (time.Now).
	now func() time.Time
}

// NewWriter writes into s under prefix; coordinator names this replica in
// the keys of mint chunks (a pod name).
func NewWriter(s objstore.Store, prefix, coordinator string) *Writer {
	w := &Writer{s: s, prefix: prefix, coordinator: coordinator, now: time.Now}
	w.mintSeq.Store(time.Now().UnixNano())
	w.costSeq.Store(time.Now().UnixNano())
	return w
}

// PutRun writes run record r under RunKey. When the key is taken: by the
// same bytes, r is already kept (a resend) and PutRun succeeds; by another
// record of the same nanosecond, r moves on by 1 ns, at most
// maxRunRetries times, and is written with that RecordedAt.
//
// A full record is then indexed (see IndexUIDKey): its uid entry, under
// the RecordedAt it was written with, and its name entry, under its
// CreatedAt (RecordedAt when unset); before the first entry of this
// process, the since object (once per store, by this writer's clock). The
// entries are create-only and empty, so a resend writes nothing new; a
// failed index write fails PutRun, and the sender's retry, which finds its
// record already kept, writes the entries again.
func (w *Writer) PutRun(ctx context.Context, r Record) error {
	at, err := w.putRun(ctx, r)
	if err != nil || !r.Full {
		return err
	}
	r.RecordedAt = at
	return w.index(ctx, r)
}

// index writes the index entries of r, a full record kept under its
// RecordedAt. A record whose namespace or name cannot make a key has no
// name entry.
func (w *Writer) index(ctx context.Context, r Record) error {
	if !w.since.Load() {
		body := []byte(w.now().UTC().Format(time.RFC3339Nano))
		if err := w.s.PutIfAbsent(ctx, IndexSinceKey(w.prefix), body, wire.CRC32C(body)); err != nil && !errors.Is(err, objstore.ErrExists) {
			return fmt.Errorf("history: writing %s: %w", IndexSinceKey(w.prefix), err)
		}
		w.since.Store(true)
	}
	keys := []string{IndexUIDKey(w.prefix, r.UID, r.RecordedAt)}
	if pathElement("namespace", r.Namespace) == nil && pathElement("name", r.Name) == nil {
		created := r.RecordedAt
		if r.CreatedAt != nil {
			created = *r.CreatedAt
		}
		keys = append(keys, IndexNameKey(w.prefix, r.Namespace, r.Name, created, r.UID))
	}
	for _, key := range keys {
		if err := w.s.PutIfAbsent(ctx, key, nil, wire.CRC32C(nil)); err != nil && !errors.Is(err, objstore.ErrExists) {
			return fmt.Errorf("history: writing %s: %w", key, err)
		}
	}
	return nil
}

// putRun is PutRun without the index; it returns the RecordedAt r was
// kept under.
func (w *Writer) putRun(ctx context.Context, r Record) (time.Time, error) {
	if err := pathElement("uid", r.UID); err != nil {
		return time.Time{}, err
	}
	if r.RecordedAt.IsZero() || r.RecordedAt.UnixNano() <= 0 {
		return time.Time{}, fmt.Errorf("%w: recordedAt %v", ErrInvalid, r.RecordedAt)
	}
	for i := 0; ; i++ {
		data, err := json.Marshal(r)
		if err != nil {
			return time.Time{}, fmt.Errorf("history: encoding run record: %w", err)
		}
		key := RunKey(w.prefix, r)
		err = w.putSame(ctx, key, data)
		if !errors.Is(err, errOther) {
			return r.RecordedAt, err
		}
		if i == maxRunRetries {
			return time.Time{}, fmt.Errorf("history: run record %s: %d keys from %s taken: %w", r.UID, maxRunRetries+1, key, objstore.ErrExists)
		}
		r.RecordedAt = r.RecordedAt.Add(time.Nanosecond)
	}
}

// errOther is putSame's answer for a key that holds other bytes.
var errOther = errors.New("history: key holds other content")

// putSame writes data under key; a key already holding data is success, a
// key holding anything else errOther.
func (w *Writer) putSame(ctx context.Context, key string, data []byte) error {
	err := w.s.PutIfAbsent(ctx, key, data, wire.CRC32C(data))
	if !errors.Is(err, objstore.ErrExists) {
		return err
	}
	have, _, err := w.s.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("history: reading %s after it was taken: %w", key, err)
	}
	if bytes.Equal(have, data) {
		return nil
	}
	return errOther
}

// PutLogChunk writes lines of one node attempt and slot as one chunk, keyed
// by the Seq of its first line. The shim numbers the lines, so a chunk
// sent twice (a resend, two coordinators briefly owning the run) has the
// same content: a taken key is success.
func (w *Writer) PutLogChunk(ctx context.Context, ns, uid, node string, attempt int32, slot string, lines []LogLine) error {
	if len(lines) == 0 {
		return nil
	}
	if err := attemptPath(ns, uid, node, attempt, slot); err != nil {
		return err
	}
	return putChunk(ctx, w, LogChunkKey(w.prefix, ns, uid, node, attempt, slot, lines[0].Seq), lines)
}

// PutSamples writes samples of one node attempt and slot as one chunk,
// keyed by the Seq of its first sample; a taken key is success, as for
// PutLogChunk.
func (w *Writer) PutSamples(ctx context.Context, ns, uid, node string, attempt int32, slot string, samples []Sample) error {
	if len(samples) == 0 {
		return nil
	}
	if err := attemptPath(ns, uid, node, attempt, slot); err != nil {
		return err
	}
	return putChunk(ctx, w, SampleKey(w.prefix, ns, uid, node, attempt, slot, samples[0].Seq), samples)
}

// ndjson encodes items one JSON value per line.
func ndjson[T any](items []T) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	for _, it := range items {
		if err := enc.Encode(it); err != nil {
			return nil, fmt.Errorf("history: encoding: %w", err)
		}
	}
	return buf.Bytes(), nil
}

// putChunk writes items as NDJSON under key of w's store; a taken key is
// success.
func putChunk[T any](ctx context.Context, w *Writer, key string, items []T) error {
	data, err := ndjson(items)
	if err != nil {
		return err
	}
	err = w.s.PutIfAbsent(ctx, key, data, wire.CRC32C(data))
	if errors.Is(err, objstore.ErrExists) {
		return nil
	}
	return err
}

// PutMints writes mint audits, one NDJSON chunk per UTC day of their TS,
// under this coordinator's next sequence numbers. The coordinator numbers
// the chunks, not the broker, so a key taken by other bytes (a name and
// clock reused) moves the chunk on to the next number; the same bytes are
// success.
func (w *Writer) PutMints(ctx context.Context, mints []Mint) error {
	byDay := map[string][]Mint{}
	for _, m := range mints {
		if m.TS.IsZero() {
			return fmt.Errorf("%w: mint of run %q without a time", ErrInvalid, m.Run)
		}
		d := day(m.TS)
		byDay[d] = append(byDay[d], m)
	}
	days := make([]string, 0, len(byDay))
	for d := range byDay {
		days = append(days, d)
	}
	sort.Strings(days)
	for _, d := range days {
		chunk := byDay[d]
		data, err := ndjson(chunk)
		if err != nil {
			return err
		}
		if err := w.putMintChunk(ctx, chunk[0].TS, data); err != nil {
			return err
		}
	}
	return nil
}

func (w *Writer) putMintChunk(ctx context.Context, ts time.Time, data []byte) error {
	for i := 0; ; i++ {
		key := MintKey(w.prefix, ts, w.coordinator, w.mintSeq.Add(1))
		err := w.putSame(ctx, key, data)
		if !errors.Is(err, errOther) {
			return err
		}
		if i == maxRunRetries {
			return fmt.Errorf("history: mint chunk: %d keys up to %s taken: %w", maxRunRetries+1, key, objstore.ErrExists)
		}
	}
}

// PutCost writes cost points, one NDJSON chunk per UTC day of their TS,
// under this coordinator's next sequence numbers, as PutMints. A point
// without a time or with a line other than the four of package cost fails
// the call before anything is written.
func (w *Writer) PutCost(ctx context.Context, points []CostPoint) error {
	byDay := map[string][]CostPoint{}
	for _, p := range points {
		if err := costPointErr(p); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalid, err)
		}
		d := day(p.TS)
		byDay[d] = append(byDay[d], p)
	}
	days := make([]string, 0, len(byDay))
	for d := range byDay {
		days = append(days, d)
	}
	sort.Strings(days)
	for _, d := range days {
		chunk := byDay[d]
		data, err := ndjson(chunk)
		if err != nil {
			return err
		}
		if err := w.putCostChunk(ctx, chunk[0].TS, data); err != nil {
			return err
		}
	}
	return nil
}

func (w *Writer) putCostChunk(ctx context.Context, ts time.Time, data []byte) error {
	for i := 0; ; i++ {
		key := CostKey(w.prefix, ts, w.coordinator, w.costSeq.Add(1))
		err := w.putSame(ctx, key, data)
		if !errors.Is(err, errOther) {
			return err
		}
		if i == maxRunRetries {
			return fmt.Errorf("history: cost chunk: %d keys up to %s taken: %w", maxRunRetries+1, key, objstore.ErrExists)
		}
	}
}

// costPointErr says what makes p no cost point: no time, or a line other
// than the four of package cost.
func costPointErr(p CostPoint) error {
	if p.TS.IsZero() {
		return fmt.Errorf("cost point of line %q without a time", p.Line)
	}
	switch p.Line {
	case cost.LineProject, cost.LineSystem, cost.LineIdle, cost.LineTick:
		return nil
	}
	return fmt.Errorf("cost point of unknown line %q", p.Line)
}

// attemptPath checks the path elements of a log or sample chunk.
func attemptPath(ns, uid, node string, attempt int32, slot string) error {
	for _, e := range [][2]string{{"namespace", ns}, {"uid", uid}, {"node", node}, {"slot", slot}} {
		if err := pathElement(e[0], e[1]); err != nil {
			return err
		}
	}
	if attempt < 0 {
		return fmt.Errorf("%w: attempt %d", ErrInvalid, attempt)
	}
	return nil
}

// pathElement checks that v can be one element of a key: not empty, no
// slash, not "." or "..".
func pathElement(name, v string) error {
	if v == "" || v == "." || v == ".." || strings.ContainsAny(v, "/\x00") {
		return fmt.Errorf("%w: %s %q", ErrInvalid, name, v)
	}
	return nil
}
