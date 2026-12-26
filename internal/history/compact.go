package history

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// CompactSettle is how long after its end an hour is closed: until then
// its records may still be arriving, and it is not compacted.
const CompactSettle = 5 * time.Minute

// maxPartRetries is how many times a part is written again, at the next
// number, when another compactor took its key meanwhile.
const maxPartRetries = 8

// compactNow is the clock of compaction (a variable for tests).
var compactNow = time.Now

// hourClosed reports whether the UTC hour starting at hour is closed at
// now: it ended at least CompactSettle ago.
func hourClosed(hour, now time.Time) bool { return hourClosedAfter(hour, now, CompactSettle) }

// hourClosedAfter reports whether the UTC hour starting at hour ended at
// least settle before now (with settle -1h: whether it has begun).
func hourClosedAfter(hour, now time.Time, settle time.Duration) bool {
	return !hour.UTC().Truncate(time.Hour).Add(time.Hour + settle).After(now)
}

// Compact compacts one closed UTC hour, the one holding hour: the run
// records under runs/day=…/ whose recordedAt falls in it become one part
// of runs/compact/day=…/hour=HH-part-<n>.parquet (the next free n), and
// are then deleted; per run, only its newest record of the hour and its
// newest full record of the hour are kept. The mint chunks under
// mints/day=…/ whose newest mint falls in the hour become a part of
// mints/compact/day=…/hour=HH-part-<n>.parquet the same way, and the cost
// chunks under cost/day=…/ a part of cost/compact/day=…/ likewise.
//
// The Parquet is written before any JSON is deleted, and rows already in
// a part of the hour (by (uid, recordedAt) for runs, by chunk name for
// mints and cost points) are not written again: a compaction cut short
// between the two steps is finished by the next one, which writes nothing
// new. A record that arrives after its hour was compacted goes into the
// next part. An hour that is not closed, or has no JSON left, is left
// alone. Objects that cannot be read as records, mints or cost points are
// left in place and named in the error, after everything else of the hour
// is compacted.
func Compact(ctx context.Context, s objstore.Store, prefix string, hour time.Time) error {
	h := hour.UTC().Truncate(time.Hour)
	if !hourClosed(h, compactNow()) {
		return nil
	}
	dir := RunDayPrefix(prefix, h)
	objs, err := s.List(ctx, dir)
	if err != nil {
		return fmt.Errorf("history: listing %s: %w", dir, err)
	}
	runErr := compactRunHour(ctx, s, prefix, h, runsByHour(dir, objs)[h.Hour()])
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// Chunks that cannot be read are named in mintErr; the others are
	// compacted all the same.
	chunks, mintErr := mintsOfDay(ctx, s, prefix, h)
	mintErr = errors.Join(mintErr, compactMintHour(ctx, s, prefix, h, chunks[h.Hour()]))
	costChunks, costErr := costOfDay(ctx, s, prefix, h)
	return errors.Join(runErr, mintErr, costErr, compactCostHour(ctx, s, prefix, h, costChunks[h.Hour()]))
}

// CompactClosed compacts every closed hour that has JSON left, of every
// day under history/runs/, history/mints/ and history/cost/ (see
// Compact). It goes on after an hour that fails and returns every error.
func CompactClosed(ctx context.Context, s objstore.Store, prefix string) error {
	return CompactClosedSettle(ctx, s, prefix, CompactSettle)
}

// CompactClosedSettle is CompactClosed with an hour closed settle after
// its end rather than CompactSettle. A settle below CompactSettle is for
// tests only (the coordinator's --history-compact-settle): -1h takes the
// current hour for closed, so that its records are compacted at once, and
// one that arrives afterwards goes into the hour's next part.
func CompactClosedSettle(ctx context.Context, s objstore.Store, prefix string, settle time.Duration) error {
	now := compactNow()
	var errs []error
	runDays, err := closedDays(ctx, s, historyDir(prefix)+"runs/", now, settle)
	if err != nil {
		return err
	}
	for _, d := range runDays {
		dir := RunDayPrefix(prefix, d)
		objs, err := s.List(ctx, dir)
		if err != nil {
			errs = append(errs, fmt.Errorf("history: listing %s: %w", dir, err))
			continue
		}
		byHour := runsByHour(dir, objs)
		for _, hr := range sortedHours(byHour) {
			if h := d.Add(time.Duration(hr) * time.Hour); hourClosedAfter(h, now, settle) {
				errs = append(errs, compactRunHour(ctx, s, prefix, h, byHour[hr]))
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	mintDays, err := closedDays(ctx, s, historyDir(prefix)+"mints/", now, settle)
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	for _, d := range mintDays {
		chunks, err := mintsOfDay(ctx, s, prefix, d)
		errs = append(errs, err)
		for _, hr := range sortedHours(chunks) {
			if h := d.Add(time.Duration(hr) * time.Hour); hourClosedAfter(h, now, settle) {
				errs = append(errs, compactMintHour(ctx, s, prefix, h, chunks[hr]))
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	costDays, err := closedDays(ctx, s, historyDir(prefix)+"cost/", now, settle)
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	for _, d := range costDays {
		chunks, err := costOfDay(ctx, s, prefix, d)
		errs = append(errs, err)
		for _, hr := range sortedHours(chunks) {
			if h := d.Add(time.Duration(hr) * time.Hour); hourClosedAfter(h, now, settle) {
				errs = append(errs, compactCostHour(ctx, s, prefix, h, chunks[hr]))
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return errors.Join(errs...)
}

// closedDays returns the days of the day=YYYY-MM-DD folders under dir
// that have at least one hour closed settle after its end at now, oldest
// first.
func closedDays(ctx context.Context, s objstore.Store, dir string, now time.Time, settle time.Duration) ([]time.Time, error) {
	names, err := s.ListDirs(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("history: listing %s: %w", dir, err)
	}
	var out []time.Time
	for _, n := range names {
		v, ok := strings.CutPrefix(n, "day=")
		if !ok {
			continue // compact
		}
		d, err := time.Parse(dayFormat, v)
		if err != nil || !hourClosedAfter(d, now, settle) {
			continue
		}
		out = append(out, d)
	}
	return out, nil
}

func sortedHours[T any](m map[int][]T) []int {
	out := make([]int, 0, len(m))
	for hr := range m {
		out = append(out, hr)
	}
	sort.Ints(out)
	return out
}

// runsByHour groups the run record objects of a day folder dir by the
// UTC hour of the recordedAt their keys name
// (<dir><uid>/<recordedAt nanos %020d>.json). Other keys are ignored.
func runsByHour(dir string, objs []objstore.ObjectInfo) map[int][]objstore.ObjectInfo {
	out := map[int][]objstore.ObjectInfo{}
	for _, o := range objs {
		rest, ok := strings.CutPrefix(o.Key, dir)
		if !ok {
			continue
		}
		_, name, ok := strings.Cut(rest, "/")
		if !ok {
			continue
		}
		digits, ok := strings.CutSuffix(name, ".json")
		if !ok || len(digits) != nanosDigits {
			continue
		}
		n, err := strconv.ParseInt(digits, 10, 64)
		if err != nil || n <= 0 {
			continue
		}
		hr := time.Unix(0, n).UTC().Hour()
		out[hr] = append(out[hr], o)
	}
	return out
}

// compactRunHour compacts objs, the run record objects of hour h (see
// Compact).
func compactRunHour(ctx context.Context, s objstore.Store, prefix string, h time.Time, objs []objstore.ObjectInfo) error {
	if len(objs) == 0 {
		return nil
	}
	newest, newestFull := map[string]Record{}, map[string]Record{}
	var keys []string
	var bad []error
	for _, o := range objs {
		data, _, err := s.Get(ctx, o.Key)
		if errors.Is(err, objstore.ErrNotFound) {
			continue // compacted meanwhile by another replica
		}
		if err != nil {
			return fmt.Errorf("history: reading %s: %w", o.Key, err)
		}
		var r Record
		if err := json.Unmarshal(data, &r); err != nil || r.UID == "" {
			bad = append(bad, fmt.Errorf("history: %s is no run record, left in place: %v", o.Key, err))
			continue
		}
		keys = append(keys, o.Key)
		if cur, ok := newest[r.UID]; !ok || r.RecordedAt.After(cur.RecordedAt) {
			newest[r.UID] = r
		}
		if cur, ok := newestFull[r.UID]; r.Full && (!ok || r.RecordedAt.After(cur.RecordedAt)) {
			newestFull[r.UID] = r
		}
	}
	var rows []runRow
	for uid, r := range newest {
		kept := []Record{r}
		if f, ok := newestFull[uid]; ok && !f.RecordedAt.Equal(r.RecordedAt) {
			kept = append(kept, f)
		}
		for _, k := range kept {
			row, err := newRunRow(k)
			if err != nil {
				return err
			}
			rows = append(rows, row)
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].UID != rows[j].UID {
			return rows[i].UID < rows[j].UID
		}
		return rows[i].RecordedAt < rows[j].RecordedAt
	})
	err := putPart(ctx, s, func(n int) string { return CompactKey(prefix, h, h.Hour(), n) }, rows,
		func(r runRow) string { return r.UID + "/" + strconv.FormatInt(r.RecordedAt, 10) })
	if err != nil {
		return err
	}
	if err := s.DeleteMany(ctx, keys); err != nil {
		return fmt.Errorf("history: deleting the compacted run records of %s: %w", h.Format(time.RFC3339), err)
	}
	return errors.Join(bad...)
}

// mintChunk is one NDJSON object of mint audits.
type mintChunk struct {
	key, name string
	mints     []Mint
}

// mintsOfDay reads the mint chunks of the day of d and groups them by the
// UTC hour of their newest mint. The error names the chunks that cannot
// be read as mints; they are left out.
func mintsOfDay(ctx context.Context, s objstore.Store, prefix string, d time.Time) (map[int][]mintChunk, error) {
	dir := strings.TrimSuffix(MintKey(prefix, d, "x", 0), "x-0.ndjson")
	objs, err := s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("history: listing %s: %w", dir, err)
	}
	out := map[int][]mintChunk{}
	var bad []error
	for _, o := range objs {
		name, ok := strings.CutPrefix(o.Key, dir)
		if !ok || strings.Contains(name, "/") || !strings.HasSuffix(name, ".ndjson") {
			continue
		}
		data, _, err := s.Get(ctx, o.Key)
		if errors.Is(err, objstore.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("history: reading %s: %w", o.Key, err)
		}
		mints, err := decodeMints(data)
		if err != nil || len(mints) == 0 {
			bad = append(bad, fmt.Errorf("history: %s holds no mint audits, left in place: %v", o.Key, err))
			continue
		}
		last := mints[0].TS
		for _, m := range mints[1:] {
			if m.TS.After(last) {
				last = m.TS
			}
		}
		hr := last.UTC().Hour()
		out[hr] = append(out[hr], mintChunk{key: o.Key, name: name, mints: mints})
	}
	return out, errors.Join(bad...)
}

func decodeMints(data []byte) ([]Mint, error) {
	var out []Mint
	dec := json.NewDecoder(bytes.NewReader(data))
	for {
		var m Mint
		err := dec.Decode(&m)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		if m.TS.IsZero() {
			return nil, errors.New("a mint without a time")
		}
		out = append(out, m)
	}
}

// compactMintHour compacts chunks, the mint chunks of hour h (see
// Compact).
func compactMintHour(ctx context.Context, s objstore.Store, prefix string, h time.Time, chunks []mintChunk) error {
	if len(chunks) == 0 {
		return nil
	}
	var rows []mintRow
	keys := make([]string, 0, len(chunks))
	for _, c := range chunks {
		keys = append(keys, c.key)
		for _, m := range c.mints {
			rows = append(rows, newMintRow(m, c.name))
		}
	}
	err := putPart(ctx, s, func(n int) string { return MintCompactKey(prefix, h, h.Hour(), n) }, rows,
		func(r mintRow) string { return r.Chunk })
	if err != nil {
		return err
	}
	if err := s.DeleteMany(ctx, keys); err != nil {
		return fmt.Errorf("history: deleting the compacted mint chunks of %s: %w", h.Format(time.RFC3339), err)
	}
	return nil
}

// costChunk is one NDJSON object of cost points.
type costChunk struct {
	key, name string
	points    []CostPoint
}

// costOfDay reads the cost chunks of the day of d and groups them by the
// UTC hour of their newest point, as mintsOfDay. The error names the
// chunks that cannot be read as cost points; they are left out.
func costOfDay(ctx context.Context, s objstore.Store, prefix string, d time.Time) (map[int][]costChunk, error) {
	dir := strings.TrimSuffix(CostKey(prefix, d, "x", 0), "x-0.ndjson")
	objs, err := s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("history: listing %s: %w", dir, err)
	}
	out := map[int][]costChunk{}
	var bad []error
	for _, o := range objs {
		name, ok := strings.CutPrefix(o.Key, dir)
		if !ok || strings.Contains(name, "/") || !strings.HasSuffix(name, ".ndjson") {
			continue
		}
		data, _, err := s.Get(ctx, o.Key)
		if errors.Is(err, objstore.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("history: reading %s: %w", o.Key, err)
		}
		points, err := decodeCost(data)
		if err != nil || len(points) == 0 {
			bad = append(bad, fmt.Errorf("history: %s holds no cost points, left in place: %v", o.Key, err))
			continue
		}
		last := points[0].TS
		for _, p := range points[1:] {
			if p.TS.After(last) {
				last = p.TS
			}
		}
		hr := last.UTC().Hour()
		out[hr] = append(out[hr], costChunk{key: o.Key, name: name, points: points})
	}
	return out, errors.Join(bad...)
}

func decodeCost(data []byte) ([]CostPoint, error) {
	var out []CostPoint
	dec := json.NewDecoder(bytes.NewReader(data))
	for {
		var p CostPoint
		err := dec.Decode(&p)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		if err := costPointErr(p); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
}

// compactCostHour compacts chunks, the cost chunks of hour h (see
// Compact).
func compactCostHour(ctx context.Context, s objstore.Store, prefix string, h time.Time, chunks []costChunk) error {
	if len(chunks) == 0 {
		return nil
	}
	var rows []costRow
	keys := make([]string, 0, len(chunks))
	for _, c := range chunks {
		keys = append(keys, c.key)
		for _, p := range c.points {
			rows = append(rows, newCostRow(p, c.name))
		}
	}
	err := putPart(ctx, s, func(n int) string { return CostCompactKey(prefix, h, h.Hour(), n) }, rows,
		func(r costRow) string { return r.Chunk })
	if err != nil {
		return err
	}
	if err := s.DeleteMany(ctx, keys); err != nil {
		return fmt.Errorf("history: deleting the compacted cost chunks of %s: %w", h.Format(time.RFC3339), err)
	}
	return nil
}

// putPart writes the rows whose id is in no part of an hour yet as the
// hour's next part; partKey(n) is the key of part n. Nothing is written
// when every row is in a part already.
func putPart[T any](ctx context.Context, s objstore.Store, partKey func(n int) string, rows []T, id func(T) string) error {
	pre := strings.TrimSuffix(partKey(0), "0.parquet")
	for range maxPartRetries {
		objs, err := s.List(ctx, pre)
		if err != nil {
			return fmt.Errorf("history: listing %s: %w", pre, err)
		}
		have := map[string]bool{}
		next := 0
		for _, o := range objs {
			n, ok := partNumber(pre, o.Key)
			if !ok {
				continue
			}
			next = max(next, n+1)
			data, _, err := s.Get(ctx, o.Key)
			if err != nil {
				return fmt.Errorf("history: reading %s: %w", o.Key, err)
			}
			done, err := decodeParquet[T](data)
			if err != nil {
				return fmt.Errorf("history: %s: %w", o.Key, err)
			}
			for _, r := range done {
				have[id(r)] = true
			}
		}
		var todo []T
		for _, r := range rows {
			if !have[id(r)] {
				todo = append(todo, r)
			}
		}
		if len(todo) == 0 {
			return nil
		}
		data, err := encodeParquet(todo)
		if err != nil {
			return err
		}
		key := partKey(next)
		err = s.PutIfAbsent(ctx, key, data, wire.CRC32C(data))
		if !errors.Is(err, objstore.ErrExists) {
			if err != nil {
				return fmt.Errorf("history: writing %s: %w", key, err)
			}
			return nil
		}
	}
	return fmt.Errorf("history: %d parts after %s taken meanwhile: %w", maxPartRetries, pre, objstore.ErrExists)
}

// partNumber reads n of a key <pre><n>.parquet.
func partNumber(pre, key string) (int, bool) {
	rest, ok := strings.CutPrefix(key, pre)
	if !ok {
		return 0, false
	}
	digits, ok := strings.CutSuffix(rest, ".parquet")
	if !ok || digits == "" {
		return 0, false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.Atoi(digits)
	return n, err == nil
}
