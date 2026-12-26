package history

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// DefaultLookBack is how far back, in days of records, a Finder scans for
// a run the index does not name.
const DefaultLookBack = 400 * 24 * time.Hour

// DefaultMaxCalls is how many store calls (GET, HEAD, LIST, a listing of
// folders) one lookup of a Finder may make.
const DefaultMaxCalls = 2000

// ErrBudget is wrapped by the error of a lookup that spent its store calls
// (DefaultMaxCalls) before it could tell: it is not a "not found".
var ErrBudget = errors.New("history: the lookup spent its store calls")

// uidPattern is the form of a Kubernetes UID (an RFC 4122 UUID, as the
// API server writes it).
var uidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// IsUID reports whether s has the form of a Kubernetes UID.
func IsUID(s string) bool { return uidPattern.MatchString(s) }

// Finder finds the newest full record of a run in the bucket, without a
// query engine: the coordinator's read API needs a gone Run's topology,
// and the coordinator stays CGO-free.
//
// It asks the index first (IndexUIDKey, IndexNameKey: one LIST, then one
// GET of the record, or, once the record's hour is compacted, the Parquet
// parts of that hour). Once Backfill has indexed the records written
// before the index (its complete object), nothing else is read. Until
// then, a run the index does not name is scanned for, among the records
// recorded before the index began (its since object; every full record
// written from then on has its entries): the day folders of runs/ and
// runs/compact/ (two listings of folders), newest first, back to the
// look-back, each costing a LIST of the uid's folder of that day and the
// reads of the day's Parquet parts; a lookup by name reads one record per
// run of a day and stops at the newest day where the name appears. Every
// lookup is held to maxCalls store calls (ErrBudget past them).
type Finder struct {
	s        objstore.Store
	prefix   string
	lookBack time.Duration
	maxCalls int
	now      func() time.Time
}

// NewFinder finds records under prefix of s, scanning back lookBack at
// most (DefaultLookBack when lookBack <= 0).
func NewFinder(s objstore.Store, prefix string, lookBack time.Duration) *Finder {
	if lookBack <= 0 {
		lookBack = DefaultLookBack
	}
	return &Finder{s: s, prefix: prefix, lookBack: lookBack, maxCalls: DefaultMaxCalls, now: time.Now}
}

// lookup is one lookup of a Finder: its store, counted against the
// budget, and its scan bound once read.
type lookup struct {
	f     *Finder
	s     objstore.Store
	bound *scanBound
}

func (f *Finder) begin() *lookup {
	cs := &countedStore{Store: f.s}
	cs.left.Store(int64(f.maxCalls))
	return &lookup{f: f, s: cs}
}

// Find returns the newest full record of the run nameOrUID names in
// namespace ns: when it has the form of a UID (IsUID), the run of that UID
// if it is of ns; else, or when there is none, the run of that name in ns
// created last (CreatedAt, else RecordedAt; runs created in the same
// nanosecond are told apart by their newest full record, the one recorded
// last). Both indexes are asked before any scan. Nil when there is none;
// a failed store call, or ErrBudget, is an error.
func (f *Finder) Find(ctx context.Context, ns, nameOrUID string) (*Record, error) {
	if pathElement("name", nameOrUID) != nil || pathElement("namespace", ns) != nil {
		return nil, nil
	}
	l := f.begin()
	uid := IsUID(nameOrUID)
	if uid {
		r, err := l.indexedByUID(ctx, nameOrUID)
		if err != nil || (r != nil && r.Namespace == ns) {
			return r, err
		}
	}
	r, err := l.indexedByName(ctx, ns, nameOrUID)
	if err != nil || r != nil {
		return r, err
	}
	b, err := l.scanBound(ctx)
	if err != nil || b.none {
		return nil, err
	}
	if uid {
		r, err := l.scanUID(ctx, nameOrUID)
		if err != nil || (r != nil && r.Namespace == ns) {
			return r, err
		}
	}
	return l.scanName(ctx, ns, nameOrUID)
}

// FullByUID returns the newest full record of run uid (whatever its form),
// nil when there is none or the run is not of namespace ns.
func (f *Finder) FullByUID(ctx context.Context, ns, uid string) (*Record, error) {
	if pathElement("uid", uid) != nil || pathElement("namespace", ns) != nil {
		return nil, nil
	}
	r, err := f.begin().fullByUID(ctx, uid)
	if err != nil || r == nil || r.Namespace != ns {
		return nil, err
	}
	return r, nil
}

// FullByName returns the newest full record of the run named name in
// namespace ns created last (see Find), nil when there is none.
func (f *Finder) FullByName(ctx context.Context, ns, name string) (*Record, error) {
	if pathElement("name", name) != nil || pathElement("namespace", ns) != nil {
		return nil, nil
	}
	l := f.begin()
	r, err := l.indexedByName(ctx, ns, name)
	if err != nil || r != nil {
		return r, err
	}
	return l.scanName(ctx, ns, name)
}

// fullByUID is uid's newest full record, by its index, else by a scan.
func (l *lookup) fullByUID(ctx context.Context, uid string) (*Record, error) {
	r, err := l.indexedByUID(ctx, uid)
	if err != nil || r != nil {
		return r, err
	}
	return l.scanUID(ctx, uid)
}

// indexedByName is the newest full record of the run named name in ns
// that the name index names, by the uid index; nil when it names none.
func (l *lookup) indexedByName(ctx context.Context, ns, name string) (*Record, error) {
	dir := IndexNamePrefix(l.f.prefix, ns, name)
	objs, err := l.s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("history: listing %s: %w", dir, err)
	}
	// Entries sort by creation, newest last. Runs created in the same
	// nanosecond (a Run's creationTimestamp has whole seconds) are told
	// apart by their newest full record: the one recorded last.
	var best *Record
	for i := len(objs) - 1; i >= 0; i-- {
		rest := strings.TrimPrefix(objs[i].Key, dir)
		if len(rest) <= nanosDigits+1 || rest[nanosDigits] != '-' {
			continue
		}
		if best != nil && rest[:nanosDigits] != createdKey(best) {
			break
		}
		r, err := l.indexedByUID(ctx, rest[nanosDigits+1:])
		if err != nil {
			return nil, err
		}
		if r != nil && r.Namespace == ns && (best == nil || r.RecordedAt.After(best.RecordedAt)) {
			best = r
		}
	}
	return best, nil
}

// createdKey is the creation part of r's name index entry.
func createdKey(r *Record) string {
	return fmt.Sprintf("%0*d", nanosDigits, created(r).UnixNano())
}

func created(r *Record) time.Time {
	if r.CreatedAt != nil {
		return *r.CreatedAt
	}
	return r.RecordedAt
}

// indexedByUID returns uid's newest full record its index names; nil when
// it names none that can be read.
func (l *lookup) indexedByUID(ctx context.Context, uid string) (*Record, error) {
	if pathElement("uid", uid) != nil {
		return nil, nil
	}
	dir := IndexUIDPrefix(l.f.prefix, uid)
	objs, err := l.s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("history: listing %s: %w", dir, err)
	}
	for i := len(objs) - 1; i >= 0; i-- {
		rest := strings.TrimPrefix(objs[i].Key, dir)
		n, err := strconv.ParseInt(rest, 10, 64)
		if len(rest) != nanosDigits || err != nil {
			continue
		}
		r, err := l.recordAt(ctx, uid, time.Unix(0, n).UTC())
		if err != nil || r != nil {
			return r, err
		}
	}
	return nil, nil
}

// recordAt reads the full record of uid recorded at t: its JSON, or, once
// compacted, its row in a Parquet part of t's hour. Nil when neither
// holds it.
func (l *lookup) recordAt(ctx context.Context, uid string, t time.Time) (*Record, error) {
	key := RunKey(l.f.prefix, Record{UID: uid, RecordedAt: t})
	data, _, err := l.s.Get(ctx, key)
	switch {
	case err == nil:
		var r Record
		if json.Unmarshal(data, &r) == nil && r.Full && r.UID == uid {
			return &r, nil
		}
		return nil, nil
	case !errors.Is(err, objstore.ErrNotFound):
		return nil, fmt.Errorf("history: reading %s: %w", key, err)
	}
	dir := fmt.Sprintf("%sruns/compact/day=%s/hour=%02d-part-", historyDir(l.f.prefix), day(t), t.UTC().Hour())
	var found *Record
	err = l.parts(ctx, dir, func(r Record) {
		if r.UID == uid && r.Full && r.RecordedAt.Equal(t) {
			found = &r
		}
	})
	return found, err
}

// parts calls fn with every record of the Parquet parts under dir. A part
// that cannot be read as records is passed over; a part a newer
// compaction removed meanwhile too.
func (l *lookup) parts(ctx context.Context, dir string, fn func(Record)) error {
	return readParts(ctx, l.s, dir, fn)
}

func readParts(ctx context.Context, s objstore.Store, dir string, fn func(Record)) error {
	objs, err := s.List(ctx, dir)
	if err != nil {
		return fmt.Errorf("history: listing %s: %w", dir, err)
	}
	for _, o := range objs {
		if !strings.HasSuffix(o.Key, ".parquet") {
			continue
		}
		data, _, err := s.Get(ctx, o.Key)
		if errors.Is(err, objstore.ErrNotFound) {
			continue
		}
		if err != nil {
			return fmt.Errorf("history: reading %s: %w", o.Key, err)
		}
		recs, err := ReadRunsParquet(data)
		if err != nil {
			continue
		}
		for _, r := range recs {
			fn(r)
		}
	}
	return nil
}

// scanBound is what a scan may look at: nothing (none) once Backfill has
// indexed every older record, else the records of days from on (the
// look-back) recorded before until, the instant the index began (zero: it
// has not, and every record is a candidate).
type scanBound struct {
	none  bool
	from  string
	until time.Time
}

// takes reports whether a record recorded at t is one the index may lack.
func (b *scanBound) takes(t time.Time) bool { return b.until.IsZero() || t.Before(b.until) }

// takesDay reports whether day d (YYYY-MM-DD) may hold such a record.
func (b *scanBound) takesDay(d string) bool {
	if d < b.from {
		return false
	}
	if b.until.IsZero() {
		return true
	}
	u := b.until.UTC()
	last := day(u)
	if u.Equal(u.Truncate(24 * time.Hour)) { // the index began at midnight: that day is all indexed
		last = day(u.Add(-time.Nanosecond))
	}
	return d <= last
}

// takesHour reports whether a Parquet part of hour (0-23) of day d may
// hold such a record.
func (b *scanBound) takesHour(d string, hour int) bool {
	if b.until.IsZero() {
		return true
	}
	start, err := time.Parse(dayFormat, d)
	if err != nil {
		return false
	}
	return start.Add(time.Duration(hour) * time.Hour).Before(b.until)
}

func (l *lookup) scanBound(ctx context.Context) (*scanBound, error) {
	if l.bound != nil {
		return l.bound, nil
	}
	b := &scanBound{from: day(l.f.now().Add(-l.f.lookBack))}
	_, _, err := l.s.Get(ctx, IndexCompleteKey(l.f.prefix))
	switch {
	case err == nil:
		b.none = true
	case !errors.Is(err, objstore.ErrNotFound):
		return nil, fmt.Errorf("history: reading %s: %w", IndexCompleteKey(l.f.prefix), err)
	}
	if !b.none {
		data, _, err := l.s.Get(ctx, IndexSinceKey(l.f.prefix))
		switch {
		case err == nil:
			if t, perr := time.Parse(time.RFC3339Nano, string(data)); perr == nil {
				b.until = t
			}
		case !errors.Is(err, objstore.ErrNotFound):
			return nil, fmt.Errorf("history: reading %s: %w", IndexSinceKey(l.f.prefix), err)
		}
	}
	l.bound = b
	return b, nil
}

// scanDays returns the days (YYYY-MM-DD) with records under runs/ or
// runs/compact/ that the scan bound takes, newest first.
func (l *lookup) scanDays(ctx context.Context) ([]string, error) {
	b, err := l.scanBound(ctx)
	if err != nil || b.none {
		return nil, err
	}
	days, err := recordDays(ctx, l.s, l.f.prefix)
	if err != nil {
		return nil, err
	}
	out := days[:0]
	for _, d := range days {
		if b.takesDay(d) {
			out = append(out, d)
		}
	}
	return out, nil
}

// recordDays returns every day with records under runs/ or runs/compact/,
// newest first.
func recordDays(ctx context.Context, s objstore.Store, prefix string) ([]string, error) {
	seen := map[string]bool{}
	for _, dir := range []string{historyDir(prefix) + "runs/", historyDir(prefix) + "runs/compact/"} {
		names, err := s.ListDirs(ctx, dir)
		if err != nil {
			return nil, fmt.Errorf("history: listing %s: %w", dir, err)
		}
		for _, n := range names {
			d, ok := strings.CutPrefix(strings.TrimSuffix(n, "/"), "day=")
			if _, err := time.Parse(dayFormat, d); ok && err == nil {
				seen[d] = true
			}
		}
	}
	days := make([]string, 0, len(seen))
	for d := range seen {
		days = append(days, d)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(days)))
	return days, nil
}

// keyNanos is the recordedAt a run record's key names.
func keyNanos(key string) (time.Time, bool) {
	name := key[strings.LastIndex(key, "/")+1:]
	digits, ok := strings.CutSuffix(name, ".json")
	n, err := strconv.ParseInt(digits, 10, 64)
	if !ok || len(digits) != nanosDigits || err != nil {
		return time.Time{}, false
	}
	return time.Unix(0, n).UTC(), true
}

// dayParts calls fn with the records of the Parquet parts of day d whose
// hour the bound takes, recorded before the bound.
func (l *lookup) dayParts(ctx context.Context, d string, fn func(Record)) error {
	b := l.bound
	dir := historyDir(l.f.prefix) + "runs/compact/day=" + d + "/"
	objs, err := l.s.List(ctx, dir)
	if err != nil {
		return fmt.Errorf("history: listing %s: %w", dir, err)
	}
	hours := map[int]bool{}
	for _, o := range objs {
		var h int
		if _, err := fmt.Sscanf(strings.TrimPrefix(o.Key, dir), "hour=%02d-", &h); err == nil && b.takesHour(d, h) {
			hours[h] = true
		}
	}
	for h := range hours {
		err := l.parts(ctx, fmt.Sprintf("%shour=%02d-part-", dir, h), func(r Record) {
			if b.takes(r.RecordedAt) {
				fn(r)
			}
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// scanUID finds uid's newest full record by scanning the days.
func (l *lookup) scanUID(ctx context.Context, uid string) (*Record, error) {
	days, err := l.scanDays(ctx)
	if err != nil {
		return nil, err
	}
	for _, d := range days {
		var best *Record
		keep := func(r Record) {
			if r.UID == uid && r.Full && (best == nil || r.RecordedAt.After(best.RecordedAt)) {
				best = &r
			}
		}
		dir := historyDir(l.f.prefix) + "runs/day=" + d + "/" + uid + "/"
		objs, err := l.s.List(ctx, dir)
		if err != nil {
			return nil, fmt.Errorf("history: listing %s: %w", dir, err)
		}
		for i := len(objs) - 1; i >= 0; i-- { // newest first: the first full one is the day's newest
			if t, ok := keyNanos(objs[i].Key); !ok || !l.bound.takes(t) {
				continue
			}
			r, err := l.readRecord(ctx, objs[i].Key)
			if err != nil {
				return nil, err
			}
			if r != nil && r.Full {
				keep(*r)
				break
			}
		}
		if err := l.dayParts(ctx, d, keep); err != nil {
			return nil, err
		}
		if best != nil {
			return best, nil
		}
	}
	return nil, nil
}

// scanName finds the newest full record of the run named name in ns
// created last, by scanning the days for the newest one where the name
// appears.
func (l *lookup) scanName(ctx context.Context, ns, name string) (*Record, error) {
	days, err := l.scanDays(ctx)
	if err != nil {
		return nil, err
	}
	for _, d := range days {
		createdAt := map[string]time.Time{}
		match := func(r Record) {
			if r.Namespace != ns || r.Name != name {
				return
			}
			if cur, ok := createdAt[r.UID]; !ok || created(&r).After(cur) {
				createdAt[r.UID] = created(&r)
			}
		}
		dir := historyDir(l.f.prefix) + "runs/day=" + d + "/"
		objs, err := l.s.List(ctx, dir)
		if err != nil {
			return nil, fmt.Errorf("history: listing %s: %w", dir, err)
		}
		// One record per run: the newest of the day the bound takes.
		newest := map[string]string{}
		var order []string
		for _, o := range objs {
			uid, _, _ := strings.Cut(strings.TrimPrefix(o.Key, dir), "/")
			if t, ok := keyNanos(o.Key); !ok || !l.bound.takes(t) {
				continue
			}
			if _, seen := newest[uid]; !seen {
				order = append(order, uid)
			}
			newest[uid] = o.Key
		}
		for _, uid := range order {
			r, err := l.readRecord(ctx, newest[uid])
			if err != nil {
				return nil, err
			}
			if r != nil {
				match(*r)
			}
		}
		if err := l.dayParts(ctx, d, match); err != nil {
			return nil, err
		}
		uids := make([]string, 0, len(createdAt))
		for uid := range createdAt {
			uids = append(uids, uid)
		}
		sort.Slice(uids, func(i, j int) bool {
			if !createdAt[uids[i]].Equal(createdAt[uids[j]]) {
				return createdAt[uids[i]].After(createdAt[uids[j]])
			}
			return uids[i] > uids[j]
		})
		for _, uid := range uids {
			r, err := l.fullByUID(ctx, uid)
			if err != nil {
				return nil, err
			}
			if r != nil && r.Namespace == ns {
				return r, nil
			}
		}
	}
	return nil, nil
}

// readRecord reads the JSON record at key; nil when it is gone (compacted
// meanwhile) or does not decode.
func (l *lookup) readRecord(ctx context.Context, key string) (*Record, error) {
	return readJSONRecord(ctx, l.s, key)
}

func readJSONRecord(ctx context.Context, s objstore.Store, key string) (*Record, error) {
	data, _, err := s.Get(ctx, key)
	if errors.Is(err, objstore.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("history: reading %s: %w", key, err)
	}
	var r Record
	if json.Unmarshal(data, &r) != nil {
		return nil, nil
	}
	return &r, nil
}

// countedStore is a store whose reads (GET, HEAD, LIST, page or folder
// listings) are counted down from left; past it each fails with
// ErrBudget.
type countedStore struct {
	objstore.Store
	left atomic.Int64
}

func (s *countedStore) spend() error {
	if s.left.Add(-1) < 0 {
		return ErrBudget
	}
	return nil
}

func (s *countedStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if err := s.spend(); err != nil {
		return nil, 0, err
	}
	return s.Store.Get(ctx, key)
}

func (s *countedStore) Head(ctx context.Context, key string) (int64, uint32, error) {
	if err := s.spend(); err != nil {
		return 0, 0, err
	}
	return s.Store.Head(ctx, key)
}

func (s *countedStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	if err := s.spend(); err != nil {
		return nil, err
	}
	return s.Store.List(ctx, prefix)
}

func (s *countedStore) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	if err := s.spend(); err != nil {
		return err
	}
	return s.Store.ListPages(ctx, prefix, after, fn)
}

func (s *countedStore) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	if err := s.spend(); err != nil {
		return nil, err
	}
	return s.Store.ListDirs(ctx, prefix)
}

// Backfill indexes the full records written before the index existed
// (Writer.PutRun indexes every record it writes), then writes the index's
// complete object, after which a Finder scans nothing. It reads every
// day's JSON records and Parquet parts once (the JSON listed and read
// first, then the parts: a compaction writes its part before it deletes
// the JSON, so a record compacted meanwhile is in one or the other), and
// writes entries create-only, so a pass cut short is finished by the next
// one. Nothing when the complete object exists. Records a coordinator of
// an older version writes after it (during a rolling upgrade) are not
// indexed. The coordinator runs it once, in the replica that compacts.
func Backfill(ctx context.Context, s objstore.Store, prefix string) error {
	_, _, err := s.Get(ctx, IndexCompleteKey(prefix))
	switch {
	case err == nil:
		return nil
	case !errors.Is(err, objstore.ErrNotFound):
		return fmt.Errorf("history: reading %s: %w", IndexCompleteKey(prefix), err)
	}
	w := NewWriter(s, prefix, "backfill")
	days, err := recordDays(ctx, s, prefix)
	if err != nil {
		return err
	}
	var errs []error
	index := func(r Record) {
		if r.Full && pathElement("uid", r.UID) == nil && r.RecordedAt.UnixNano() > 0 {
			if err := w.index(ctx, r); err != nil {
				errs = append(errs, err)
			}
		}
	}
	for _, d := range days {
		dir := historyDir(prefix) + "runs/day=" + d + "/"
		objs, err := s.List(ctx, dir)
		if err != nil {
			return fmt.Errorf("history: listing %s: %w", dir, err)
		}
		for _, o := range objs {
			r, err := readJSONRecord(ctx, s, o.Key)
			if err != nil {
				return err
			}
			if r != nil {
				index(*r)
			}
		}
		if err := readParts(ctx, s, historyDir(prefix)+"runs/compact/day="+d+"/", index); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	body := []byte(time.Now().UTC().Format(time.RFC3339Nano))
	if err := s.PutIfAbsent(ctx, IndexCompleteKey(prefix), body, wire.CRC32C(body)); err != nil && !errors.Is(err, objstore.ErrExists) {
		return fmt.Errorf("history: writing %s: %w", IndexCompleteKey(prefix), err)
	}
	return nil
}
