package history

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// newTestFinder is a Finder of s under "p" whose clock reads now.
func newTestFinder(s objstore.Store, lookBack time.Duration, now time.Time) *Finder {
	f := NewFinder(s, "p", lookBack)
	f.now = func() time.Time { return now }
	return f
}

// putRaw writes r under its key without the writer: a record of a
// coordinator that kept no index.
func putRaw(t *testing.T, s objstore.Store, r Record) {
	t.Helper()
	data, err := json.Marshal(r)
	require.NoError(t, err)
	require.NoError(t, s.PutIfAbsent(t.Context(), RunKey("p", r), data, wire.CRC32C(data)))
}

func resolvedIDs(r *Record) []string {
	var out []string
	for _, n := range r.Resolved {
		out = append(out, n.ID)
	}
	return out
}

// TestFinderByUID: the newest full record of a uid, through the index,
// whether the record is still JSON or compacted into Parquet; a slim
// record newer than it does not count; a uid of another namespace is
// not found.
func TestFinderByUID(t *testing.T) {
	s := objstore.NewMem()
	at := compactHour.Add(10 * time.Minute)
	first := fullRecord("u1", at, PhasePending)
	first.Resolved = nil
	newest := fullRecord("u1", at.Add(time.Minute), PhaseRunning)
	newest.Resolved = []v1alpha1.ResolvedNode{{ID: "a"}, {ID: "b"}}
	slim := slimRecord("u1", at.Add(2*time.Minute), PhaseSucceeded)
	putRecords(t, s, first, newest, slim, fullRecord("u2", at, PhaseRunning))
	require.NotEmpty(t, keysUnder(t, s, "index/uid/u1/"))

	f := newTestFinder(s, 0, compactHour.Add(24*time.Hour))
	got, err := f.FullByUID(t.Context(), "ns", "u1")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.True(t, got.Full)
	require.Equal(t, []string{"a", "b"}, resolvedIDs(got))
	require.True(t, got.RecordedAt.Equal(newest.RecordedAt))

	got, err = f.FullByUID(t.Context(), "other", "u1")
	require.NoError(t, err)
	require.Nil(t, got, "another namespace's run")
	got, err = f.FullByUID(t.Context(), "ns", "u9")
	require.NoError(t, err)
	require.Nil(t, got)

	// Compacted: the JSON is gone, the Parquet holds the record.
	require.NoError(t, Compact(t.Context(), s, "p", compactHour))
	require.Empty(t, keysUnder(t, s, "runs/day=2026-12-09/"))
	got, err = f.FullByUID(t.Context(), "ns", "u1")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, []string{"a", "b"}, resolvedIDs(got))
}

// TestFinderByName: the newest full record of the run of that name in
// that namespace with the greatest createdAt: a name reused by a later run
// finds the later one.
func TestFinderByName(t *testing.T) {
	s := objstore.NewMem()
	at := compactHour.Add(10 * time.Minute)
	old := fullRecord("u1", at, PhaseSucceeded)
	old.Name = "job"
	later := fullRecord("u2", at.Add(5*time.Minute), PhaseRunning)
	later.Name = "job"
	later.Resolved = []v1alpha1.ResolvedNode{{ID: "z"}}
	// The old run's last record comes after the later run was created.
	oldEnd := fullRecord("u1", at.Add(6*time.Minute), PhaseSucceeded)
	oldEnd.Name, oldEnd.CreatedAt = "job", old.CreatedAt
	other := fullRecord("u3", at.Add(9*time.Minute), PhaseRunning)
	other.Name, other.Namespace = "job", "elsewhere"
	putRecords(t, s, old, later, oldEnd, other)

	f := newTestFinder(s, 0, compactHour.Add(24*time.Hour))
	got, err := f.FullByName(t.Context(), "ns", "job")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, "u2", got.UID)
	require.Equal(t, []string{"z"}, resolvedIDs(got))
	got, err = f.FullByName(t.Context(), "elsewhere", "job")
	require.NoError(t, err)
	require.Equal(t, "u3", got.UID)
	got, err = f.FullByName(t.Context(), "ns", "nope")
	require.NoError(t, err)
	require.Nil(t, got)

	// Two runs of one name created in the same second (creationTimestamp
	// has whole seconds): the one recorded last.
	a := fullRecord("ub", at, PhaseSucceeded)
	b := fullRecord("ua", at.Add(time.Minute), PhaseRunning)
	a.Name, b.Name, b.CreatedAt = "same", "same", a.CreatedAt
	putRecords(t, s, b, a)
	got, err = f.FullByName(t.Context(), "ns", "same")
	require.NoError(t, err)
	require.Equal(t, "ua", got.UID, "not the greater uid")
}

// TestFinderScansWithoutIndex: records no index names (written before the
// index existed) are found by scanning the day folders newest first, JSON
// and Parquet, back to the look-back; days after the index began are not
// scanned.
func TestFinderScansWithoutIndex(t *testing.T) {
	s := objstore.NewMem()
	day1 := compactHour.Add(-48 * time.Hour) // 2026-12-07
	old := fullRecord("u1", day1, PhaseSucceeded)
	old.Name = "job"
	putRaw(t, s, old)
	putRaw(t, s, slimRecord("u1", day1.Add(time.Minute), PhaseSucceeded))
	compacted := fullRecord("u2", compactHour.Add(time.Minute), PhaseRunning)
	compacted.Name = "job"
	compacted.Resolved = []v1alpha1.ResolvedNode{{ID: "c"}}
	putRaw(t, s, compacted)
	require.NoError(t, Compact(t.Context(), s, "p", compactHour))
	require.Empty(t, keysUnder(t, s, "runs/day=2026-12-09/"))
	require.Empty(t, keysUnder(t, s, "index/"))

	now := compactHour.Add(24 * time.Hour)
	f := newTestFinder(s, 0, now)
	got, err := f.FullByUID(t.Context(), "ns", "u1")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.True(t, got.Full)
	require.True(t, got.RecordedAt.Equal(day1))
	got, err = f.FullByUID(t.Context(), "ns", "u2")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, []string{"c"}, resolvedIDs(got))
	got, err = f.FullByName(t.Context(), "ns", "job")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, "u2", got.UID, "the newest run of the name")
	got, err = f.FullByUID(t.Context(), "elsewhere", "u1")
	require.NoError(t, err)
	require.Nil(t, got)

	// The look-back bounds the scan: 2 days back from now reach 12-08 and
	// later only.
	short := newTestFinder(s, 2*24*time.Hour, now)
	got, err = short.FullByUID(t.Context(), "ns", "u1")
	require.NoError(t, err)
	require.Nil(t, got, "beyond the look-back")
	got, err = short.FullByUID(t.Context(), "ns", "u2")
	require.NoError(t, err)
	require.NotNil(t, got)

	// Once the index began (its first record written on 12-08 by the
	// writer's clock), days
	// after it are not scanned: a record put there without the index is
	// not found, one of before it is.
	indexed := fullRecord("u5", day1.Add(24*time.Hour), PhaseRunning)
	w := NewWriter(s, "p", "c")
	w.now = func() time.Time { return day1.Add(24 * time.Hour) }
	require.NoError(t, w.PutRun(t.Context(), indexed))
	late := fullRecord("u6", compactHour.Add(25*time.Hour), PhaseRunning)
	putRaw(t, s, late)
	f = newTestFinder(s, 0, now.Add(24*time.Hour))
	got, err = f.FullByUID(t.Context(), "ns", "u6")
	require.NoError(t, err)
	require.Nil(t, got, "a day after the index began is not scanned")
	got, err = f.FullByUID(t.Context(), "ns", "u1")
	require.NoError(t, err)
	require.NotNil(t, got)
	got, err = f.FullByUID(t.Context(), "ns", "u5")
	require.NoError(t, err)
	require.NotNil(t, got, "found by its index")
}

// callStore counts the reads of a store, and records the folder listings
// and the prefixes listed.
type callStore struct {
	objstore.Store
	calls  int
	dirs   int
	listed []string
}

func (s *callStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	s.calls++
	return s.Store.Get(ctx, key)
}

func (s *callStore) List(ctx context.Context, p string) ([]objstore.ObjectInfo, error) {
	s.calls++
	s.listed = append(s.listed, p)
	return s.Store.List(ctx, p)
}

func (s *callStore) ListDirs(ctx context.Context, p string) ([]string, error) {
	s.calls++
	s.dirs++
	return s.Store.ListDirs(ctx, p)
}

const (
	uidA = "11111111-1111-1111-1111-111111111111"
	uidB = "22222222-2222-2222-2222-222222222222"
)

// TestFinderFindAsksBothIndexesFirst: a run the index names is found by
// UID or by name without any scan, a name that has the form of a UID
// included; only a string of the form of a UID is taken for one; once
// Backfill completed the index, an unknown name scans nothing.
func TestFinderFindAsksBothIndexesFirst(t *testing.T) {
	mem := objstore.NewMem()
	at := compactHour.Add(10 * time.Minute)
	a := fullRecord(uidA, at, PhaseRunning)
	a.Name = "job"
	named := fullRecord(uidB, at, PhaseRunning)
	named.Name = "33333333-3333-3333-3333-333333333333" // a name of the form of a UID
	putRecords(t, mem, a, named)
	s := &callStore{Store: mem}
	f := newTestFinder(s, 0, compactHour.Add(24*time.Hour))

	got, err := f.Find(t.Context(), "ns", uidA)
	require.NoError(t, err)
	require.Equal(t, uidA, got.UID)
	got, err = f.Find(t.Context(), "ns", "job")
	require.NoError(t, err)
	require.Equal(t, uidA, got.UID)
	got, err = f.Find(t.Context(), "ns", named.Name)
	require.NoError(t, err)
	require.Equal(t, uidB, got.UID)
	require.Zero(t, s.dirs, "no scan")
	for _, p := range s.listed {
		require.NotContains(t, p, "index/uid/job/", "a name not of the form of a UID is not taken for one")
	}
	got, err = f.Find(t.Context(), "elsewhere", uidA)
	require.NoError(t, err)
	require.Nil(t, got)

	require.NoError(t, Backfill(t.Context(), mem, "p"))
	s.dirs, s.calls = 0, 0
	got, err = f.Find(t.Context(), "ns", "unknown")
	require.NoError(t, err)
	require.Nil(t, got)
	require.Zero(t, s.dirs, "a complete index is not scanned")
	require.LessOrEqual(t, s.calls, 3)
}

// TestFinderSinceIsExact: the scan takes the records recorded before the
// instant the index began, and none from then on; a day it began at
// midnight is not listed at all.
func TestFinderSinceIsExact(t *testing.T) {
	mem := objstore.NewMem()
	since := compactHour.Add(3 * time.Hour) // 2026-12-09 10:00
	w := NewWriter(mem, "p", "c")
	w.now = func() time.Time { return since }
	require.NoError(t, w.PutRun(t.Context(), fullRecord("indexed", since, PhaseRunning)))
	before := fullRecord("before", since.Add(-time.Hour), PhaseRunning)
	after := fullRecord("after", since.Add(time.Hour), PhaseRunning)
	putRaw(t, mem, before)
	putRaw(t, mem, after)
	f := newTestFinder(mem, 0, since.Add(24*time.Hour))
	got, err := f.FullByUID(t.Context(), "ns", "before")
	require.NoError(t, err)
	require.NotNil(t, got)
	got, err = f.FullByUID(t.Context(), "ns", "after")
	require.NoError(t, err)
	require.Nil(t, got, "recorded after the index began: its entries would be there")
	got, err = f.FullByName(t.Context(), "ns", "r-after")
	require.NoError(t, err)
	require.Nil(t, got)

	// Begun at midnight: that day is not listed.
	mem = objstore.NewMem()
	midnight := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	w = NewWriter(mem, "p", "c")
	w.now = func() time.Time { return midnight }
	require.NoError(t, w.PutRun(t.Context(), fullRecord("indexed", midnight.Add(time.Hour), PhaseRunning)))
	putRaw(t, mem, fullRecord("late", midnight.Add(2*time.Hour), PhaseRunning))
	putRaw(t, mem, fullRecord("early", midnight.Add(-time.Hour), PhaseRunning))
	s := &callStore{Store: mem}
	f = newTestFinder(s, 0, midnight.Add(24*time.Hour))
	got, err = f.FullByUID(t.Context(), "ns", "early")
	require.NoError(t, err)
	require.NotNil(t, got)
	got, err = f.FullByUID(t.Context(), "ns", "late")
	require.NoError(t, err)
	require.Nil(t, got)
	for _, p := range s.listed {
		require.NotContains(t, p, "day=2026-12-09", "the day the index began at midnight is not listed")
	}
}

// TestFinderBudget: a lookup that would need more store calls than its
// budget fails with ErrBudget, never a "not found".
func TestFinderBudget(t *testing.T) {
	mem := objstore.NewMem()
	for i := range 30 {
		putRaw(t, mem, fullRecord(fmt.Sprintf("u%02d", i), compactHour.Add(-time.Duration(i)*24*time.Hour), PhaseRunning))
	}
	f := newTestFinder(mem, 0, compactHour.Add(24*time.Hour))
	f.maxCalls = 10
	_, err := f.Find(t.Context(), "ns", "nobody")
	require.ErrorIs(t, err, ErrBudget)
	_, err = f.FullByUID(t.Context(), "ns", "u29")
	require.ErrorIs(t, err, ErrBudget)
	f.maxCalls = DefaultMaxCalls
	got, err := f.FullByUID(t.Context(), "ns", "u29")
	require.NoError(t, err)
	require.NotNil(t, got)
}

// TestBackfill: records written without the index, as JSON or compacted,
// get their entries; the index is then complete, and Find reads them by
// the index alone. A second Backfill does nothing.
func TestBackfill(t *testing.T) {
	mem := objstore.NewMem()
	old := fullRecord(uidA, compactHour.Add(-48*time.Hour), PhaseSucceeded)
	old.Name = "old"
	compacted := fullRecord(uidB, compactHour.Add(time.Minute), PhaseRunning)
	compacted.Name = "comp"
	putRaw(t, mem, old)
	putRaw(t, mem, slimRecord(uidA, old.RecordedAt.Add(time.Minute), PhaseSucceeded))
	putRaw(t, mem, compacted)
	require.NoError(t, Compact(t.Context(), mem, "p", compactHour))
	require.Empty(t, keysUnder(t, mem, "index/"))

	require.NoError(t, Backfill(t.Context(), mem, "p"))
	require.NotEmpty(t, keysUnder(t, mem, "index/uid/"+uidA+"/"))
	require.NotEmpty(t, keysUnder(t, mem, "index/name/ns/comp/"))
	require.NotEmpty(t, keysUnder(t, mem, "index/complete"))
	s := &callStore{Store: mem}
	f := newTestFinder(s, 0, compactHour.Add(24*time.Hour))
	for _, q := range []struct{ key, uid string }{{uidA, uidA}, {"old", uidA}, {uidB, uidB}, {"comp", uidB}} {
		got, err := f.Find(t.Context(), "ns", q.key)
		require.NoError(t, err)
		require.NotNil(t, got, q.key)
		require.Equal(t, q.uid, got.UID)
	}
	require.Zero(t, s.dirs)

	s.calls = 0
	require.NoError(t, Backfill(t.Context(), s, "p"))
	require.Equal(t, 1, s.calls, "a complete index: one read")
}
