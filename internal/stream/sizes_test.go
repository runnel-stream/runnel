package stream

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
)

func TestAppendWithin(t *testing.T) {
	const limit = 3 * minBuffer
	var b, want []byte
	for i := 0; len(b) < limit; i++ {
		p := bytes.Repeat([]byte{byte(i)}, min(7001, limit-len(b)))
		b, want = AppendWithin(b, p, limit), append(want, p...)
		require.LessOrEqual(t, cap(b), limit)
	}
	require.Equal(t, want, b)
	require.Len(t, AppendWithin(b, []byte{1}, limit), limit+1, "content is never cut")
	require.Equal(t, []byte("ab"), AppendWithin([]byte("a"), []byte("b"), 0))
}

// gatedStore holds every segment PUT until gate is closed or fed.
type gatedStore struct {
	objstore.Store
	gate chan struct{}
}

func (g gatedStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if len(data) > 1000 {
		select {
		case <-g.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return g.Store.PutIfAbsent(ctx, key, data, crc)
}

// TestSetSizes: a Log made small keeps what is buffered and being written
// until it is durable, and is within its sizes then; the stream's content is
// the same, in smaller segments.
func TestSetSizes(t *testing.T) {
	ctx := context.Background()
	const kib = 1 << 10
	full, small := Sizes{Segment: 400 * kib, Buffer: 800 * kib}, Sizes{Segment: 100 * kib, Buffer: 200 * kib}
	gate := make(chan struct{})
	k := Key{Namespace: "ns", RunUID: "run", Node: "n", Port: "out"}
	cache := segcache.New(0, nil)
	l, err := Open(ctx, gatedStore{objstore.NewMem(), gate}, "p", k, ModeReplay,
		Options{SegmentBytes: 400 * kib, SegmentAge: time.Hour, Cache: cache})
	require.NoError(t, err)
	defer l.Close()
	require.NoError(t, l.StartEpoch(ctx, 1, 0))
	l.SetSizes(full)
	data := make([]byte, 780*kib)
	for i := range data {
		data[i] = byte(i * 31 >> 7)
	}
	for off := 0; off < len(data); off += 10 * kib {
		require.NoError(t, l.Append(uint64(off), data[off:off+10*kib]))
	}
	require.True(t, l.Within(full))
	l.SetSizes(small)
	require.False(t, l.Within(small), "the bytes buffered are still there")
	close(gate)
	require.NoError(t, l.Flush(ctx))
	require.EqualValues(t, len(data), l.Durable())
	require.True(t, l.Within(small))
	require.NoError(t, l.Seal(ctx))
	var got []byte
	for len(got) < len(data) {
		b, err := l.ReadAt(ctx, uint64(len(got)), 64*kib)
		require.NoError(t, err)
		got = append(got, b...)
	}
	require.Equal(t, data, got)
}

// TestReserveAhead: a segment is fetched ahead only while there is memory for
// it, which is given back exactly once however the reader lets go of it.
func TestReserveAhead(t *testing.T) {
	ctx := context.Background()
	store := objstore.NewMem()
	k := Key{Namespace: "ns", RunUID: "run", Node: "n", Port: "out"}
	w, err := Open(ctx, store, "p", k, ModeReplay, Options{SegmentBytes: 1000, SegmentAge: time.Hour})
	require.NoError(t, err)
	require.NoError(t, w.StartEpoch(ctx, 1, 0))
	data := bytes.Repeat([]byte("0123456789"), 1000)
	require.NoError(t, w.Append(0, data))
	require.NoError(t, w.Seal(ctx))
	require.NoError(t, w.Close())

	for name, leave := range map[string]func(l *Log, r Reader, back func()){
		"moved on": func(l *Log, r Reader, back func()) {
			b, err := r.ReadAt(ctx, 1000, 10)
			require.NoError(t, err)
			require.Equal(t, data[1000:1010], b)
		},
		"asked back":    func(l *Log, r Reader, back func()) { back(); back() },
		"reader closed": func(l *Log, r Reader, back func()) { r.Close() },
		"log closed":    func(l *Log, r Reader, back func()) { require.NoError(t, l.Close()) },
	} {
		t.Run(name, func(t *testing.T) {
			room, held, fetched, released := true, 0, 0, 0
			var back func()
			l, err := Open(ctx, store, "p", k, ModeReplay, Options{SegmentBytes: 1000, Cache: segcache.New(5000, nil),
				ReserveAhead: func(n int64, b func()) (func(), func(), bool) { // with the Log's lock held
					require.EqualValues(t, 1000, n)
					if !room {
						return nil, nil, false
					}
					held++
					back = b
					return func() { fetched++ }, func() { released++ }, true
				}})
			require.NoError(t, err)
			defer l.Close()
			r := l.NewReader()
			_, err = r.ReadAt(ctx, 0, 900)
			require.NoError(t, err)
			l.mu.Lock()
			require.Equal(t, []int{1, 0}, []int{held, released})
			room = false
			b := back
			l.mu.Unlock()
			leave(l, r, b)
			require.Eventually(t, func() bool {
				l.mu.Lock()
				defer l.mu.Unlock()
				return released == 1
			}, 5*time.Second, time.Millisecond)
			if name == "asked back" {
				// Without room every segment is still read, one at a time.
				for off := 1000; off < len(data); off += 500 {
					b, err := r.ReadAt(ctx, uint64(off), 500)
					require.NoError(t, err)
					require.Equal(t, data[off:off+500], b)
				}
			}
			require.Equal(t, 1, held)
			l.mu.Lock()
			defer l.mu.Unlock()
			require.Equal(t, 1, fetched)
		})
	}
}

// lostReplyStore stores a segment and loses the reply, while lose is set: the
// PUT returns when its ctx ends.
type lostReplyStore struct {
	objstore.Store
	lose atomic.Bool
}

func (s *lostReplyStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	err := s.Store.PutIfAbsent(ctx, key, data, crc)
	if len(data) > 1000 && s.lose.Load() {
		<-ctx.Done()
		return ctx.Err()
	}
	return err
}

// TestResizeAfterLostReply: a segment whose PUT landed without a reply keeps
// its content when the sizes, or the bytes buffered, change before the next
// flush: the Log is not fenced by its own object.
func TestResizeAfterLostReply(t *testing.T) {
	const kib = 1 << 10
	full, small := Sizes{Segment: 400 * kib, Buffer: 800 * kib}, Sizes{Segment: 100 * kib, Buffer: 200 * kib}
	data := make([]byte, 780*kib)
	for i := range data {
		data[i] = byte(i * 31 >> 7)
	}
	for name, tc := range map[string]struct {
		before, after Sizes
		first         int // buffered when the reply is lost
		lens          []uint64
	}{
		"shrunk":     {full, small, 780 * kib, []uint64{400 * kib, 100 * kib, 100 * kib, 100 * kib, 80 * kib}},
		"grown":      {small, full, 150 * kib, []uint64{100 * kib, 400 * kib, 280 * kib}},
		"more bytes": {full, full, 50 * kib, []uint64{50 * kib, 400 * kib, 330 * kib}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := &lostReplyStore{Store: objstore.NewMem()}
			k := Key{Namespace: "ns", RunUID: "run", Node: "n", Port: "out"}
			l, err := Open(ctx, store, "p", k, ModeReplay, Options{SegmentBytes: 400 * kib, SegmentAge: time.Hour})
			require.NoError(t, err)
			defer l.Close()
			require.NoError(t, l.StartEpoch(ctx, 1, 0))
			l.SetSizes(tc.before)
			store.lose.Store(true)
			// Held, so that only the Flush below writes.
			require.NoError(t, l.acquire(ctx))
			for off := 0; off < tc.first; off += 10 * kib {
				require.NoError(t, l.Append(uint64(off), data[off:off+10*kib]))
			}
			short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			defer cancel()
			require.ErrorIs(t, l.flushHeld(short, true), context.DeadlineExceeded)
			store.lose.Store(false)

			l.SetSizes(tc.after)
			assert.False(t, l.Within(Sizes{Segment: 10 * kib, Buffer: 800 * kib}), "the piece will be copied again")
			for off := tc.first; off < len(data); off += 10 * kib {
				require.NoError(t, l.Append(uint64(off), data[off:off+10*kib]))
			}
			require.NoError(t, l.flushHeld(ctx, true))
			l.releaseToken()
			require.True(t, l.Within(tc.after))
			require.NoError(t, l.Seal(ctx))
			var lens []uint64
			for _, s := range l.segs {
				lens = append(lens, s.Len)
			}
			require.Equal(t, tc.lens, lens)
			var got []byte
			for len(got) < len(data) {
				b, err := l.ReadAt(ctx, uint64(len(got)), 64*kib)
				require.NoError(t, err)
				got = append(got, b...)
			}
			require.Equal(t, data, got)
		})
	}
}
