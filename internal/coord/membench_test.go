package coord

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// latentStore is a Mem that answers as an object store does: every call takes
// latency and the time the body needs at rate bytes a second. stored is what
// it keeps, for the heap measure to leave out.
type latentStore struct {
	*objstore.Mem
	latency time.Duration
	rate    float64
	stored  atomic.Int64
	puts    atomic.Int64
	gets    atomic.Int64
}

func (s *latentStore) wait(n int) {
	time.Sleep(s.latency + time.Duration(float64(n)/s.rate*float64(time.Second)))
}

func (s *latentStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	s.wait(len(data))
	s.puts.Add(1)
	err := s.Mem.PutIfAbsent(ctx, key, data, crc)
	if err == nil {
		s.stored.Add(int64(len(data)))
	}
	return err
}

func (s *latentStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	data, crc, err := s.Mem.Get(ctx, key)
	s.gets.Add(1)
	s.wait(len(data))
	return data, crc, err
}

// TestMemoryMeasure reports the throughput and the live heap of streams
// with one writer and one reader each, over a store with the latency of a
// real one. It asserts nothing and runs only with RUNNEL_MEMORY_MEASURE set:
//
//	RUNNEL_MEMORY_MEASURE=1 go test ./internal/coord/ -run TestMemoryMeasure -v
func TestMemoryMeasure(t *testing.T) {
	if os.Getenv("RUNNEL_MEMORY_MEASURE") == "" {
		t.Skip("RUNNEL_MEMORY_MEASURE is not set")
	}
	// Nothing to lend: what the reservation alone gives a stream.
	for _, heap := range []bool{false, true} {
		measureStreams(t, "no loan, 64 KiB frames", Config{}.StreamBytes()+Config{}.ReaderBytes()+2*Config{}.SessionBytes(), 64<<20, 1, 64<<10, 128<<20, "live", heap)
	}
	for _, limit := range []int64{2 << 30, 512 << 20} {
		cache := int64(256 << 20)
		if limit < 1<<30 {
			cache = 64 << 20
		}
		for _, c := range []struct {
			name    string
			streams int
			frame   int
			bytes   int // per stream
			reader  string
		}{
			{"200 B frames", 1, 200, 64 << 20, "live"},
			{"64 KiB frames", 1, 64 << 10, 512 << 20, "live"},
			{"256 KiB frames (large records)", 1, 256 << 10, 512 << 20, "live"},
			{"256 KiB frames, no reader", 1, 256 << 10, 512 << 20, ""},
			{"256 KiB frames, reader starts after", 1, 256 << 10, 512 << 20, "after"},
			{"9 streams, 64 KiB frames", 9, 64 << 10, 96 << 20, "live"},
		} {
			for _, heap := range []bool{false, true} {
				measureStreams(t, fmt.Sprintf("limit %d MiB, %s", limit>>20, c.name), RunBudget(limit, cache), cache, c.streams, c.frame, c.bytes, c.reader, heap)
			}
		}
	}
}

func measureStreams(t *testing.T, name string, budget, cache int64, streams, frame, total int, reader string, heap bool) {
	store := &latentStore{Mem: objstore.NewMem(), latency: 40 * time.Millisecond, rate: 250e6}
	t.Run(name, func(t *testing.T) {
		if heap {
			name += " [heap]"
		}
		nodes := []NodeSpec{}
		for i := range streams {
			src := fmt.Sprintf("src%d", i)
			nodes = append(nodes, NodeSpec{ID: src, Mode: stream.ModeReplay, Outputs: []string{"output"}})
			if reader != "" {
				nodes = append(nodes, NodeSpec{ID: fmt.Sprintf("sink%d", i), Mode: stream.ModeReplay, Input: &EdgeRef{Node: src, Port: "output"}})
			}
		}
		e := newTestEnv(t, nodes, func(c *Config) {
			c.Store = store
			c.Segment = stream.Options{}
			c.RunBudget = budget
			c.Cache = segcache.New(cache, nil)
			c.Sleep = nil
		})
		live := func() int64 {
			var m runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&m)
			return int64(m.HeapAlloc) - store.stored.Load() - e.srv.cfg.Cache.Bytes()
		}
		base := live()
		stop, sampled := make(chan struct{}), make(chan int64)
		go func() {
			var peak int64
			for heap {
				select {
				case <-stop:
					sampled <- peak
					return
				case <-time.After(5 * time.Millisecond):
					// With what the clients and the store hold of a frame or
					// an object at that moment, and the garbage made during
					// the collection: to compare versions, not to check the
					// bound (TestHoldsWhatIsReserved does).
					peak = max(peak, live()-base)
				}
			}
			<-stop
			sampled <- 0
		}()
		began := time.Now()
		var wg sync.WaitGroup
		for i := range streams {
			wg.Go(func() { benchWriter(t, e.addr, fmt.Sprintf("src%d", i), frame, total) })
			if reader == "live" {
				wg.Go(func() { benchReader(t, e.addr, fmt.Sprintf("sink%d", i)) })
			}
		}
		wg.Wait()
		if reader == "after" {
			began = time.Now()
			benchReader(t, e.addr, "sink0")
		}
		took := time.Since(began)
		close(stop)
		peak := <-sampled
		mibps := float64(streams*total) / (1 << 20) / took.Seconds()
		if heap {
			t.Logf("%-62s peak live heap beside the cache %6.1f MiB, per stream %5.1f", name, float64(peak)/(1<<20), float64(peak)/(1<<20)/float64(streams))
		} else {
			t.Logf("%-62s %7.1f MiB/s, %d PUT, %d GET", name, mibps, store.puts.Load(), store.gets.Load())
		}
	})
}

func benchDial(t *testing.T, addr, node string) net.Conn {
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	f, err := wire.Encode(&wire.Hello{Token: token(node, 1)})
	require.NoError(t, err)
	require.NoError(t, wire.WriteFrame(conn, f))
	return conn
}

func benchSend(conn net.Conn, m any) error {
	f, err := wire.Encode(m)
	if err != nil {
		return err
	}
	return wire.WriteFrame(conn, f)
}

// benchWriter writes total bytes in DATA of frame bytes, as fast as the
// window lets it, and waits until the stream is sealed.
func benchWriter(t *testing.T, addr, node string, frame, total int) {
	conn := benchDial(t, addr, node)
	var (
		mu     sync.Mutex
		limit  uint64
		cond   = sync.NewCond(&mu)
		sealed = make(chan struct{})
	)
	go func() {
		defer close(sealed)
		for {
			f, err := wire.ReadFrame(conn)
			if err != nil {
				return
			}
			switch m, _ := wire.Decode(f); m := m.(type) {
			case *wire.Window:
				mu.Lock()
				limit = max(limit, m.Limit)
				mu.Unlock()
				cond.Broadcast()
			case *wire.EOS:
				return
			case *wire.ErrorMsg:
				t.Errorf("%s: %s: %s", node, m.Kind, m.Message)
				return
			}
		}
	}()
	b := make([]byte, frame)
	for i := range b {
		b[i] = byte(rand.Uint32())
	}
	for off := 0; off < total; {
		mu.Lock()
		for uint64(off) >= limit {
			cond.Wait()
		}
		n := min(frame, total-off, int(limit-uint64(off)))
		mu.Unlock()
		if err := benchSend(conn, &wire.Data{Port: 1, Offset: uint64(off), Bytes: b[:n]}); err != nil {
			t.Error(err)
			return
		}
		off += n
	}
	if err := benchSend(conn, &wire.EOS{Port: 1, Bytes: uint64(total)}); err != nil {
		t.Error(err)
	}
	<-sealed
}

// benchReader reads the whole input with 1 MiB of credit, as a shim does.
func benchReader(t *testing.T, addr, node string) {
	conn := benchDial(t, addr, node)
	const credit = 1 << 20
	var got, granted uint64
	for {
		if got+credit >= granted+credit/4 {
			granted = got + credit
			if err := benchSend(conn, &wire.Window{Port: wire.InputPort, Limit: granted}); err != nil {
				t.Error(err)
				return
			}
		}
		f, err := wire.ReadFrame(conn)
		if err != nil {
			t.Error(err)
			return
		}
		switch m, _ := wire.Decode(f); m := m.(type) {
		case *wire.Data:
			got += uint64(len(m.Bytes))
		case *wire.EOS:
			return
		case *wire.ErrorMsg:
			t.Errorf("%s: %s: %s", node, m.Kind, m.Message)
			return
		}
	}
}
