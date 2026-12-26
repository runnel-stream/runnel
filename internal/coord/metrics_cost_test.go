package coord

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/telemetry"
	"runnel.stream/runnel/internal/wire"
)

// envMeasureMetrics turns TestMetricsCost on.
var envMeasureMetrics = names.EnvPrefix + "MEASURE_METRICS"

// costBytes is what one measured run moves, in DATA frames of costFrame
// bytes (a shim reads its program's stdout in pieces of about this size).
const (
	costBytes  = 512 << 20
	costFrame  = 64 << 10
	costRounds = 10
)

// TestMetricsCost measures what the coordinator's metrics cost on the data
// path, in one process with the same code: a producer streams costBytes
// through an in-memory store to a consumer, with Config.Metrics nil
// (nothing recorded) and with the binary's metrics recorded and their
// Prometheus endpoint scraped every costScrapeEvery during the run (costRun).
// The rounds alternate the order of the two. It is a measurement for
// docs/measurements/2026-plan-5.md, run only with RUNNEL_MEASURE_METRICS=1;
// it asserts nothing about the figures.
func TestMetricsCost(t *testing.T) {
	if os.Getenv(envMeasureMetrics) == "" {
		t.Skipf("%s not set", envMeasureMetrics)
	}
	rates := map[bool][]float64{}
	var scrapes []int
	for round := range costRounds {
		order := []bool{false, true}
		if round%2 == 1 {
			order = []bool{true, false}
		}
		for _, on := range order {
			var (
				d time.Duration
				n int
			)
			name := fmt.Sprintf("round %d metrics %v", round, on)
			// A subtest each, so that its server and store are gone before
			// the next run.
			runtime.GC()
			t.Run(name, func(t *testing.T) { d, n = costRun(t, on, fmt.Sprintf("cost-%d-%v", round, on)) })
			r := float64(costBytes) / float64(1<<20) / d.Seconds()
			rates[on] = append(rates[on], r)
			if on {
				scrapes = append(scrapes, n)
			}
			t.Logf("round %d metrics %v: %v, %.1f MiB/s, %d scrapes within it", round, on, d.Round(time.Millisecond), r, n)
		}
	}
	off, on := median(rates[false]), median(rates[true])
	t.Logf("median over %d runs each: off %.1f MiB/s, on %.1f MiB/s, on/off %.4f; scrapes per measured run %d to %d",
		costRounds, off, on, on/off, slices.Min(scrapes), slices.Max(scrapes))
}

func median(v []float64) float64 {
	s := slices.Clone(v)
	slices.Sort(s)
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}

// costScrapeEvery is how often the "on" runs are scraped while they are
// measured: far more often than a Prometheus scrapes (every 15 to 30 s),
// so that every measured run of about half a second sees several scrapes.
const costScrapeEvery = 50 * time.Millisecond

// costRun starts a coordinator over a fresh in-memory store with the
// default segment options and streams costBytes from src to sink of run;
// it returns the time from the first HELLO to the sink's end of input and,
// with metrics on, how many scrapes completed within that time. With
// metrics on, the instruments are those of the coordinator's binary
// (telemetry.Setup with its Prometheus endpoint and the default series
// limit), and the endpoint is scraped at once when the measured interval
// starts and every costScrapeEvery until it ends.
func costRun(t *testing.T, on bool, run string) (time.Duration, int) {
	tune := []func(*Config){pipeRuns(pipeline(stream.ModeReplay)), func(c *Config) { c.Segment = stream.Options{} }}
	var handler http.Handler
	if on {
		p, err := telemetry.Setup(context.Background(), telemetry.Options{Service: names.CoordinatorService,
			Getenv: func(string) string { return "" }, SeriesLimit: telemetry.DefaultSeriesLimit})
		require.NoError(t, err)
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		m, err := NewMetrics(p.MeterProvider, false)
		require.NoError(t, err)
		tune = append(tune, withMetrics(m))
		handler = p.Handler
	}
	e := newTestEnv(t, nil, tune...)
	var (
		scrapes   atomic.Int64
		scrapeErr atomic.Value
		stop      = func() {}
	)
	start := time.Now()
	if handler != nil {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			tick := time.NewTicker(costScrapeEvery)
			defer tick.Stop()
			for {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, names.MetricsPath, nil))
				if rec.Code != http.StatusOK {
					scrapeErr.Store(fmt.Sprintf("scrape: status %d, %d bytes", rec.Code, rec.Body.Len()))
				}
				select {
				case <-ctx.Done():
					return
				default:
				}
				scrapes.Add(1)
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
				}
			}
		}()
		stop = func() { cancel(); <-done }
	}
	var wg sync.WaitGroup
	errs := make([]error, 2)
	wg.Add(2)
	go func() { defer wg.Done(); errs[0] = costProduce(e.addr, run) }()
	go func() { defer wg.Done(); errs[1] = costConsume(e.addr, run) }()
	wg.Wait()
	took := time.Since(start)
	n := int(scrapes.Load()) // the scrapes completed within took
	stop()
	require.NoError(t, errors.Join(errs...))
	if msg, ok := scrapeErr.Load().(string); ok {
		t.Fatal(msg)
	}
	return took, n
}

// costConn is one side of a session, speaking raw frames.
type costConn struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

func costDial(addr, tok string) (*costConn, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Minute))
	c := &costConn{conn: conn, r: bufio.NewReaderSize(conn, 1<<20), w: bufio.NewWriterSize(conn, 1<<20)}
	if err := c.send(&wire.Hello{Token: tok}); err != nil {
		return nil, err
	}
	if err := c.w.Flush(); err != nil {
		return nil, err
	}
	m, err := c.recv()
	if err != nil {
		return nil, err
	}
	if _, ok := m.(*wire.HelloAck); !ok {
		return nil, fmt.Errorf("want HELLO_ACK, got %#v", m)
	}
	return c, nil
}

func (c *costConn) send(msg any) error {
	f, err := wire.Encode(msg)
	if err != nil {
		return err
	}
	return wire.WriteFrame(c.w, f)
}

func (c *costConn) recv() (any, error) {
	f, err := wire.ReadFrame(c.r)
	if err != nil {
		return nil, err
	}
	return wire.Decode(f)
}

// costProduce sends costBytes on src's output within its window, then EOS,
// and waits until all of it is durable.
func costProduce(addr, run string) error {
	c, err := costDial(addr, runToken(run, "src", 1))
	if err != nil {
		return err
	}
	defer func() { _ = c.conn.Close() }()
	var (
		mu      sync.Mutex
		cond    = sync.NewCond(&mu)
		window  uint64
		durable uint64
		rerr    error
	)
	go func() {
		for {
			m, err := c.recv()
			mu.Lock()
			switch m := m.(type) {
			case *wire.Window:
				window = max(window, m.Limit)
			case *wire.Ack:
				durable = max(durable, m.Durable)
			case *wire.ErrorMsg:
				err = fmt.Errorf("producer: %s: %s", m.Kind, m.Message)
			}
			if err != nil {
				rerr = err
			}
			cond.Broadcast()
			mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	buf := make([]byte, costFrame)
	for i := range buf {
		buf[i] = byte(i * 7)
	}
	var off uint64
	for off < costBytes {
		mu.Lock()
		for window < off+costFrame && rerr == nil {
			mu.Unlock()
			if err := c.w.Flush(); err != nil {
				return err
			}
			mu.Lock()
			if window < off+costFrame && rerr == nil {
				cond.Wait()
			}
		}
		err := rerr
		mu.Unlock()
		if err != nil {
			return err
		}
		if err := c.send(&wire.Data{Port: out, Offset: off, Bytes: buf}); err != nil {
			return err
		}
		off += costFrame
	}
	if err := c.send(&wire.EOS{Port: out, Bytes: costBytes}); err != nil {
		return err
	}
	if err := c.w.Flush(); err != nil {
		return err
	}
	mu.Lock()
	defer mu.Unlock()
	for durable < costBytes && rerr == nil {
		cond.Wait()
	}
	return rerr
}

// costConsume grants the sink all of its input and reads it to EOS.
func costConsume(addr, run string) error {
	c, err := costDial(addr, runToken(run, "sink", 1))
	if err != nil {
		return err
	}
	defer func() { _ = c.conn.Close() }()
	if err := c.send(&wire.Window{Port: wire.InputPort, Limit: costBytes}); err != nil {
		return err
	}
	if err := c.w.Flush(); err != nil {
		return err
	}
	var got uint64
	for {
		m, err := c.recv()
		if err != nil {
			return fmt.Errorf("consumer after %d bytes: %w", got, err)
		}
		switch m := m.(type) {
		case *wire.Data:
			if m.Port == wire.InputPort {
				got += uint64(len(m.Bytes))
			}
		case *wire.EOS:
			if m.Port == wire.InputPort {
				if got != costBytes {
					return fmt.Errorf("consumer: EOS after %d bytes", got)
				}
				if err := c.send(&wire.EOS{Port: wire.InputPort, Bytes: got}); err != nil {
					return err
				}
				return c.w.Flush()
			}
		case *wire.ErrorMsg:
			return fmt.Errorf("consumer: %s: %s", m.Kind, m.Message)
		}
	}
}
