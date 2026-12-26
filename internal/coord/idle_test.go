package coord

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// idleEnv is a test env whose idle sweep runs every few milliseconds on
// clock, evicting runs idle for a minute.
func idleEnv(t *testing.T, clock *fakeClock) *testEnv {
	return newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		c.IdleEvict = time.Minute
		c.idleSweep = 2 * time.Millisecond
		c.idleNow = clock.Now
	})
}

// held reports whether the server holds the test run.
func (e *testEnv) held() bool {
	_, ok := e.srv.RunStatus(testNS, testRun)
	return ok
}

// sweeps lets the idle sweep run several times.
func sweeps() { time.Sleep(30 * time.Millisecond) }

func TestIdleRunEvicted(t *testing.T) {
	clock := newFakeClock()
	e := idleEnv(t, clock)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.close()
	e.eventually(func() bool { return !e.status("src").Connected }, "session ended")

	clock.Advance(59 * time.Second)
	sweeps()
	require.True(t, e.held(), "evicted before the idle period")

	clock.Advance(2 * time.Second)
	e.eventually(func() bool { return !e.held() }, "idle run evicted")
}

func TestLiveSessionNeverIdleEvicted(t *testing.T) {
	clock := newFakeClock()
	e := idleEnv(t, clock)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)

	clock.Advance(time.Hour)
	sweeps()
	require.True(t, e.held())
	require.True(t, e.status("src").Connected)
	c.ping()

	// Idle time counts from the end of the last session.
	c.close()
	e.eventually(func() bool { return !e.status("src").Connected }, "session ended")
	clock.Advance(30 * time.Second)
	sweeps()
	require.True(t, e.held(), "idle time counted from before the session ended")
	clock.Advance(31 * time.Second)
	e.eventually(func() bool { return !e.held() }, "idle run evicted")
}

func TestReconnectAfterIdleEviction(t *testing.T) {
	clock := newFakeClock()
	e := idleEnv(t, clock)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	data := payload(5000, 17)
	c.sendData(out, 0, data[:3000])
	c.waitAck(out, 3000)
	c.close()
	e.eventually(func() bool { return !e.status("src").Connected }, "session ended")
	clock.Advance(2 * time.Minute)
	e.eventually(func() bool { return !e.held() }, "idle run evicted")

	c = dial(t, e.addr)
	ack := c.hello(token("src", 1), true)
	require.Equal(t, 1, ack.Epoch)
	require.Equal(t, uint64(3000), ack.Outputs[0].Durable)
	c.sendData(out, 3000, data[3000:])
	c.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
	c.waitAck(out, uint64(len(data)))
	e.eventually(func() bool { return e.status("src").Ports[0].Sealed }, "sealed")
	require.Equal(t, data, e.content("src", "output"))
}

func TestIdleEvictOffByDefault(t *testing.T) {
	clock := newFakeClock()
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		c.idleSweep = 2 * time.Millisecond
		c.idleNow = clock.Now
	})
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.close()
	e.eventually(func() bool { return !e.status("src").Connected }, "session ended")
	clock.Advance(24 * time.Hour)
	sweeps()
	require.True(t, e.held())
}

// A finished teardown is reported as done even when the caller's context
// has ended too.
func TestAwaitEvictionPrefersFinishedTeardown(t *testing.T) {
	done := make(chan struct{})
	close(done)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range 1000 {
		require.NoError(t, awaitEviction(ctx, done))
	}
	require.ErrorIs(t, awaitEviction(ctx, make(chan struct{})), context.Canceled)
}

func TestIdleSweepInterval(t *testing.T) {
	for _, tc := range []struct{ idle, want time.Duration }{
		{10 * time.Minute, time.Minute},
		{time.Hour, time.Minute},
		{time.Minute, 6 * time.Second},
		{time.Second, time.Second},
	} {
		require.Equal(t, tc.want, idleSweepInterval(tc.idle), tc.idle)
	}
}
