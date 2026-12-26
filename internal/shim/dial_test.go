package shim

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestDialBounds: the TCP connect is bounded by 2 s, the TLS handshake on
// its own by 10 s.
func TestDialBounds(t *testing.T) {
	require.Equal(t, 2*time.Second, connectTimeout)
	require.Equal(t, 10*time.Second, handshakeTimeout)
	require.Equal(t, connectTimeout, defaultDialBounds.connect)
	require.Equal(t, handshakeTimeout, defaultDialBounds.handshake)
}

// silentListener accepts TCP connections and never says a word.
func silentListener(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = c.Close() })
		}
	}()
	return l.Addr().String()
}

func clientTLS() (*tls.Config, error) {
	return &tls.Config{MinVersion: tls.VersionTLS13, ServerName: "example.invalid"}, nil
}

// TestHandshakeHasItsOwnBound: a coordinator that accepts the connection
// but never completes the handshake is given the handshake bound, not cut
// off at the connect bound.
func TestHandshakeHasItsOwnBound(t *testing.T) {
	addr := silentListener(t)
	b := dialBounds{connect: 50 * time.Millisecond, handshake: 400 * time.Millisecond, netDial: defaultDialBounds.netDial}
	start := time.Now()
	_, err := dialBounded(t.Context(), addr, clientTLS, b)
	took := time.Since(start)
	require.Error(t, err)
	require.GreaterOrEqual(t, took, b.handshake)
	require.Less(t, took, b.handshake+2*time.Second)
}

// droppingDial is a connect to an address whose SYNs are dropped: it ends
// only when its context does.
func droppingDial(ctx context.Context, _, _ string) (net.Conn, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestConnectHasItsOwnBound: a connect that gets no answer (a departed
// pod's address) gives up at the connect bound, well before the handshake
// bound, over TLS and in plaintext alike.
func TestConnectHasItsOwnBound(t *testing.T) {
	b := dialBounds{connect: 100 * time.Millisecond, handshake: 5 * time.Second, netDial: droppingDial}
	for _, tlsConfig := range []func() (*tls.Config, error){clientTLS, nil} {
		start := time.Now()
		_, err := dialBounded(t.Context(), "10.255.255.1:7400", tlsConfig, b)
		took := time.Since(start)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.GreaterOrEqual(t, took, b.connect)
		require.Less(t, took, 2*time.Second)
	}
}

// TestDialCancelled: the caller's context still ends a dial at once.
func TestDialCancelled(t *testing.T) {
	addr := silentListener(t)
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(100*time.Millisecond, cancel)
	start := time.Now()
	_, err := dialBounded(ctx, addr, clientTLS, defaultDialBounds)
	require.Error(t, err)
	require.Less(t, time.Since(start), 2*time.Second)
}

// TestDialPlain: a plaintext dial that succeeds hands back a working
// connection (tls_test.go covers TLS).
func TestDialPlain(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() { defer c.Close(); _, _ = c.Write([]byte("hi")) }()
		}
	}()
	nc, err := dialBounded(t.Context(), l.Addr().String(), nil, defaultDialBounds)
	require.NoError(t, err)
	buf := make([]byte, 2)
	_, err = nc.Read(buf)
	require.NoError(t, err)
	require.Equal(t, "hi", string(buf))
	_ = nc.Close()
}
