package main

import (
	"crypto/tls"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pki"
	"runnel.stream/runnel/internal/tlsutil"
	"runnel.stream/runnel/internal/wire"
)

// testCA is a certificate authority with a serving certificate for the
// coordinator's names, written to a directory: the bundle and the server's
// certificate files.
func testCA(t *testing.T) (dir, bundle string) {
	t.Helper()
	s, _, err := pki.Step(pki.State{}, pki.Options{DNSNames: pki.CoordinatorDNSNames()})
	require.NoError(t, err)
	dir = t.TempDir()
	bundle = filepath.Join(dir, names.CABundleKey)
	require.NoError(t, os.WriteFile(bundle, s.Bundle(), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, names.TLSCertKey), s.Leaf.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, names.TLSKeyKey), s.Leaf.KeyPEM, 0o600))
	return dir, bundle
}

// serve accepts connections on a loopback port, wrapped in TLS when cfg is
// not nil, reads one frame from each and answers with what reply returns
// for the HELLO (nothing when it returns nil). It returns the address.
func serve(t *testing.T, cfg *tls.Config, reply func(*wire.Hello) any) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	if cfg != nil {
		ln = tls.NewListener(ln, cfg)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))
				f, err := wire.ReadFrame(c)
				if err != nil {
					return
				}
				m, err := wire.Decode(f)
				if err != nil {
					return
				}
				h, _ := m.(*wire.Hello)
				if msg := reply(h); msg != nil {
					if f, err := wire.Encode(msg); err == nil {
						_ = wire.WriteFrame(c, f)
					}
				}
			}()
		}
	}()
	return ln.Addr().String()
}

func serverTLS(t *testing.T, dir string) *tls.Config {
	t.Helper()
	cfg, err := tlsutil.ServerConfig(dir, t.Logf)
	require.NoError(t, err)
	return cfg
}

const timeout = 5 * time.Second

// Each answer of the coordinator is one line; the token is sent as given.
func TestAnswers(t *testing.T) {
	dir, bundle := testCA(t)
	var (
		mu  sync.Mutex
		got []string
	)
	addr := serve(t, serverTLS(t, dir), func(h *wire.Hello) any {
		mu.Lock()
		got = append(got, h.Token)
		mu.Unlock()
		switch h.Token {
		case "good":
			return &wire.HelloAck{Mode: "replay"}
		case "redirected":
			return &wire.Redirect{Addr: "10.0.0.7:8044"}
		default:
			return &wire.ErrorMsg{Kind: wire.KindAuth, Message: "authentication failed"}
		}
	})
	require.Equal(t, "ack", probe(addr, "good", bundle, names.CoordinatorServerName, timeout))
	require.Equal(t, "error auth", probe(addr, "bad", bundle, names.CoordinatorServerName, timeout))
	require.Equal(t, "redirect 10.0.0.7:8044", probe(addr, "redirected", bundle, names.CoordinatorServerName, timeout))
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"good", "bad", "redirected"}, got)
}

// A server that does not verify under the name, or under the bundle, is a
// TLS failure; nothing is sent to it.
func TestTLSFailures(t *testing.T) {
	dir, bundle := testCA(t)
	_, otherBundle := testCA(t)
	var sent atomic.Bool
	addr := serve(t, serverTLS(t, dir), func(*wire.Hello) any { sent.Store(true); return nil })
	line := probe(addr, "x", bundle, "someone-else.example", timeout)
	require.True(t, strings.HasPrefix(line, "tls "), line)
	line = probe(addr, "x", otherBundle, names.CoordinatorServerName, timeout)
	require.True(t, strings.HasPrefix(line, "tls "), line)
	require.False(t, sent.Load())
}

// Plain TCP against a TLS server gets no answer that reads as one.
func TestPlaintextAgainstTLS(t *testing.T) {
	dir, _ := testCA(t)
	addr := serve(t, serverTLS(t, dir), func(*wire.Hello) any { return &wire.HelloAck{} })
	line := probe(addr, "x", "", "", timeout)
	require.True(t, strings.HasPrefix(line, "dial "), line)
}

// A closed port and a server that hangs up are dial failures.
func TestDialFailures(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closed := ln.Addr().String()
	require.NoError(t, ln.Close())
	line := probe(closed, "x", "", "", timeout)
	require.True(t, strings.HasPrefix(line, "dial "), line)

	addr := serve(t, nil, func(*wire.Hello) any { return nil })
	require.Equal(t, "dial closed before an answer", probe(addr, "x", "", "", timeout))
}

// A HELLO that cannot be encoded (a token beyond the frame limit) is a send
// failure, not a dial failure.
func TestSendFailure(t *testing.T) {
	addr := serve(t, nil, func(*wire.Hello) any { return nil })
	line := probe(addr, strings.Repeat("x", wire.MaxPayload), "", "", timeout)
	require.True(t, strings.HasPrefix(line, "send "), line)
}
