package tlsutil

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pki"
)

// newCA returns a fresh certificate authority with a serving certificate
// for the coordinator.
func newCA(t *testing.T) pki.State {
	t.Helper()
	s, _, err := pki.Step(pki.State{}, pki.Options{DNSNames: pki.CoordinatorDNSNames()})
	require.NoError(t, err)
	return s
}

// mtime is the modification time of the last file written.
var mtime = time.Now()

// writeFile writes path with a modification time later than any before, so
// that a reload is never missed on a file system with coarse timestamps.
func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, data, 0o600))
	mtime = mtime.Add(time.Second)
	require.NoError(t, os.Chtimes(path, mtime, mtime))
}

// writePair writes kp to dir as a kubernetes.io/tls Secret mounts it.
func writePair(t *testing.T, dir string, kp *pki.KeyPair) {
	t.Helper()
	writeFile(t, filepath.Join(dir, names.TLSCertKey), kp.CertPEM)
	writeFile(t, filepath.Join(dir, names.TLSKeyKey), kp.KeyPEM)
}

// serve accepts TLS connections on a loopback listener with cfg and
// completes their handshakes; it returns the address.
func serve(t *testing.T, cfg *tls.Config) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	tl := tls.NewListener(l, cfg)
	go func() {
		for {
			c, err := tl.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))
				_ = c.(*tls.Conn).Handshake()
			}()
		}
	}()
	return l.Addr().String()
}

// handshake connects to addr with cfg and returns the server's certificate.
func handshake(addr string, cfg *tls.Config) (*x509.Certificate, error) {
	d := tls.Dialer{NetDialer: &net.Dialer{Timeout: 5 * time.Second}, Config: cfg}
	c, err := d.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	return c.(*tls.Conn).ConnectionState().PeerCertificates[0], nil
}

func leafOf(t *testing.T, kp *pki.KeyPair) *x509.Certificate {
	t.Helper()
	c, err := tls.X509KeyPair(kp.CertPEM, kp.KeyPEM)
	require.NoError(t, err)
	return c.Leaf
}

// clientFor trusts bundle under the coordinator's name.
func clientFor(t *testing.T, bundle []byte) *tls.Config {
	t.Helper()
	f := filepath.Join(t.TempDir(), names.CABundleKey)
	writeFile(t, f, bundle)
	cfg, err := ClientConfig(f, names.CoordinatorServerName)()
	require.NoError(t, err)
	return cfg
}

func TestServerReloadsOnChange(t *testing.T) {
	a, b := newCA(t), newCA(t)
	dir := t.TempDir()
	writePair(t, dir, a.Leaf)
	cfg, err := ServerConfig(dir, t.Logf)
	require.NoError(t, err)
	require.Equal(t, uint16(tls.VersionTLS13), cfg.MinVersion)
	addr := serve(t, cfg)
	client := clientFor(t, append(a.Bundle(), b.Bundle()...))

	got, err := handshake(addr, client)
	require.NoError(t, err)
	require.Equal(t, leafOf(t, a.Leaf).SerialNumber, got.SerialNumber)

	writePair(t, dir, b.Leaf)
	got, err = handshake(addr, client)
	require.NoError(t, err)
	require.Equal(t, leafOf(t, b.Leaf).SerialNumber, got.SerialNumber, "the new pair is served")
}

func TestServerKeepsLastGoodPair(t *testing.T) {
	a := newCA(t)
	dir := t.TempDir()
	writePair(t, dir, a.Leaf)
	cfg, err := ServerConfig(dir, t.Logf)
	require.NoError(t, err)
	addr := serve(t, cfg)
	client := clientFor(t, a.Bundle())

	writeFile(t, filepath.Join(dir, names.TLSKeyKey), nil) // truncated
	got, err := handshake(addr, client)
	require.NoError(t, err)
	require.Equal(t, leafOf(t, a.Leaf).SerialNumber, got.SerialNumber)

	// A pair that loads again is taken.
	b := newCA(t)
	writePair(t, dir, b.Leaf)
	got, err = handshake(addr, clientFor(t, b.Bundle()))
	require.NoError(t, err)
	require.Equal(t, leafOf(t, b.Leaf).SerialNumber, got.SerialNumber)
}

// TestServerLogsFailedReloadOnce: a new pair that does not load is logged
// once per version of its files, not on every handshake, and never with
// key material; the last good pair is still served.
func TestServerLogsFailedReloadOnce(t *testing.T) {
	a := newCA(t)
	dir := t.TempDir()
	writePair(t, dir, a.Leaf)
	var logs []string
	var mu sync.Mutex
	logf := func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		logs = append(logs, fmt.Sprintf(format, args...))
	}
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(logs)
	}
	cfg, err := ServerConfig(dir, logf)
	require.NoError(t, err)
	addr := serve(t, cfg)
	client := clientFor(t, a.Bundle())

	// The key of another CA's leaf: the pair does not match.
	other := newCA(t)
	writeFile(t, filepath.Join(dir, names.TLSKeyKey), other.Leaf.KeyPEM)
	for range 3 {
		got, err := handshake(addr, client)
		require.NoError(t, err)
		require.Equal(t, leafOf(t, a.Leaf).SerialNumber, got.SerialNumber)
	}
	require.Equal(t, 1, count())

	writeFile(t, filepath.Join(dir, names.TLSKeyKey), nil) // another version
	for range 3 {
		_, err := handshake(addr, client)
		require.NoError(t, err)
	}
	require.Equal(t, 2, count())

	b := newCA(t)
	writePair(t, dir, b.Leaf)
	_, err = handshake(addr, clientFor(t, b.Bundle()))
	require.NoError(t, err)
	require.Equal(t, 2, count(), "a pair that loads is not logged")
	mu.Lock()
	defer mu.Unlock()
	for _, l := range logs {
		require.NotContains(t, l, "PRIVATE KEY")
		require.NotContains(t, l, string(other.Leaf.KeyPEM))
	}
}

func TestServerFirstLoadMustSucceed(t *testing.T) {
	_, err := ServerConfig(t.TempDir(), t.Logf)
	require.Error(t, err, "empty directory")

	a, b := newCA(t), newCA(t)
	dir := t.TempDir()
	writePair(t, dir, &pki.KeyPair{CertPEM: a.Leaf.CertPEM, KeyPEM: b.Leaf.KeyPEM})
	_, err = ServerConfig(dir, t.Logf)
	require.Error(t, err, "key of another certificate")
}

func TestClientReadsBundleAgain(t *testing.T) {
	a, b := newCA(t), newCA(t)
	dir := t.TempDir()
	writePair(t, dir, b.Leaf)
	srv, err := ServerConfig(dir, t.Logf)
	require.NoError(t, err)
	addr := serve(t, srv)

	caFile := filepath.Join(t.TempDir(), names.CABundleKey)
	newConfig := ClientConfig(caFile, names.CoordinatorServerName)
	_, err = newConfig()
	require.Error(t, err, "no bundle yet")

	writeFile(t, caFile, a.Bundle())
	before, err := newConfig()
	require.NoError(t, err)
	require.Equal(t, uint16(tls.VersionTLS13), before.MinVersion)
	require.Equal(t, names.CoordinatorServerName, before.ServerName)

	writeFile(t, caFile, b.Bundle())
	after, err := newConfig()
	require.NoError(t, err)

	_, err = handshake(addr, before)
	require.Error(t, err, "a config keeps the bundle it was made with")
	_, err = handshake(addr, after)
	require.NoError(t, err, "a later call reads the new bundle")
}

func TestClientRejectsOtherServerName(t *testing.T) {
	a := newCA(t)
	dir := t.TempDir()
	writePair(t, dir, a.Leaf)
	srv, err := ServerConfig(dir, t.Logf)
	require.NoError(t, err)
	addr := serve(t, srv)

	caFile := filepath.Join(t.TempDir(), names.CABundleKey)
	writeFile(t, caFile, a.Bundle())
	cfg, err := ClientConfig(caFile, "other.example")()
	require.NoError(t, err)
	_, err = handshake(addr, cfg)
	var hostErr x509.HostnameError
	require.ErrorAs(t, err, &hostErr)

	cfg, err = ClientConfig(caFile, names.CoordinatorServerName)()
	require.NoError(t, err)
	_, err = handshake(addr, cfg)
	require.NoError(t, err)
}
