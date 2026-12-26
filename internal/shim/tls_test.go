package shim

import (
	"crypto/tls"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pki"
	"runnel.stream/runnel/internal/tlsutil"
)

// testCA returns a fresh certificate authority with a serving certificate
// for the coordinator.
func testCA(t *testing.T) pki.State {
	t.Helper()
	s, _, err := pki.Step(pki.State{}, pki.Options{DNSNames: pki.CoordinatorDNSNames()})
	require.NoError(t, err)
	return s
}

// tlsFiles is a coordinator's certificate directory and a shim's CA bundle.
type tlsFiles struct {
	t      *testing.T
	dir    string // names.TLSCertKey and names.TLSKeyKey
	bundle string
	mtime  time.Time
}

func newTLSFiles(t *testing.T) *tlsFiles {
	d := t.TempDir()
	return &tlsFiles{t: t, dir: d, bundle: filepath.Join(d, names.CABundleKey), mtime: time.Now()}
}

// write writes path with a modification time later than any before, so
// that the coordinator's reload is never missed on a coarse file system.
func (f *tlsFiles) write(path string, data []byte) {
	f.t.Helper()
	require.NoError(f.t, os.WriteFile(path, data, 0o600))
	f.mtime = f.mtime.Add(time.Second)
	require.NoError(f.t, os.Chtimes(path, f.mtime, f.mtime))
}

func (f *tlsFiles) serve(s pki.State) {
	f.t.Helper()
	f.write(filepath.Join(f.dir, names.TLSCertKey), s.Leaf.CertPEM)
	f.write(filepath.Join(f.dir, names.TLSKeyKey), s.Leaf.KeyPEM)
}

func (f *tlsFiles) trust(s pki.State) {
	f.t.Helper()
	f.write(f.bundle, s.Bundle())
}

// serverConfig is the coordinator's configuration over f.dir.
func (f *tlsFiles) serverConfig() *tls.Config {
	f.t.Helper()
	cfg, err := tlsutil.ServerConfig(f.dir, f.t.Logf)
	require.NoError(f.t, err)
	return cfg
}

// options returns Options for node's attempt 1 running cmd over TLS.
func (f *tlsFiles) options(node string, cmd ...string) Options {
	return Options{Token: token(node, 1), Command: cmd, CAFile: f.bundle, ServerName: names.CoordinatorServerName}
}

// TestRunOverTLS: shims dialling the coordinator by IP verify it under the
// coordinator's name and run a pipeline through it.
func TestRunOverTLS(t *testing.T) {
	ca, f := testCA(t), newTLSFiles(t)
	f.serve(ca)
	f.trust(ca)
	e := newTLSEnv(t, f.serverConfig(), []coord.NodeSpec{
		extractor("src", replay, "output"),
		reader("sink", replay, "src", "output"),
	})
	require.True(t, strings.HasPrefix(e.addr, "127.0.0.1:"), e.addr)
	args := genArgs(2<<20, 31)
	src := e.runWith(f.options("src", append([]string{genBin}, args...)...))
	sink := e.runWith(f.options("sink", "cat"))
	src.requireExit(0)
	sink.requireExit(0)
	requireSame(t, genOutput(t, args...), e.content("sink", "output"), "sink")
	require.True(t, e.sealed("sink", "output"))
}

// TestUnknownCAIsRetriedThenExit91: a coordinator whose certificate does not
// verify is a failed attempt like any other; with no handshake by the
// connect deadline the shim exits ExitTerminated without starting its
// process, and no token was sent.
func TestUnknownCAIsRetriedThenExit91(t *testing.T) {
	served, trusted, f := testCA(t), testCA(t), newTLSFiles(t)
	f.serve(served)
	f.trust(trusted)
	e := newTLSEnv(t, f.serverConfig(), []coord.NodeSpec{extractor("src", replay, "output")})
	marker := filepath.Join(t.TempDir(), "started")
	o := f.options("src", "/bin/sh", "-c", "touch "+marker)
	o.ConnectDeadline = 2 * time.Second
	r := e.runWith(o)
	r.requireExit(ExitTerminated)
	require.NoFileExists(t, marker, "the process was started")
	log := r.stderr.String()
	require.Contains(t, log, "unknown authority")
	require.GreaterOrEqual(t, strings.Count(log, "retrying in"), 2, log)
	require.Empty(t, e.auth.tokens(), "a token reached an unverified coordinator")
}

// TestPlaintextCoordinatorIsRetried: a shim configured for TLS does not talk
// to a plaintext coordinator, and keeps trying until it serves TLS.
func TestPlaintextCoordinatorIsRetried(t *testing.T) {
	ca, f := testCA(t), newTLSFiles(t)
	f.serve(ca)
	f.trust(ca)
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	args := genArgs(1<<20, 32)
	r := e.runWith(f.options("src", append([]string{genBin}, args...)...))
	e.eventually(func() bool { return strings.Count(r.stderr.String(), "retrying in") >= 2 }, "retried")
	require.Empty(t, e.auth.tokens(), "a token was sent in plaintext")

	e.stop()
	e.serverTLS = f.serverConfig()
	e.start(e.addr)
	r.requireExit(0)
	requireSame(t, genOutput(t, args...), e.content("src", "output"), "stream")
}

// TestBundleReadAtEveryDial: the bundle is read for every connection; once
// replaced, a reconnect verifies against the new CA only.
func TestBundleReadAtEveryDial(t *testing.T) {
	a, b, f := testCA(t), testCA(t), newTLSFiles(t)
	f.serve(a)
	f.trust(a)
	e := newTLSEnv(t, f.serverConfig(), []coord.NodeSpec{extractor("src", replay, "output")}, slow(10*time.Millisecond))
	const total = 3 << 20
	args := genArgs(total, 33)
	r := e.runWith(f.options("src", append([]string{genBin}, args...)...))
	e.eventually(func() bool {
		st := e.status("src")
		return len(st.Ports) > 0 && st.Ports[0].Durable >= 256<<10
	}, "durable")
	require.Less(t, e.status("src").Ports[0].Durable, uint64(total), "the node finished before the bundle changed")

	// The coordinator still serves a's certificate: the reconnect fails.
	f.trust(b)
	e.restart()
	e.eventually(func() bool { return strings.Contains(r.stderr.String(), "unknown authority") }, "verification against b")

	f.serve(b)
	r.requireExit(0)
	requireSame(t, genOutput(t, args...), e.content("src", "output"), "stream")
}

// TestRedirectUnderTLS: with TLS and no allow list, a REDIRECT to an IP
// literal with a valid port is followed (the certificate check protects the
// token), and to nothing else; an allow list, or no TLS, decides as before.
func TestRedirectUnderTLS(t *testing.T) {
	withTLS := func() (*tls.Config, error) { return nil, errors.New("not dialled") }
	const home = "home.example:8044"
	for _, tc := range []struct {
		name   string
		tls    bool
		allow  []string
		target string
		want   string // home when ignored
	}{
		{"ipv4", true, nil, "10.1.2.3:8044", "10.1.2.3:8044"},
		{"ipv6", true, nil, "[fd00::7]:8044", "[fd00::7]:8044"},
		{"name", true, nil, "evil.example:8044", home},
		{"no port", true, nil, "10.1.2.3", home},
		{"bad port", true, nil, "10.1.2.3:0", home},
		{"zone", true, nil, "[fe80::1%eth0]:8044", home},
		{"allow list decides", true, []string{"10.9.0.0/16"}, "10.1.2.3:8044", home},
		{"allow list follows", true, []string{"10.9.0.0/16"}, "10.9.2.3:8044", "10.9.2.3:8044"},
		{"plaintext", false, nil, "10.1.2.3:8044", home},
	} {
		d := &dialer{home: home, allow: tc.allow, logf: func(string, ...any) {}}
		if tc.tls {
			d.tlsConfig = withTLS
		}
		got, _ := d.nextAfterRedirect(tc.target, 0)
		require.Equal(t, tc.want, got, tc.name)
	}
}
