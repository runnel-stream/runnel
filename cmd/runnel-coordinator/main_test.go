package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/member"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/pki"
	"runnel.stream/runnel/internal/tlsutil"
)

// noConditionalCreate is a store whose PutIfAbsent always succeeds, like an
// S3-compatible store that ignores If-None-Match.
type noConditionalCreate struct{ *objstore.Mem }

func (s noConditionalCreate) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if err := s.Mem.PutIfAbsent(ctx, key, data, crc); err != nil && !errors.Is(err, objstore.ErrExists) {
		return err
	}
	return nil
}

func storeOf(s objstore.Store) storeFactory {
	return func(context.Context, storeConfig) (objstore.Store, error) { return s, nil }
}

func noEnv(string) string { return "" }

// syncBuffer is a goroutine-safe bytes.Buffer.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// fileArgs start the coordinator without --kube, and without choosing
// between TLS and plaintext; baseArgs choose plaintext. Both are clipped, so
// that appending to them never shares an array. The metrics endpoint gets a
// free port, not the default :8046.
var (
	fileArgs = []string{"--listen", "127.0.0.1:0", "--metrics-listen", "127.0.0.1:0", "--s3-bucket", "b",
		"--auth-file", "/nonexistent/auth.json", "--topology-dir", "/nonexistent"}
	baseArgs = slices.Clip(append(slices.Clone(fileArgs), "--plaintext"))
)

func TestProbeFailureIsFatal(t *testing.T) {
	var stderr syncBuffer
	code := run(context.Background(), baseArgs, noEnv, &stderr, storeOf(noConditionalCreate{objstore.NewMem()}))
	require.Equal(t, 1, code)
	require.Contains(t, stderr.String(), "object store does not support conditional create (If-None-Match on S3, ifGenerationMatch=0 on GCS)\n")
}

func TestEmptyBucketRejected(t *testing.T) {
	var stderr syncBuffer
	args := []string{"--listen", "127.0.0.1:0", "--auth-file", "a", "--topology-dir", "d", "--plaintext"}
	code := run(context.Background(), args, noEnv, &stderr, storeOf(objstore.NewMem()))
	require.Equal(t, 2, code)
	require.Contains(t, stderr.String(), "--s3-bucket")
}

func TestDebugStatusAddrMustBeLoopback(t *testing.T) {
	for _, addr := range []string{"0.0.0.0:8080", ":8080", "10.1.2.3:8080", "example.com:8080", "[::]:8080", "127.0.0.1"} {
		var stderr syncBuffer
		code := run(context.Background(), append(baseArgs, "--debug-status-addr", addr), noEnv, &stderr, storeOf(objstore.NewMem()))
		require.Equal(t, 2, code, addr)
		require.Contains(t, stderr.String(), "--debug-status-addr", addr)
	}
	for _, addr := range []string{"127.0.0.1:0", "127.9.9.9:8080", "[::1]:8080", "localhost:8080"} {
		require.NoError(t, checkLoopback(addr), addr)
	}
}

// TestShutdownExitsZero: ending the context (SIGTERM/SIGINT in main) shuts
// the server down and exits 0.
func TestShutdownExitsZero(t *testing.T) {
	var stderr syncBuffer
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- run(ctx, append(baseArgs, "--debug-status-addr", "127.0.0.1:0"), noEnv, &stderr, storeOf(objstore.NewMem()))
	}()
	require.Eventually(t, func() bool {
		return strings.Contains(stderr.String(), "listening on") && strings.Contains(stderr.String(), "debug status on")
	}, 10*time.Second, 5*time.Millisecond)
	cancel()
	select {
	case code := <-done:
		require.Equal(t, 0, code, stderr.String())
	case <-time.After(10 * time.Second):
		t.Fatal("coordinator did not shut down")
	}
}

func TestStatusHandler(t *testing.T) {
	want := coord.NodeStatus{Attempt: 2, Connected: true, Ports: []coord.PortStatus{{Name: "output", Durable: 5, Released: 3}}}
	h := statusHandler(func(ns, run, node string) (coord.NodeStatus, bool) {
		if ns == "ns" && run == "r" && node == "n" {
			return want, true
		}
		return coord.NodeStatus{}, false
	})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/status?namespace=ns&run=r&node=n", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	var got coord.NodeStatus
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.Equal(t, want, got)

	for _, tc := range []struct {
		method, target string
		code           int
	}{
		{http.MethodGet, "/status?namespace=ns&run=r&node=other", http.StatusNotFound},
		{http.MethodGet, "/status", http.StatusNotFound},
		{http.MethodGet, "/other?namespace=ns&run=r&node=n", http.StatusNotFound},
		{http.MethodPost, "/status?namespace=ns&run=r&node=n", http.StatusMethodNotAllowed},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.target, nil))
		require.Equal(t, tc.code, rec.Code, "%s %s", tc.method, tc.target)
	}
}

// with returns args followed by more, in a new array.
func with(args []string, more ...string) []string { return slices.Concat(args, more) }

// gcsArgs are baseArgs with --gcs-bucket in place of --s3-bucket.
var gcsArgs = []string{"--listen", "127.0.0.1:0", "--metrics-listen", "127.0.0.1:0", "--gcs-bucket", "b",
	"--auth-file", "/nonexistent/auth.json", "--topology-dir", "/nonexistent", "--plaintext"}

func TestGCSBucketFlag(t *testing.T) {
	env := func(n string) string { return map[string]string{envAccessKey: "ak", envSecretKey: "sk"}[n] }
	c, err := parseFlags(gcsArgs, env, io.Discard)
	require.NoError(t, err)
	require.Equal(t, "b", c.gcs.Bucket)
	require.Empty(t, c.s3.Bucket)
	require.Empty(t, c.s3.AccessKey, "AWS variables are read only for S3")
	require.Empty(t, c.s3.SecretKey, "AWS variables are read only for S3")

	c, err = parseFlags(baseArgs, env, io.Discard)
	require.NoError(t, err)
	require.Empty(t, c.gcs.Bucket)
	require.Equal(t, "ak", c.s3.AccessKey)
	require.Equal(t, "sk", c.s3.SecretKey)

	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"both buckets": {with(gcsArgs, "--s3-bucket", "c"), "--gcs-bucket and --s3-bucket are exclusive"},
		"no bucket": {[]string{"--listen", "127.0.0.1:0", "--auth-file", "a", "--topology-dir", "d", "--plaintext"},
			"one of --s3-bucket and --gcs-bucket is required"},
		"s3 endpoint":   {with(gcsArgs, "--s3-endpoint", "http://minio:9000"), "--s3-endpoint needs --s3-bucket"},
		"s3 region":     {with(gcsArgs, "--s3-region", "us-east-1"), "--s3-region needs --s3-bucket"},
		"s3 path style": {with(gcsArgs, "--s3-path-style"), "--s3-path-style needs --s3-bucket"},
	} {
		_, err := parseFlags(tc.args, noEnv, io.Discard)
		require.EqualError(t, err, tc.want, name)
	}
}

// run hands --gcs-bucket and its logger to the store factory.
func TestRunPassesGCSConfig(t *testing.T) {
	var got storeConfig
	factory := func(_ context.Context, c storeConfig) (objstore.Store, error) {
		got = c
		return nil, errors.New("no store in this test")
	}
	var stderr syncBuffer
	code := run(context.Background(), gcsArgs, noEnv, &stderr, factory)
	require.Equal(t, exitError, code)
	require.Contains(t, stderr.String(), "no store in this test")
	require.Equal(t, "b", got.gcs.Bucket)
	require.NotNil(t, got.gcs.Logf)
	require.Empty(t, got.s3.Bucket)
}

// closingStore counts its Close calls, like the GCS adapter's client.
type closingStore struct {
	noConditionalCreate
	closed atomic.Int32
}

func (s *closingStore) Close() error {
	s.closed.Add(1)
	return nil
}

// A store the factory opens is closed when run returns, if it can be.
func TestRunClosesStore(t *testing.T) {
	s := &closingStore{noConditionalCreate: noConditionalCreate{objstore.NewMem()}}
	var stderr syncBuffer
	code := run(context.Background(), gcsArgs, noEnv, &stderr, storeOf(s))
	require.Equal(t, exitError, code)
	require.Contains(t, stderr.String(), "object store does not support conditional create")
	require.Equal(t, int32(1), s.closed.Load())
}

func TestTLSFlags(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"neither":         {fileArgs, "one of --tls-dir and --plaintext is required"},
		"both":            {with(fileArgs, "--plaintext", "--tls-dir", t.TempDir()), "--plaintext"},
		"kube, neither":   {[]string{"--s3-bucket", "b", "--kube"}, "one of --tls-dir and --plaintext is required"},
		"empty --tls-dir": {with(fileArgs, "--tls-dir", ""), "one of --tls-dir and --plaintext is required"},
		"no certificate":  {with(fileArgs, "--tls-dir", t.TempDir()), "--tls-dir"},
	} {
		var stderr syncBuffer
		code := run(context.Background(), tc.args, noEnv, &stderr, storeOf(objstore.NewMem()))
		require.Equal(t, exitUsage, code, name)
		require.Contains(t, stderr.String(), tc.want, name)
	}
}

// TestTLSDir: with --tls-dir both the shim port and the API serve TLS 1.3
// with the certificate in the directory, verified under the coordinator's
// name.
func TestTLSDir(t *testing.T) {
	ca, _, err := pki.Step(pki.State{}, pki.Options{DNSNames: pki.CoordinatorDNSNames()})
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, names.TLSCertKey), ca.Leaf.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, names.TLSKeyKey), ca.Leaf.KeyPEM, 0o600))
	caFile := filepath.Join(t.TempDir(), names.CABundleKey)
	require.NoError(t, os.WriteFile(caFile, ca.Bundle(), 0o600))
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("tok"), 0o600))

	apiAddr, stderr := startCoordinator(t, with(fileArgs, "--tls-dir", dir,
		"--api-listen", "127.0.0.1:0", "--api-token-file", tokenFile))
	m := regexp.MustCompile(`listening on (\S+)`).FindStringSubmatch(stderr.String())
	require.NotNil(t, m, stderr.String())
	cfg, err := tlsutil.ClientConfig(caFile, names.CoordinatorServerName)()
	require.NoError(t, err)

	c, err := tls.Dial("tcp", m[1], cfg)
	require.NoError(t, err, "shim port")
	require.Equal(t, uint16(tls.VersionTLS13), c.ConnectionState().Version)
	_ = c.Close()

	client := &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}, Timeout: 5 * time.Second}
	resp, err := client.Get("https://" + apiAddr + "/readyz")
	require.NoError(t, err, "api")
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, uint16(tls.VersionTLS13), resp.TLS.Version)

	resp, err = http.Get("http://" + apiAddr + "/readyz")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode, "plain HTTP is refused")
}

func TestMembershipFlags(t *testing.T) {
	kube := []string{"--s3-bucket", "b", "--plaintext", "--kube"}
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"file without id":   {with(baseArgs, "--members-file", "m.json"), "--member-id"},
		"id without file":   {with(baseArgs, "--member-id", "c0"), "--members-file"},
		"kube refuses file": {with(kube, "--members-file", "m.json"), "--members-file"},
		"kube refuses id":   {with(kube, "--member-id", "c0"), "--member-id"},
		"kube refuses both": {with(kube, "--members-file", "m.json", "--member-id", "c0"), "--kube"},
	} {
		var stderr syncBuffer
		code := run(context.Background(), tc.args, noEnv, &stderr, storeOf(objstore.NewMem()))
		require.Equal(t, exitUsage, code, name)
		require.Contains(t, stderr.String(), tc.want, name)
	}
}

// TestMembersFile: with a members file naming another replica as the owner
// of every run, the API redirects to that replica's API address.
func TestMembersFile(t *testing.T) {
	members := filepath.Join(t.TempDir(), "members.json")
	require.NoError(t, os.WriteFile(members, []byte(`[{"id":"other","shimAddr":"10.0.0.9:8044","apiAddr":"10.0.0.9:8045"}]`), 0o600))
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("tok"), 0o600))
	addr, _ := startCoordinator(t, with(baseArgs, "--members-file", members, "--member-id", "self",
		"--api-listen", "127.0.0.1:0", "--api-token-file", tokenFile))

	hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	getRun := func() *http.Response {
		req, err := http.NewRequest(http.MethodGet, "http://"+addr+runPath, nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer tok")
		resp, err := hc.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		return resp
	}
	resp := getRun()
	require.Equal(t, http.StatusTemporaryRedirect, resp.StatusCode)
	require.Equal(t, "http://10.0.0.9:8045"+runPath, resp.Header.Get("Location"))

	// The replica joins and owns the run: it answers itself.
	require.NoError(t, os.WriteFile(members, []byte(`[{"id":"self","shimAddr":"127.0.0.1:1","apiAddr":"`+addr+`"}]`), 0o600))
	require.Eventually(t, func() bool { return getRun().StatusCode == http.StatusNotFound },
		10*time.Second, 20*time.Millisecond, "run not held, answered by its owner")
}

// kubeEnv is the environment the downward API gives a coordinator pod.
func kubeEnv(name string) string {
	return map[string]string{"POD_NAME": "coordinator-0", "POD_UID": "uid-0", "POD_IP": "10.1.2.3"}[name]
}

// without is kubeEnv without the variable name.
func without(name string) func(string) string {
	return func(n string) string {
		if n == name {
			return ""
		}
		return kubeEnv(n)
	}
}

func TestKubeNeedsPodEnv(t *testing.T) {
	kube := []string{"--s3-bucket", "b", "--plaintext", "--kube"}
	for _, name := range []string{"POD_NAME", "POD_UID", "POD_IP"} {
		var stderr syncBuffer
		code := run(context.Background(), kube, without(name), &stderr, storeOf(objstore.NewMem()))
		require.Equal(t, exitUsage, code, name)
		require.Contains(t, stderr.String(), name)
	}
}

func TestLeaseFlags(t *testing.T) {
	kube := []string{"--s3-bucket", "b", "--plaintext", "--kube"}
	c, err := parseFlags(kube, kubeEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 15*time.Second, c.leaseDuration)
	require.Equal(t, 5*time.Second, c.leaseRenew)
	require.Equal(t, "10.1.2.3:8044", c.self.ShimAddr)
	require.Equal(t, "10.1.2.3:8045", c.self.APIAddr)
	require.Equal(t, "coordinator-0", c.self.ID)

	c, err = parseFlags(with(kube, "--lease-duration", "30s", "--lease-renew", "10s"), kubeEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, c.leaseDuration)
	require.Equal(t, 10*time.Second, c.leaseRenew)

	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"zero duration":           {with(kube, "--lease-duration", "0"), "--lease-duration"},
		"negative renew":          {with(kube, "--lease-renew", "-1s"), "--lease-renew"},
		"renew not below":         {with(kube, "--lease-duration", "5s", "--lease-renew", "5s"), "--lease-renew"},
		"duration without kube":   {with(baseArgs, "--lease-duration", "30s"), "--lease-duration"},
		"renew without kube":      {with(baseArgs, "--lease-renew", "1s"), "--lease-renew"},
		"listen without a port":   {with(kube, "--listen", "nonsense"), "--listen"},
		"api listen without port": {with(kube, "--api-listen", "nonsense"), "--api-listen"},
	} {
		_, err := parseFlags(tc.args, kubeEnv, io.Discard)
		require.ErrorContains(t, err, tc.want, name)
	}
}

// TestOwnerWithoutAddressIsUnknown: an owner elsewhere without an address is
// treated as a membership not known, never redirected to "".
func TestOwnerWithoutAddressIsUnknown(t *testing.T) {
	set := member.NewSet("self")
	set.Replace([]member.Member{{ID: "self"}, {ID: "other"}})
	var ns, uid string
	for i := 0; ; i++ {
		ns, uid = "ns", "run-"+strconv.Itoa(i)
		if m, _, _ := set.Owner(member.RunKey(ns, uid)); m.ID == "other" {
			break
		}
	}
	addr, self, ok := ownership{set}.Owner(ns, uid)
	require.False(t, ok, "addr %q self %v", addr, self)
	addr, self, ok = apiOwner(set)(ns, uid)
	require.False(t, ok, "addr %q self %v", addr, self)
}

// TestBatchFlags: --batch-age and --batch-lease-grace default to 1s and
// 30s, are parsed, and must be positive; --batch-refresh defaults to 15s,
// must not be negative, and 0 turns the refresh off.
func TestBatchFlags(t *testing.T) {
	c, err := parseFlags(baseArgs, noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, time.Second, c.batchAge)
	require.Equal(t, 30*time.Second, c.batchLeaseGrace)

	c, err = parseFlags(with(baseArgs, "--batch-age", "250ms", "--batch-lease-grace", "2m"), noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 250*time.Millisecond, c.batchAge)
	require.Equal(t, 2*time.Minute, c.batchLeaseGrace)
	require.Equal(t, 15*time.Second, c.batchRefresh)
	require.Equal(t, 15*time.Second, batchRefresh(c.batchRefresh))

	c, err = parseFlags(with(baseArgs, "--batch-refresh", "0"), noEnv, io.Discard)
	require.NoError(t, err)
	require.Negative(t, batchRefresh(c.batchRefresh), "0 turns the refresh off")

	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"negative age":     {with(baseArgs, "--batch-age", "-1s"), "--batch-age"},
		"zero age":         {with(baseArgs, "--batch-age", "0"), "--batch-age"},
		"negative grace":   {with(baseArgs, "--batch-lease-grace", "-5s"), "--batch-lease-grace"},
		"zero grace":       {with(baseArgs, "--batch-lease-grace", "0s"), "--batch-lease-grace"},
		"negative refresh": {with(baseArgs, "--batch-refresh", "-1s"), "--batch-refresh"},
	} {
		var stderr syncBuffer
		code := run(context.Background(), tc.args, noEnv, &stderr, storeOf(objstore.NewMem()))
		require.Equal(t, exitUsage, code, name)
		require.Contains(t, stderr.String(), tc.want, name)
	}
}

// TestTrimIntervalFlag: --trim-interval defaults to 1m, must not be
// negative, and 0 turns trimming and checkpoint cleanup off (negative in
// the Config, not its default).
func TestTrimIntervalFlag(t *testing.T) {
	c, err := parseFlags(baseArgs, noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, time.Minute, zeroNever(c.trimInterval))
	c, err = parseFlags(with(baseArgs, "--trim-interval", "0"), noEnv, io.Discard)
	require.NoError(t, err)
	require.Negative(t, zeroNever(c.trimInterval), "0 never trims")
	var stderr syncBuffer
	code := run(context.Background(), with(baseArgs, "--trim-interval", "-1s"), noEnv, &stderr, storeOf(objstore.NewMem()))
	require.Equal(t, exitUsage, code)
	require.Contains(t, stderr.String(), "--trim-interval")
}

// TestRetentionFlags: --retention-sweep, --retention-adopt and
// --retention-default default to 10m, 24h and 168h; the first two must not
// be negative, and 0 turns that sweep off (negative in the Config, not its
// default); --retention-default must be positive.
func TestRetentionFlags(t *testing.T) {
	c, err := parseFlags(baseArgs, noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 10*time.Minute, c.retentionSweep)
	require.Equal(t, 24*time.Hour, c.retentionAdopt)
	require.Equal(t, 168*time.Hour, c.retentionDefault)
	require.Equal(t, 10*time.Minute, zeroNever(c.retentionSweep))

	c, err = parseFlags(with(baseArgs, "--retention-sweep", "0", "--retention-adopt", "0", "--retention-default", "1h"), noEnv, io.Discard)
	require.NoError(t, err)
	require.Negative(t, zeroNever(c.retentionSweep), "0 never sweeps")
	require.Negative(t, zeroNever(c.retentionAdopt), "0 never adopts")
	require.Equal(t, time.Hour, c.retentionDefault)

	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"negative sweep":   {with(baseArgs, "--retention-sweep", "-1s"), "--retention-sweep"},
		"negative adopt":   {with(baseArgs, "--retention-adopt", "-1s"), "--retention-adopt"},
		"zero default":     {with(baseArgs, "--retention-default", "0"), "--retention-default"},
		"negative default": {with(baseArgs, "--retention-default", "-1h"), "--retention-default"},
	} {
		var stderr syncBuffer
		code := run(context.Background(), tc.args, noEnv, &stderr, storeOf(objstore.NewMem()))
		require.Equal(t, exitUsage, code, name)
		require.Contains(t, stderr.String(), tc.want, name)
	}
}

// TestOwnsNamespace: a namespace is swept by the member the rendezvous
// hash of its name picks; nobody sweeps while the membership is empty.
func TestOwnsNamespace(t *testing.T) {
	members := []member.Member{{ID: "a", ShimAddr: "a:1"}, {ID: "b", ShimAddr: "b:1"}}
	owners := map[string]int{}
	for i := range 40 {
		ns := fmt.Sprintf("team-%d", i)
		want, ok := member.Rendezvous(members, ns)
		require.True(t, ok)
		for _, m := range members {
			view := member.NewSet(m.ID)
			view.Replace(members)
			if ownsNamespace(view)(ns) {
				owners[ns]++
				require.Equal(t, want.ID, m.ID, ns)
			}
		}
		require.Equal(t, 1, owners[ns], ns)
	}
	require.False(t, ownsNamespace(member.NewSet("a"))("team-1"), "an empty membership sweeps nothing")
}

func TestStoreTimeoutFlag(t *testing.T) {
	c, err := parseFlags(baseArgs, noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, c.s3.Timeout)

	c, err = parseFlags(with(baseArgs, "--store-timeout", "5s"), noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 5*time.Second, c.s3.Timeout)

	for _, v := range []string{"999ms", "0", "-1s"} {
		var stderr syncBuffer
		code := run(context.Background(), with(baseArgs, "--store-timeout", v), noEnv, &stderr, storeOf(objstore.NewMem()))
		require.Equal(t, exitUsage, code, v)
		require.Contains(t, stderr.String(), "--store-timeout", v)
	}
}

// TestSegmentCacheFlag: --segment-cache-bytes is a quantity of bytes,
// 256Mi by default; 0 is allowed; a negative or fractional number of bytes
// is refused.
func TestSegmentCacheFlag(t *testing.T) {
	c, err := parseFlags(baseArgs, noEnv, io.Discard)
	require.NoError(t, err)
	require.EqualValues(t, 256<<20, c.cacheBytes)
	for v, want := range map[string]int64{"0": 0, "64Mi": 64 << 20, "1G": 1e9, "4096": 4096} {
		c, err = parseFlags(with(baseArgs, "--segment-cache-bytes", v), noEnv, io.Discard)
		require.NoError(t, err, v)
		require.EqualValues(t, want, c.cacheBytes, v)
	}
	for _, v := range []string{"-1", "0.5", "lots", ""} {
		var stderr syncBuffer
		code := run(context.Background(), with(baseArgs, "--segment-cache-bytes", v), noEnv, &stderr, storeOf(objstore.NewMem()))
		require.Equal(t, exitUsage, code, v)
		require.Contains(t, stderr.String(), "segment-cache-bytes", v)
	}
}

// TestMemoryLimitFlag: --memory-limit is a quantity, none by default; the
// collector is held to 90% of it, unless GOMEMLIMIT is set.
func TestMemoryLimitFlag(t *testing.T) {
	c, err := parseFlags(baseArgs, noEnv, io.Discard)
	require.NoError(t, err)
	require.Zero(t, c.memoryLimit)
	c, err = parseFlags(with(baseArgs, "--memory-limit", "2Gi"), noEnv, io.Discard)
	require.NoError(t, err)
	require.EqualValues(t, 2<<30, c.memoryLimit)
	c, err = parseFlags(with(baseArgs, "--memory-limit", "2147483648"), noEnv, io.Discard)
	require.NoError(t, err)
	require.EqualValues(t, 2<<30, c.memoryLimit, "as the downward API gives it")

	require.EqualValues(t, int64(2<<30)/100*90, collectorLimit(2<<30, noEnv))
	require.Zero(t, collectorLimit(0, noEnv))
	goMemLimit := func(k string) string {
		if k == "GOMEMLIMIT" {
			return "1GiB"
		}
		return ""
	}
	require.Zero(t, collectorLimit(2<<30, goMemLimit), "GOMEMLIMIT stands")

	var stderr syncBuffer
	code := run(context.Background(), with(baseArgs, "--memory-limit", "-1"), noEnv, &stderr, storeOf(objstore.NewMem()))
	require.Equal(t, exitUsage, code)
	require.Contains(t, stderr.String(), "memory-limit")
}

// The coordinator's store is bounded: a store that stalls fails the probe
// within twice --store-timeout, not the probe's own 30 s.
func TestStoreCallsBounded(t *testing.T) {
	m := objstore.NewMem()
	release := m.Stall(objstore.OpPut)
	defer release()
	var stderr syncBuffer
	began := time.Now()
	code := run(context.Background(), with(baseArgs, "--store-timeout", "1s", "--store-wait", "0"), noEnv, &stderr, storeOf(m))
	require.Equal(t, exitError, code)
	require.Less(t, time.Since(began), 5*time.Second, stderr.String())
	require.Contains(t, stderr.String(), objstore.ErrTimeout.Error())
}

// TestTrimSettle: the trim gate's settle period is the larger of 2 minutes
// and the Lease duration + 30 s + the HELLO store bound.
func TestTrimSettle(t *testing.T) {
	kube := []string{"--s3-bucket", "b", "--plaintext", "--kube"}
	c, err := parseFlags(kube, kubeEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 2*time.Minute, trimSettle(c), "15 s + 30 s + 60 s is below 2 minutes")
	c, err = parseFlags(with(kube, "--store-timeout", "5m"), kubeEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 15*time.Second+30*time.Second+10*time.Minute, trimSettle(c))

	// --trim-settle: used as given; 0 is the default; negative refused.
	c, err = parseFlags(with(kube, "--trim-settle", "5s"), kubeEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 5*time.Second, trimSettle(c))
	c, err = parseFlags(with(kube, "--trim-settle", "0"), kubeEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 2*time.Minute, trimSettle(c))
	c, err = parseFlags(with(kube, "--trim-settle", "1h"), kubeEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, time.Hour, trimSettle(c))
	_, err = parseFlags(with(kube, "--trim-settle", "-1s"), kubeEnv, io.Discard)
	require.ErrorContains(t, err, "--trim-settle")
}

// A --trim-settle below the default is logged once at start as safe only
// where every coordinator is of this version.
func TestTrimSettleBelowDefaultLogged(t *testing.T) {
	var stderr syncBuffer
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the process stops at once; the warning comes first
	_ = run(ctx, with(baseArgs, "--trim-settle", "1s"), noEnv, &stderr, storeOf(objstore.NewMem()))
	require.Contains(t, stderr.String(), "--trim-settle 1s is below the default")
	stderr = syncBuffer{}
	ctx, cancel = context.WithCancel(context.Background())
	cancel()
	_ = run(ctx, baseArgs, noEnv, &stderr, storeOf(objstore.NewMem()))
	require.NotContains(t, stderr.String(), "--trim-settle")
}

// TestTrimAllowed: the trim gate's question is yes only while every member
// announces the capability and the membership view is fresh (with --kube,
// the last successful Lease list is less than --lease-duration old): a
// view frozen by an API outage may lack a coordinator of the previous
// version started meanwhile.
func TestTrimAllowed(t *testing.T) {
	var fresh atomic.Bool
	var regained atomic.Uint64
	fresh.Store(true)
	capable := member.Single(member.Member{ID: "a", Caps: capabilities})
	allowed := trimAllowed(capable, fresh.Load, regained.Load)
	require.True(t, allowed())
	fresh.Store(false)
	require.False(t, allowed(), "a stale view")
	fresh.Store(true)
	require.True(t, allowed(), "fresh again, and the stale period was answered no")

	// A stale period nobody asked during: the count moved.
	regained.Add(1)
	require.False(t, allowed(), "the view was stale since the last answer")
	require.True(t, allowed(), "once")

	require.False(t, trimAllowed(member.Single(member.Member{ID: "a"}), fresh.Load, regained.Load)(), "a member without the capability")
	require.True(t, trimAllowed(capable, nil, nil)(), "without --kube there is no staleness")
}
