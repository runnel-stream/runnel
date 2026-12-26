package main

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/pki"
)

// TestMetricsEndpoint: the process series are served in Prometheus text
// format on --metrics-listen, in plain HTTP although the other ports serve
// TLS. The start-up probe's store calls are already counted.
func TestMetricsEndpoint(t *testing.T) {
	ca, _, err := pki.Step(pki.State{}, pki.Options{DNSNames: pki.CoordinatorDNSNames()})
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, names.TLSCertKey), ca.Leaf.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, names.TLSKeyKey), ca.Leaf.KeyPEM, 0o600))
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("tok"), 0o600))

	_, stderr := startCoordinator(t, with(fileArgs, "--tls-dir", dir,
		"--api-listen", "127.0.0.1:0", "--api-token-file", tokenFile))
	line := regexp.MustCompile(`metrics on (\S+)`)
	require.Eventually(t, func() bool { return line.MatchString(stderr.String()) }, 10*time.Second, 5*time.Millisecond)
	addr := line.FindStringSubmatch(stderr.String())[1]

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + addr + names.MetricsPath)
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	out := string(body)
	// The process's series carry its scope (names.MeterScopeProcess).
	scope := `otel_scope_name="` + names.MeterScopeProcess + `",otel_scope_schema_url="",otel_scope_version=""`
	for _, want := range []string{
		"runnel_coordinator_runs{" + scope + "} 0",
		"runnel_coordinator_sessions{" + scope + "} 0",
		"runnel_coordinator_buffered_bytes{" + scope + "} 0",
		"runnel_coordinator_members{" + scope + "} 1",
		`runnel_store_request_duration_seconds_count{op="put",` + scope + `,outcome="ok"}`,
		`runnel_store_request_duration_seconds_count{op="put",` + scope + `,outcome="exists"}`,
		"go_goroutines",
	} {
		require.Contains(t, out, want)
	}

	resp, err = client.Get("http://" + addr + "/other")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestMetricsFlags(t *testing.T) {
	// fileArgs without their --metrics-listen.
	c, err := parseFlags(with(fileArgs[:2], with(fileArgs[4:], "--plaintext")...), noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, ":8046", c.metricsListen)
	require.False(t, c.metricsRunLabel)
	require.Equal(t, 1.0, c.traceRatio)

	c, err = parseFlags(with(baseArgs, "--metrics-listen=", "--metrics-run-label", "--trace-ratio", "0.25"), noEnv, io.Discard)
	require.NoError(t, err)
	require.Empty(t, c.metricsListen)
	require.True(t, c.metricsRunLabel)
	require.Equal(t, 0.25, c.traceRatio)

	for _, bad := range []string{"-0.1", "1.5", "NaN"} {
		var stderr syncBuffer
		code := run(context.Background(), with(baseArgs, "--trace-ratio", bad), noEnv, &stderr, storeOf(objstore.NewMem()))
		require.Equal(t, exitUsage, code, bad)
		require.Contains(t, stderr.String(), "--trace-ratio", bad)
	}
}

// TestSeriesLimitFlag: --metrics-series-limit is 2000 by default and at
// least 100.
func TestSeriesLimitFlag(t *testing.T) {
	c, err := parseFlags(baseArgs, noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 2000, c.seriesLimit)
	c, err = parseFlags(with(baseArgs, "--metrics-series-limit", "100"), noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 100, c.seriesLimit)
	for _, bad := range []string{"99", "0", "-1"} {
		var stderr syncBuffer
		code := run(context.Background(), with(baseArgs, "--metrics-series-limit", bad), noEnv, &stderr, storeOf(objstore.NewMem()))
		require.Equal(t, exitUsage, code, bad)
		require.Contains(t, stderr.String(), "--metrics-series-limit", bad)
	}
}
