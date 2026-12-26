//go:build kind

package kind

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pki"
)

// The read API is reached through a `kubectl port-forward` to one
// coordinator pod's API port, and the server is verified with the bundle
// of the ConfigMap names.CABundleConfigMap in the system namespace under
// names.CoordinatorServerName, as every client verifies it.

const (
	// coordinatorAPIPort is the coordinator's API port (deploy/base).
	coordinatorAPIPort = "8045"
	// readChunk is the limit of each read of readStreamAPI, the API's
	// largest.
	readChunk = 16 << 20
	// apiTimeout bounds one request of the read API.
	apiTimeout = 30 * time.Second
)

// readAPI is an HTTPS client of one coordinator pod's read API.
type readAPI struct {
	base   string
	client *http.Client
}

// newReadAPI port-forwards to a ready coordinator pod's API port, which
// is stopped at cleanup.
func newReadAPI(t *testing.T) *readAPI {
	t.Helper()
	pod := systemPod(t, coordinatorApp)
	require.NotNil(t, pod, "no ready coordinator pod")
	return newReadAPIFor(t, pod)
}

// newReadAPIFor is newReadAPI for the coordinator pod pod. The port also
// serves the operator's API (coordapi), which send reaches.
func newReadAPIFor(t *testing.T, pod *corev1.Pod) *readAPI {
	t.Helper()
	a, stop := openReadAPI(t, pod)
	t.Cleanup(stop)
	return a
}

// openReadAPI is newReadAPIFor that leaves stopping the port-forward and
// the client's connections to the caller.
func openReadAPI(t *testing.T, pod *corev1.Pod) (*readAPI, func()) {
	t.Helper()
	pf, err := startPortForward(cluster, names.SystemNamespace, "pod/"+pod.Name, coordinatorAPIPort)
	require.NoError(t, err)
	pool, err := pki.Pool(caBundle(t))
	if err != nil {
		pf.stop()
		require.NoError(t, err)
	}
	tr := &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: pool, ServerName: names.CoordinatorServerName,
	}}
	return &readAPI{
			base:   "https://127.0.0.1:" + strconv.Itoa(pf.port),
			client: &http.Client{Transport: tr, Timeout: apiTimeout},
		}, func() {
			tr.CloseIdleConnections()
			pf.stop()
		}
}

// caBundle is the CA bundle the operator publishes in the system
// namespace.
func caBundle(t *testing.T) []byte {
	t.Helper()
	var cm corev1.ConfigMap
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: names.SystemNamespace, Name: names.CABundleConfigMap}, &cm))
	b := cm.Data[names.CABundleKey]
	require.NotEmpty(t, b, "ConfigMap %s/%s has no %s", names.SystemNamespace, names.CABundleConfigMap, names.CABundleKey)
	return []byte(b)
}

// runPath is the read API's path of run name in ns, plus rest.
func runPath(ns, run string, rest ...string) string {
	p := names.ReadAPIPrefix + "/namespaces/" + url.PathEscape(ns) + "/runs/" + url.PathEscape(run)
	for _, r := range rest {
		p += "/" + url.PathEscape(r)
	}
	return p
}

// get sends GET path (with its query) with token as the bearer token, none
// when it is empty, and returns the status, the headers and the body.
func (a *readAPI) get(t *testing.T, token, path string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx(t), http.MethodGet, a.base+path, nil)
	require.NoError(t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := a.client.Do(req)
	require.NoError(t, err, "GET %s", path)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err, "GET %s: reading the body", path)
	return resp.StatusCode, resp.Header, body
}

// send sends method path with body (none when nil) and token as the bearer
// token, and returns the status and the body. Redirects are not followed.
func (a *readAPI) send(t *testing.T, method, token, path string, body []byte) (int, http.Header, []byte) {
	t.Helper()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx(t), method, a.base+path, rd)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	c := *a.client
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := c.Do(req)
	require.NoError(t, err, "%s %s", method, path)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err, "%s %s: reading the body", method, path)
	return resp.StatusCode, resp.Header, out
}

// readStream reads the whole released stream of node's port, readChunk
// bytes at a time. It returns the status and body of the first answer
// that is not 200, or 200 and the stream.
func (a *readAPI) readStream(t *testing.T, token, ns, run, node, port string) (int, []byte) {
	t.Helper()
	var out []byte
	for {
		path := runPath(ns, run, "streams", node, port) + fmt.Sprintf("?offset=%d&limit=%d", len(out), readChunk)
		status, h, body := a.get(t, token, path)
		if status != http.StatusOK {
			return status, body
		}
		out = append(out, body...)
		released, err := strconv.ParseUint(h.Get(names.HeaderReleased), 10, 64)
		require.NoError(t, err, "header %s of GET %s", names.HeaderReleased, path)
		if uint64(len(out)) >= released || len(body) == 0 {
			return status, out
		}
	}
}

// readStreamAPI reads the whole released stream of node's port of run name
// in ns through the read API with token: the status and body of the first
// answer that is not 200, or 200 and the stream.
func readStreamAPI(t *testing.T, token, ns, run, node, port string) (int, []byte) {
	t.Helper()
	return newReadAPI(t).readStream(t, token, ns, run, node, port)
}

// apiStream is one entry of the read API's /streams.
type apiStream struct {
	Node     string `json:"node"`
	Port     string `json:"port"`
	Mode     string `json:"mode"`
	Length   uint64 `json:"length"`
	Released uint64 `json:"released"`
	Sealed   bool   `json:"sealed"`
}

// listStreams is the read API's /streams of run name in ns: the status, and
// the streams when it is 200.
func (a *readAPI) listStreams(t *testing.T, token, ns, run string) (int, []apiStream) {
	t.Helper()
	status, _, body := a.get(t, token, runPath(ns, run, "streams"))
	if status != http.StatusOK {
		return status, nil
	}
	var v struct {
		Streams []apiStream `json:"streams"`
	}
	require.NoError(t, json.Unmarshal(body, &v), "/streams: %s", body)
	return status, v.Streams
}

// tokenFor is a token of serviceAccount in ns for audience (the API
// server's default audience when it is empty), from `kubectl create token`.
func tokenFor(t *testing.T, ns, serviceAccount, audience string) string {
	t.Helper()
	args := []string{"-n", ns, "create", "token", serviceAccount, "--duration", "1h"}
	if audience != "" {
		args = append(args, "--audience", audience)
	}
	cmd := cluster.kubectl(args...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, "kubectl %s: %s", strings.Join(args, " "), stderr.String())
	tok := strings.TrimSpace(string(out))
	require.NotEmpty(t, tok)
	return tok
}

// streamReader creates the ServiceAccount name in ns and, when bind is
// set, binds it to the ClusterRole names.StreamReaderRole in ns.
func streamReader(t *testing.T, ns, name string, bind bool) {
	t.Helper()
	args := [][]string{{"-n", ns, "create", "serviceaccount", name}}
	if bind {
		args = append(args, []string{"-n", ns, "create", "rolebinding", name,
			"--clusterrole", names.StreamReaderRole, "--serviceaccount", ns + ":" + name})
	}
	for _, a := range args {
		out, err := cluster.kubectlOutput(a...)
		require.NoError(t, err, "kubectl %s: %s", strings.Join(a, " "), out)
	}
}
