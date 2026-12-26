package registry

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPlainHTTPNeedsAllowance: a plain-HTTP registry under a name that
// go-containerregistry would read over plain HTTP by itself (localhost:,
// RFC 1918, .local) is reached over HTTPS unless the caller allows plain
// HTTP for its host; a result cached with the allowance is not served
// without it.
func TestPlainHTTPNeedsAllowance(t *testing.T) {
	tr := newTestRegistry(t)
	push(t, tr, tr.ref("app/x:v1.0.0"), image(t, []string{"/ep"}, nil, goodLabel))
	_, port, err := net.SplitHostPort(tr.host)
	require.NoError(t, err)
	host := "localhost:" + port
	ref := host + "/app/x:v1.0.0"

	r := New(Options{AllowLoopback: true}).(*resolver)
	r.backoff = &remote.Backoff{Duration: time.Millisecond, Factor: 1, Steps: 1}
	allowed := WithPlainHTTP(context.Background(), host)

	info, err := r.Resolve(allowed, ref, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"/ep"}, info.Entrypoint)
	tags, err := r.Tags(allowed, host+"/app/x", nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"v1.0.0"}, tags)
	repos, err := r.Repositories(allowed, host+"/app", nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"x"}, repos)

	// Another host's allowance does not count.
	other := WithPlainHTTP(context.Background(), "localhost:1")
	for _, ctx := range []context.Context{context.Background(), other} {
		_, err = r.Resolve(ctx, ref, nil)
		require.Error(t, err, "resolve without the allowance (cached result must not be served)")
		_, err = r.Tags(ctx, host+"/app/x", nil)
		require.Error(t, err)
		_, err = r.Repositories(ctx, host+"/app", nil)
		require.Error(t, err)
	}
}

// recordingTransport records the scheme and host of every request and
// fails it.
type recordingTransport struct {
	mu   sync.Mutex
	seen []string
}

func (rt *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rt.mu.Lock()
	rt.seen = append(rt.seen, req.URL.Scheme+"://"+req.URL.Host)
	rt.mu.Unlock()
	return nil, errors.New("recorded")
}

func (rt *recordingTransport) schemes() []string {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	var out []string
	for _, s := range rt.seen {
		scheme, _, _ := strings.Cut(s, "://")
		out = append(out, scheme)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// TestPrivateAddressRequestedOverHTTPS: a reference on an RFC 1918 or
// .local host reaches the transport as https, unless allowed.
func TestPrivateAddressRequestedOverHTTPS(t *testing.T) {
	for _, host := range []string{"10.1.2.3:5000", "192.168.1.1", "reg.local:5000", "localhost:5000"} {
		t.Run(host, func(t *testing.T) {
			rec := &recordingTransport{}
			r := New(Options{}).(*resolver)
			r.backoff = &remote.Backoff{Duration: time.Millisecond, Factor: 1, Steps: 1}
			r.transport = r.schemeGuard(rec)

			_, err := r.Resolve(context.Background(), host+"/app/x:v1", nil)
			require.Error(t, err)
			_, err = r.Tags(context.Background(), host+"/app/x", nil)
			require.Error(t, err)
			_, err = r.Repositories(context.Background(), host+"/app", nil)
			require.Error(t, err)
			assert.Equal(t, []string{"https"}, rec.schemes(), "requests: %v", rec.seen)

			rec2 := &recordingTransport{}
			r.transport = r.schemeGuard(rec2)
			_, err = r.Resolve(WithPlainHTTP(context.Background(), strings.ToUpper(host)), host+"/app/x:v2", nil)
			require.Error(t, err)
			assert.Contains(t, rec2.schemes(), "http", "requests: %v", rec2.seen)
		})
	}
}
