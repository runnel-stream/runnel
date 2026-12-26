package consolecli

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	"runnel.stream/runnel/internal/names"
)

// KubeForwarder looks for the console's pods unless it is told an app.
func TestKubeForwarderApp(t *testing.T) {
	var selector string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		selector = r.URL.Query().Get("labelSelector")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"apiVersion":"v1","kind":"PodList","items":[]}`)
	}))
	defer api.Close()
	cfg := &rest.Config{Host: api.URL}
	_, err := (&KubeForwarder{Config: cfg}).Open(t.Context())
	require.EqualError(t, err, "no ready console pod in namespace runnel-system: is Runnel installed (runnel install)?")
	require.Equal(t, "app.kubernetes.io/name=runnel-console", selector)
	_, err = (&KubeForwarder{Config: cfg, App: names.CoordinatorName, Port: names.APIPort}).Open(t.Context())
	require.EqualError(t, err, "no ready coordinator pod in namespace runnel-system: is Runnel installed (runnel install)?")
	require.Equal(t, "app.kubernetes.io/name=runnel-coordinator", selector)
}
