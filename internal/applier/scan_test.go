package applier

import (
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"

	"runnel.stream/runnel/internal/names"
)

// deepListNotifier is a Notifier whose spec.pipelines is a list nested
// depth deep (19 KB for 9,500).
func deepListNotifier(depth int) string {
	return `{"apiVersion":"runnel.stream/v1alpha1","kind":"Notifier","metadata":{"name":"ops"},` +
		`"spec":{"format":"json","secretRef":{"name":"hook"},"pipelines":` +
		strings.Repeat("[", depth) + `"x"` + strings.Repeat("]", depth) + `}}`
}

// deepMapNotifier is a Notifier whose metadata holds maps nested depth
// deep, each under a key of n bytes (985 KB for 980 and 1,000).
func deepMapNotifier(depth, n int) string {
	key := `{"` + strings.Repeat("k", n) + `":`
	return `{"apiVersion":"runnel.stream/v1alpha1","kind":"Notifier","metadata":{"name":"ops","x":` +
		strings.Repeat(key, depth) + `"x"` + strings.Repeat("}", depth) + `},` +
		`"spec":{"format":"json","secretRef":{"name":"hook"}}}`
}

func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// Review: a Bundle written around the console with a Notifier nested very
// deep is refused as too deep, quickly and in little memory (decoding
// included), and never applied.
func TestCheckDeepNotifierBounded(t *testing.T) {
	r := &Reconciler{Namespace: "cinelabs-dev"}
	for _, c := range []struct {
		name string
		body string
	}{
		{"19 KB nested list", deepListNotifier(9_500)},
		{"985 KB nested maps", deepMapNotifier(980, 1_000)},
	} {
		var ok bool
		var msg string
		n := allocated(func() {
			_, st, accepted, _ := r.check(k8sruntime.RawExtension{Raw: []byte(c.body)}, map[objectKey]bool{})
			ok, msg = accepted, st.Message
		})
		t.Logf("%s (%d bytes): check allocated %d bytes, decoding included", c.name, len(c.body), n)
		require.False(t, ok, c.name)
		require.True(t, strings.HasSuffix(msg, ": "+names.TooDeep), "%s: %s", c.name, msg)
		require.LessOrEqual(t, len(msg), 400, c.name)
		require.Less(t, n, uint64(8<<20), c.name)
	}
}
