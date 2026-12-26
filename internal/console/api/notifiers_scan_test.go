package api

import (
	"bytes"
	"encoding/json"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
)

func allocatedBytes(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// decodeObject decodes body as readObject does.
func decodeObject(t *testing.T, body string) map[string]any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader([]byte(body)))
	dec.UseNumber()
	var obj map[string]any
	require.NoError(t, dec.Decode(&obj))
	return obj
}

// Review: a deeply nested Notifier is refused quickly and in little
// memory: a deep spec.pipelines by the shape checks, before any recursive
// scan; deep metadata by the bounded scan, with a fixed message.
func TestCheckNotifierObjectBounded(t *testing.T) {
	list := `{"apiVersion":"runnel.stream/v1alpha1","kind":"Notifier","metadata":{"name":"ops"},` +
		`"spec":{"format":"json","secretRef":{"name":"hook"},"pipelines":` +
		strings.Repeat("[", 9_500) + `"x"` + strings.Repeat("]", 9_500) + `}}`
	key := `{"` + strings.Repeat("k", 1_000) + `":`
	maps := `{"apiVersion":"runnel.stream/v1alpha1","kind":"Notifier","metadata":{"name":"ops","x":` +
		strings.Repeat(key, 980) + `"x"` + strings.Repeat("}", 980) + `},` +
		`"spec":{"format":"json","secretRef":{"name":"hook"}}}`
	for _, c := range []struct{ name, body, want string }{
		{"19 KB nested list", list, "spec.pipelines[0] is not a valid Pipeline name"},
		{"985 KB nested maps", maps, names.TooDeep},
	} {
		obj := decodeObject(t, c.body)
		var err error
		n := allocatedBytes(func() { _, err = checkNotifierObject(obj) })
		t.Logf("%s (%d bytes): checkNotifierObject allocated %d bytes", c.name, len(c.body), n)
		require.Error(t, err, c.name)
		require.Contains(t, err.Error(), c.want, c.name)
		require.LessOrEqual(t, len(err.Error()), 400, c.name)
		require.Less(t, n, uint64(8<<20), c.name)
	}
}
