package names

import (
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// URLRefusal finds a string holding "://" at any depth, keys included, and
// names where without quoting it.
func TestURLRefusal(t *testing.T) {
	for _, c := range []struct {
		v    any
		want string
	}{
		{map[string]any{"spec": map[string]any{"format": "json", "pipelines": []any{"etl", "posts to https://x/y"}}}, "spec.pipelines[1]: " + NoURLInBundle},
		{map[string]any{"metadata": map[string]any{"annotations": map[string]any{"runnel.stream/note": "\ufeffHTTP://x"}}},
			`metadata.annotations["runnel.stream/note"]: ` + NoURLInBundle},
		{map[string]any{"metadata": map[string]any{"labels": map[string]any{"ftp://x": "v"}}}, "metadata.labels: " + NoURLInBundle},
		{map[string]any{"a": map[string]any{"z": "z://1", "b": "b://2"}}, "a.b: " + NoURLInBundle},
		{"s3://bucket", NoURLInBundle},
	} {
		require.Equal(t, c.want, URLRefusal(c.v), "%v", c.v)
	}
	for _, v := range []any{
		map[string]any{"spec": map[string]any{"pipelines": []any{"hooks.slack.com"}, "n": 1, "b": true}},
		nil, "a:/b", []any{}, nest(MaxScanDepth - 1),
	} {
		require.Empty(t, URLRefusal(v), "%v", v)
	}
}

// nest is a list nested depth levels deep around "x".
func nest(depth int) any {
	var v any = "x"
	for range depth {
		v = []any{v}
	}
	return v
}

// nestMaps is maps nested depth levels deep, each under a key of n bytes.
func nestMaps(depth, n int) any {
	var v any = "x"
	key := strings.Repeat("k", n)
	for range depth {
		v = map[string]any{key: v}
	}
	return v
}

// allocated is the bytes f allocates.
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// Review: the scan is bounded in depth and memory. Deeper nesting than
// MaxScanDepth is refused with a fixed message whose path is cut at
// maxPathBytes; the scan allocates little however deep or wide the value.
func TestURLRefusalBounded(t *testing.T) {
	deepList := map[string]any{"spec": map[string]any{"pipelines": nest(10_000)}}
	var got string
	n := allocated(func() { got = URLRefusal(deepList) })
	t.Logf("10,000-deep list: %d bytes allocated", n)
	require.Less(t, n, uint64(8<<20))
	require.Equal(t, "spec.pipelines"+strings.Repeat("[0]", MaxScanDepth-2)+": "+TooDeep, got)

	deepMaps := map[string]any{"metadata": nestMaps(1_000, 1_000)}
	n = allocated(func() { got = URLRefusal(deepMaps) })
	t.Logf("1,000-deep maps, 1,000-byte keys: %d bytes allocated", n)
	require.Less(t, n, uint64(8<<20))
	require.True(t, strings.HasSuffix(got, "…: "+TooDeep), got)
	require.LessOrEqual(t, len(strings.TrimSuffix(got, ": "+TooDeep)), maxPathBytes+len("…"))

	// A URL under a long key: the path is cut too.
	long := map[string]any{strings.Repeat("a", 1000): "https://x"}
	got = URLRefusal(long)
	require.Equal(t, strings.Repeat("a", maxPathBytes)+"…: "+NoURLInBundle, got)
}
