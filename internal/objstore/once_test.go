package objstore

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func infos(keys ...string) []ObjectInfo {
	out := make([]ObjectInfo, len(keys))
	for i, k := range keys {
		out[i] = ObjectInfo{Key: k, Size: int64(i)}
	}
	return out
}

// TestListingYieldsEachKeyOnce: a page source that repeats a key within a
// page, repeats the last key of a page as the first of the next, repeats
// the key the listing began after, and sends a page of nothing but a
// repeat: every key reaches the consumer once, no page is empty.
func TestListingYieldsEachKeyOnce(t *testing.T) {
	var got []string
	var pages int
	fn := onceEach("a", func(page []ObjectInfo) error {
		require.NotEmpty(t, page)
		pages++
		for _, o := range page {
			got = append(got, o.Key)
		}
		return nil
	})
	src := [][]ObjectInfo{infos("a", "b", "c", "c", "d"), infos("d", "e"), infos("e"), infos("f", "f")}
	for _, p := range src {
		require.NoError(t, fn(p))
	}
	require.Equal(t, []string{"b", "c", "d", "e", "f"}, got)
	require.Equal(t, 3, pages, "the page of a repeat only is not passed on")
	require.Equal(t, infos("a", "b", "c", "c", "d"), src[0], "the source's page is not changed")
}

// TestListDirsYieldsEachDirOnce: directories repeated within a page and
// across pages are listed once.
func TestListDirsYieldsEachDirOnce(t *testing.T) {
	pages := map[string]struct {
		dirs []string
		next string
	}{
		"":   {[]string{"x", "x", "y"}, "y0"},
		"y0": {[]string{"y", "z"}, ""},
	}
	got, err := listDirs(context.Background(), "p/", func(_ context.Context, _, startAfter string) ([]string, string, error) {
		p := pages[startAfter]
		return p.dirs, p.next, nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"x", "y", "z"}, got)
}
