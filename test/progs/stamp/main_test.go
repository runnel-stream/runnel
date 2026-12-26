package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStamp(t *testing.T) {
	for _, c := range []struct{ in, out string }{
		{"a\nbc\n", "a\t0000002a\t00000007\nbc\t0000002a\t00000007\n"},
		{"a\nb", "a\t0000002a\t00000007\nb\t0000002a\t00000007"}, // unterminated last line
		{"\n", "\t0000002a\t00000007\n"},
		{"", ""},
	} {
		var out bytes.Buffer
		require.NoError(t, stamp(strings.NewReader(c.in), &out, func() uint32 { return 42 }, 7))
		require.Equal(t, c.out, out.String(), "%q", c.in)
	}
}
