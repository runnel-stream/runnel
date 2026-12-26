package main

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCopyUntil(t *testing.T) {
	for _, c := range []struct {
		in, poison, out string
		hit             bool
	}{
		{"a\nb\nc\n", "x", "a\nb\nc\n", false},
		{"a\nb\nc\n", "b", "a\n", true},
		{"a\nb", "b", "a\n", true},           // unterminated last line
		{"a\nbb\nb\n", "b", "a\nbb\n", true}, // whole lines only
		{"", "b", "", false},
		{"a\n\nc\n", "", "a\n", true}, // the empty line
	} {
		var out bytes.Buffer
		hit, err := copyUntil(strings.NewReader(c.in), &out, c.poison)
		require.NoError(t, err)
		require.Equal(t, c.hit, hit, "%q / %q", c.in, c.poison)
		require.Equal(t, c.out, out.String(), "%q / %q", c.in, c.poison)
	}
}

func TestLineIsRequired(t *testing.T) {
	var stderr bytes.Buffer
	require.Equal(t, 2, run(nil, strings.NewReader("a\n"), io.Discard, &stderr))
	require.Contains(t, stderr.String(), "-line is required")
	var out bytes.Buffer
	require.Equal(t, 0, run([]string{"-line", "x"}, strings.NewReader("a\n"), &out, io.Discard))
	require.Equal(t, "a\n", out.String())
	require.Equal(t, 1, run([]string{"-line", "a"}, strings.NewReader("a\n"), io.Discard, io.Discard))
}
