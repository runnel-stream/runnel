//go:build !brokerfake

package main

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

// The production build has no fake: --fake-ttl is an unknown flag.
func TestNoFakeTTLFlag(t *testing.T) {
	_, err := parseFlags([]string{"--plaintext", "--fake-ttl", "2m"}, io.Discard)
	require.ErrorContains(t, err, "fake-ttl")
	c, err := parseFlags([]string{"--plaintext"}, io.Discard)
	require.NoError(t, err)
	require.Nil(t, c.testMinters)
}
