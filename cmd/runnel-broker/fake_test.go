//go:build brokerfake

package main

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

// A build with the tag brokerfake takes --fake-ttl: with it, the broker
// mints from the fake; without it, from the real sources.
func TestFakeTTLFlag(t *testing.T) {
	c, err := parseFlags([]string{"--plaintext", "--fake-ttl", "2m"}, io.Discard)
	require.NoError(t, err)
	require.NotNil(t, c.testMinters)
	require.NotNil(t, c.testMinters(), "--fake-ttl 2m")

	c, err = parseFlags([]string{"--plaintext"}, io.Discard)
	require.NoError(t, err)
	require.Nil(t, c.testMinters(), "no --fake-ttl: the real sources")

	_, err = parseFlags([]string{"--plaintext", "--fake-ttl", "-1m"}, io.Discard)
	require.ErrorContains(t, err, "--fake-ttl")
}
