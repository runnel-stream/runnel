package main

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// -rate limits the speed and changes nothing in what is written.
func TestRate(t *testing.T) {
	const n = 300 << 10
	var plain, slow bytes.Buffer
	require.NoError(t, run(&plain, n, 7, 64, 0, ""))
	require.Equal(t, n, plain.Len())

	began := time.Now()
	require.NoError(t, run(&slow, n, 7, 64, 1<<20, ""))
	took := time.Since(began)
	require.Equal(t, plain.Bytes(), slow.Bytes())
	// 300 KiB at 1 MiB/s is due after about 0.29 s.
	require.GreaterOrEqual(t, took, 250*time.Millisecond)
	require.Less(t, took, 3*time.Second)
}

// A rate below the usual chunk size still writes everything.
func TestRateTiny(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, run(&b, 50, 7, 10, 1000, ""))
	require.Equal(t, 50, b.Len())
}
