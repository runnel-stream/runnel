package batch

import (
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

var fixture = Key{Prefix: "runnel", Namespace: "ns1", RunUID: "uid-1", Node: "embed"}

func TestKeys(t *testing.T) {
	e := Execution{Slot: 3, Attempt: 2, Seq: 17}
	require.Equal(t, "s3-a2-17", e.String())

	const np = "runnel/ns1/runs/uid-1/nodes/embed/"
	require.Equal(t, np+"batches/cut/00000000000000001024", cutKey(fixture, 1024))
	require.Equal(t, np+"batches/out/00000000000000001024/s3-a2-17/out/00000000000000000005.part",
		PartKey(fixture, 1024, e, "out", 5))
	require.Equal(t, np+"batches/commit/00000000000000001024", commitKey(fixture, 1024))
	require.Equal(t, np+"batches/fail/00000000000000001024/s3-a2-17", failureKey(fixture, 1024, e))
	require.Equal(t, np+"ports/out/released/00000000000000000300.00000000000000001024",
		releaseKey(fixture, "out", 300, 1024))

	out, in, ok := ParseReleaseKey(releaseKey(fixture, "out", 300, 1024))
	require.True(t, ok)
	require.Equal(t, uint64(300), out)
	require.Equal(t, uint64(1024), in)
	for _, bad := range []string{
		np + "ports/out/released/300.1024",
		np + "ports/out/released/00000000000000000300.00000000000000001024.json",
		np + "ports/out/released/00000000000000000300",
		np + "ports/out/released/0000000000000000030x.00000000000000001024",
		np + "ports/out/released/99999999999999999999.00000000000000001024", // overflows uint64
	} {
		_, _, ok := ParseReleaseKey(bad)
		require.False(t, ok, bad)
	}

	// Round trip, including the extremes.
	for _, e := range []Execution{{}, {Slot: math.MaxInt, Attempt: math.MaxInt, Seq: math.MaxUint64}, e} {
		got, ok := ParseExecution(e.String())
		require.True(t, ok, e.String())
		require.Equal(t, e, got)
	}

	// Hostile numbers render as digits, letters and dashes only, never a
	// path separator, and do not parse back.
	for _, e := range []Execution{
		{Slot: -1, Attempt: 0, Seq: 0},
		{Slot: 0, Attempt: math.MinInt, Seq: math.MaxUint64},
		{Slot: math.MinInt, Attempt: -7, Seq: 1},
	} {
		s := e.String()
		require.NotContains(t, s, "/")
		require.Equal(t, "", strings.Trim(s, "sa-0123456789"), s)
		_, ok := ParseExecution(s)
		require.False(t, ok, s)
	}
	for _, bad := range []string{
		"", "s1-a2", "s1-a2-3-4", "s01-a2-3", "s1-a02-3", "s1-a2-03", "s1-a2-3x", "s1-b2-3",
		"x1-a2-3", "s-a2-3", "s1-a-3", "s1-a2-", "s1-a2-3/..", "s+1-a2-3",
		"s99999999999999999999-a1-1", "s1-a1-99999999999999999999",
	} {
		_, ok := ParseExecution(bad)
		require.False(t, ok, bad)
	}
}
