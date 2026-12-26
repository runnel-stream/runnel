package tracing

import (
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func TestRunTraceIDIsTheUID(t *testing.T) {
	const uid = "0f8b2c4e-91d3-4a6b-b7e2-5c1d9a3f6e80"
	id, ok := RunTraceID(uid)
	require.True(t, ok)
	require.Equal(t, "0f8b2c4e91d34a6bb7e25c1d9a3f6e80", hex.EncodeToString(id[:]))
	require.Equal(t, "0f8b2c4e91d34a6bb7e25c1d9a3f6e80", id.String())

	upper, ok := RunTraceID("0F8B2C4E-91D3-4A6B-B7E2-5C1D9A3F6E80")
	require.True(t, ok)
	require.Equal(t, id, upper)

	for _, bad := range []string{"", "run-1", "0f8b2c4e91d34a6bb7e25c1d9a3f6e80", "0f8b2c4e-91d3-4a6b-b7e2-5c1d9a3f6e8",
		"0f8b2c4e-91d3-4a6b-b7e2-5c1d9a3f6e8g", "0f8b2c4e-91d3-4a6b-b7e25-c1d9a3f6e80", "00000000-0000-0000-0000-000000000000"} {
		_, ok := RunTraceID(bad)
		require.False(t, ok, "%q is not a traceable UID", bad)
	}
}

func TestSpanIDsAreStable(t *testing.T) {
	const uid = "0f8b2c4e-91d3-4a6b-b7e2-5c1d9a3f6e80"
	require.Equal(t, AttemptSpanID(uid, "a", 2, 3), AttemptSpanID(uid, "a", 2, 3))
	require.Equal(t, RunSpanID(uid), RunSpanID(uid))
	require.Equal(t, RunSpanID(uid), SpanID(uid))
	require.Equal(t, AttemptSpanID(uid, "a", -1, 1), SpanID(uid, "a", "-1", "1"))

	seen := map[trace.SpanID]string{RunSpanID(uid): "run"}
	for _, node := range []string{"a", "b"} {
		for slot := -1; slot < 3; slot++ {
			for attempt := 1; attempt <= 3; attempt++ {
				id := AttemptSpanID(uid, node, slot, attempt)
				require.True(t, id.IsValid())
				what := fmt.Sprintf("%s/%d/%d", node, slot, attempt)
				require.NotContains(t, seen, id, "%s and %s share a span id", what, seen[id])
				seen[id] = what
			}
		}
	}
	require.NotEqual(t, AttemptSpanID(uid, "a", -1, 1), AttemptSpanID("1f8b2c4e-91d3-4a6b-b7e2-5c1d9a3f6e80", "a", -1, 1))
	// The parts are separated: moving bytes between them changes the id.
	require.NotEqual(t, SpanID("ab", "c"), SpanID("a", "bc"))

	// FNV-1a 64 over the parts joined by 0x00, big-endian.
	require.Equal(t, "af63dc4c8601ec8c", SpanID("a").String())
	require.True(t, SpanID().IsValid(), "never zero")
}
