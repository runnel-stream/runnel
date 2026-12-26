package allowlist

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The package exists so that the operator builds on every platform; its
// tests must not live only in the shim, which does not.
func TestParse(t *testing.T) {
	got, err := Parse(" .Runnel-System.svc.cluster.local, coord-0 ,10.0.0.0/8,fd00::/8,,192.168.1.7,::1")
	require.NoError(t, err)
	require.Equal(t, []string{".runnel-system.svc.cluster.local", "coord-0", "10.0.0.0/8", "fd00::/8", "192.168.1.7", "::1"}, got)
	for _, bad := range []string{"coord-0:7000", "[::1]", "[::1]:7000", "10.0.0.0/33", "10.0.0.0/x", ".", "a b", "host/8", "*.svc"} {
		_, err := Parse(bad)
		require.Error(t, err, bad)
	}
}

func TestParseEmpty(t *testing.T) {
	got, err := Parse("")
	require.NoError(t, err)
	require.Empty(t, got)
	got, err = Parse(" , ,")
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestNormaliseRejectsWhatWouldNeverMatch(t *testing.T) {
	_, err := Normalise([]string{"10.0.0.0/8", "coord-0:7000"})
	require.Error(t, err)
	got, err := Normalise([]string{"Coord-0", ".SVC.cluster.local"})
	require.NoError(t, err)
	require.Equal(t, []string{"coord-0", ".svc.cluster.local"}, got)
}

func TestParseEntrySetsExactlyOneField(t *testing.T) {
	for _, a := range []string{"10.0.0.0/8", "192.168.1.7", "::1", "coord-0", ".svc.cluster.local"} {
		_, err := ParseEntry(a)
		require.NoError(t, err, a)
	}
	for _, bad := range []string{"", ".", "fe80::1%eth0", "a b"} {
		_, err := ParseEntry(bad)
		require.Error(t, err, bad)
	}
}

func TestValidHostName(t *testing.T) {
	require.True(t, ValidHostName("coord-0.runnel-system.svc"))
	require.False(t, ValidHostName("-coord"))
	require.False(t, ValidHostName("coord-"))
	require.False(t, ValidHostName("a..b"))
	require.False(t, ValidHostName(""))
}
