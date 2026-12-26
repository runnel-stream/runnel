package local

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPreflight(t *testing.T) {
	d := &fakeDocker{out: "2 4294967296\n"}
	m, err := Preflight(context.Background(), d)
	require.NoError(t, err)
	require.Equal(t, Machine{CPUs: 2, MemBytes: 4 << 30}, m)
	require.Equal(t, [][]string{{"info", "--format", "{{.NCPU}} {{.MemTotal}}"}}, d.calls)

	// Docker Desktop set to 4 GB reports somewhat less than 4 GiB.
	for _, out := range []string{"2 4109926400\n", "2 3758096384\n"} {
		_, err := Preflight(context.Background(), &fakeDocker{out: out})
		require.NoError(t, err, "%q", out)
	}

	for name, tc := range map[string]struct{ out, want string }{
		"both short":    {"1 3221225472\n", "Docker has 1 CPU and 3.0 GiB; Runnel needs 2 CPUs and 4 GiB"},
		"one CPU":       {"1 8589934592\n", "Docker has 1 CPU and 8.0 GiB; Runnel needs 2 CPUs and 4 GiB"},
		"3 GiB":         {"4 3221225472\n", "Docker has 4 CPUs and 3.0 GiB; Runnel needs 2 CPUs and 4 GiB"},
		"a byte short":  {"2 3758096383\n", "Docker has 2 CPUs and 3.4 GiB; Runnel needs 2 CPUs and 4 GiB"},
		"daemon absent": {"0 0\n", "Docker is not running (docker info failed: it reported no CPUs)"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Preflight(context.Background(), &fakeDocker{out: tc.out})
			require.EqualError(t, err, tc.want)
		})
	}

	cause := errors.New("exit status 1: Cannot connect to the Docker daemon")
	_, err = Preflight(context.Background(), &fakeDocker{err: cause})
	require.EqualError(t, err, "Docker is not running (docker info failed: exit status 1: Cannot connect to the Docker daemon)")
	require.ErrorIs(t, err, cause)

	for _, out := range []string{"", "\n", "4", "four 4294967296", "4 lots", "4 4294967296 more", "-1 4294967296"} {
		_, err := Preflight(context.Background(), &fakeDocker{out: out})
		require.ErrorContains(t, err, "docker info answered", "%q", out)
	}
}
