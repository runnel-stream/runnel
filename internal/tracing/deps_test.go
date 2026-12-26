package tracing

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The packages that emit spans, and the store client, import only the
// OpenTelemetry API: the SDK and the exporters stay in internal/telemetry.
func TestEmittersImportOnlyTheAPI(t *testing.T) {
	goTool, err := exec.LookPath("go")
	require.NoError(t, err, "the go tool is required to list the packages")
	emitters := map[string]bool{"runnel.stream/runnel/internal/tracing": true, "runnel.stream/runnel/internal/coord": true,
		"runnel.stream/runnel/internal/operator": true, "runnel.stream/runnel/internal/objstore": false}
	for pkg, emits := range emitters {
		out, err := exec.Command(goTool, "list", "-deps", pkg).Output()
		require.NoError(t, err, pkg)
		deps := strings.Fields(string(out))
		if emits {
			require.Contains(t, deps, "runnel.stream/runnel/internal/tracing", pkg)
		}
		for _, p := range deps {
			if strings.HasPrefix(p, "go.opentelemetry.io/") {
				require.False(t, strings.Contains(p, "/sdk") || strings.Contains(p, "/exporters/"), "%s imports %s", pkg, p)
			}
		}
	}
}
