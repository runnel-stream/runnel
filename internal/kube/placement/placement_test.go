package placement

import (
	"flag"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func TestParseNodeSelector(t *testing.T) {
	sel, err := ParseNodeSelector([]string{"a.b/c=d", "runnel.stream/system=true", "empty="})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a.b/c": "d", "runnel.stream/system": "true", "empty": ""}, sel)

	sel, err = ParseNodeSelector(nil)
	require.NoError(t, err)
	require.Nil(t, sel, "no terms, no selector")

	for _, bad := range [][]string{
		{"novalue"},
		{"bad key!=x"},
		{"=x"},
		{"k=bad value"},
		{"k=a", "k=b"},
	} {
		_, err := ParseNodeSelector(bad)
		require.Error(t, err, "%q", bad)
		require.Contains(t, err.Error(), bad[len(bad)-1], "the error names the value")
	}
}

func TestParseTolerations(t *testing.T) {
	tols, err := ParseTolerations([]string{"runnel.stream/system=true:NoSchedule", "k:NoExecute", "x=:PreferNoSchedule"})
	require.NoError(t, err)
	require.Equal(t, []corev1.Toleration{
		{Key: "runnel.stream/system", Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule},
		{Key: "k", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
		{Key: "x", Operator: corev1.TolerationOpEqual, Value: "", Effect: corev1.TaintEffectPreferNoSchedule},
	}, tols)

	tols, err = ParseTolerations(nil)
	require.NoError(t, err)
	require.Nil(t, tols)

	_, err = ParseTolerations([]string{"k=v:NoSchedule", "k=v:NoSchedule"})
	require.ErrorContains(t, err, `"k=v:NoSchedule": given twice`)
	_, err = ParseTolerations([]string{"k=v:NoSchedule", "k:NoSchedule", "k=v:NoExecute"})
	require.NoError(t, err, "a different operator or effect is another toleration")

	for _, bad := range []string{"a=b:Sometimes", "a=b", "k", ":NoSchedule", "bad key!:NoSchedule", "k=bad value:NoSchedule", "k=v:"} {
		_, err := ParseTolerations([]string{bad})
		require.Error(t, err, bad)
		require.Contains(t, err.Error(), bad, "the error names the value")
	}
}

// FormatToleration gives back the string ParseTolerations reads.
func TestFormatTolerationRoundTrips(t *testing.T) {
	for _, s := range []string{"runnel.stream/system=true:NoSchedule", "k:NoExecute", "x=:PreferNoSchedule"} {
		tols, err := ParseTolerations([]string{s})
		require.NoError(t, err)
		require.Equal(t, s, FormatToleration(tols[0]))
	}
}

// Args renders what AddFlags parses back: selector terms sorted by key,
// tolerations in their given order, both in canonical form.
func TestArgsRoundTripThroughFlags(t *testing.T) {
	sel := map[string]string{"z": "1", "a.b/c": "d"}
	tols := []corev1.Toleration{
		{Key: "runnel.stream/system", Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule},
		{Key: "k", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
	}
	args := Args(ApplierSelectorFlag, ApplierTolerationFlag, sel, tols)
	require.Equal(t, []string{
		"--applier-node-selector=a.b/c=d",
		"--applier-node-selector=z=1",
		"--applier-toleration=runnel.stream/system=true:NoSchedule",
		"--applier-toleration=k:NoExecute",
	}, args)
	require.Empty(t, Args(ApplierSelectorFlag, ApplierTolerationFlag, nil, nil))

	fs := flag.NewFlagSet("x", flag.ContinueOnError)
	f := AddFlags(fs, ApplierSelectorFlag, ApplierTolerationFlag, "the applier")
	require.NoError(t, fs.Parse(args))
	gotSel, gotTols, err := f.Parse()
	require.NoError(t, err)
	require.Equal(t, sel, gotSel)
	require.Equal(t, tols, gotTols)

	fs = flag.NewFlagSet("x", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f = AddFlags(fs, ApplierSelectorFlag, ApplierTolerationFlag, "the applier")
	require.NoError(t, fs.Parse([]string{"--applier-toleration", "a=b:Sometimes"}))
	_, _, err = f.Parse()
	require.ErrorContains(t, err, `--applier-toleration "a=b:Sometimes"`)
}
