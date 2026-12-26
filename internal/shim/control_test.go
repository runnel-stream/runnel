package shim

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/stream"
)

func TestPlainLinesAreLogs(t *testing.T) {
	for _, line := range []string{
		"hello",
		"{not json",
		`{"a":1}`,
		`{"runnel":5}`,
		`{"runnel":{"kind":"route"}}`,
		`{"runnel":null}`,
		`["runnel","route"]`,
		"",
		"   ",
	} {
		c, isControl, err := ParseLine([]byte(line))
		require.NoError(t, err, line)
		require.False(t, isControl, line)
		require.Equal(t, Control{}, c, line)
	}
}

func TestPlainHugeLine(t *testing.T) {
	line := bytes.Repeat([]byte("x"), 1<<20)
	_, isControl, err := ParseLine(line)
	require.NoError(t, err)
	require.False(t, isControl)
}

func TestParseRoute(t *testing.T) {
	c, isControl, err := ParseLine([]byte(`{"runnel":"route","port":"error","lines":1}`))
	require.NoError(t, err)
	require.True(t, isControl)
	require.Equal(t, "route", c.Kind)
	require.Equal(t, "error", c.Port)
	require.NotNil(t, c.Lines)
	require.EqualValues(t, 1, *c.Lines)
	require.Nil(t, c.Bytes)
	require.JSONEq(t, `{"runnel":"route","port":"error","lines":1}`, string(c.Raw))
}

func TestParseRouteBytesWithLeadingSpacesAndCR(t *testing.T) {
	c, isControl, err := ParseLine([]byte("   {\"runnel\":\"route\",\"port\":\"out\",\"bytes\":42}\r"))
	require.NoError(t, err)
	require.True(t, isControl)
	require.Equal(t, "route", c.Kind)
	require.NotNil(t, c.Bytes)
	require.EqualValues(t, 42, *c.Bytes)
	require.Nil(t, c.Lines)
	require.Equal(t, `{"runnel":"route","port":"out","bytes":42}`, string(c.Raw))
}

func TestParseCheckpoint(t *testing.T) {
	c, isControl, err := ParseLine([]byte(`{"runnel":"checkpoint","in":{"bytes":7340032},"out":{"bytes":5120000},"state":{"cursor":"abc"}}`))
	require.NoError(t, err)
	require.True(t, isControl)
	require.Equal(t, "checkpoint", c.Kind)
	require.NotNil(t, c.In)
	require.NotNil(t, c.In.Bytes)
	require.Nil(t, c.In.Lines)
	require.EqualValues(t, 7340032, *c.In.Bytes)
	require.NotNil(t, c.Out)
	require.NotNil(t, c.Out.Bytes)
	require.EqualValues(t, 5120000, *c.Out.Bytes)
	require.JSONEq(t, `{"cursor":"abc"}`, string(c.State))
	require.NotEmpty(t, c.Raw)
}

func TestParseExtractorCheckpoint(t *testing.T) {
	c, isControl, err := ParseLine([]byte(`{"runnel":"checkpoint","out":{"lines":0}}`))
	require.NoError(t, err)
	require.True(t, isControl)
	require.Nil(t, c.In)
	require.NotNil(t, c.Out)
	require.NotNil(t, c.Out.Lines)
	require.EqualValues(t, 0, *c.Out.Lines)
	require.Nil(t, c.State)
}

func TestParseCheckpointStateAtLimit(t *testing.T) {
	state := `"` + strings.Repeat("a", stream.MaxStateBytes-2) + `"`
	c, isControl, err := ParseLine([]byte(`{"runnel":"checkpoint","out":{"bytes":1},"state":` + state + `}`))
	require.NoError(t, err)
	require.True(t, isControl)
	require.Len(t, c.State, stream.MaxStateBytes)
}

func TestParseLogAndMetricPassThroughRaw(t *testing.T) {
	for _, line := range []string{
		`{"runnel":"metric","name":"rows","value":12.5}`,
		`{"runnel":"log","level":"warn","msg":"slow"}`,
	} {
		c, isControl, err := ParseLine([]byte(line))
		require.NoError(t, err, line)
		require.True(t, isControl, line)
		require.Equal(t, line, string(c.Raw), line)
	}
	c, _, _ := ParseLine([]byte(`{"runnel":"metric","name":"rows","value":12.5}`))
	require.Equal(t, "metric", c.Kind)
}

func TestRawIsACopy(t *testing.T) {
	line := []byte(`{"runnel":"metric","v":1}`)
	c, _, err := ParseLine(line)
	require.NoError(t, err)
	line[2] = 'X'
	require.Equal(t, `{"runnel":"metric","v":1}`, string(c.Raw))
}

func TestBadControl(t *testing.T) {
	bigState := `"` + strings.Repeat("a", stream.MaxStateBytes-1) + `"`
	for name, line := range map[string]string{
		"route without port":         `{"runnel":"route","lines":1}`,
		"route with empty port":      `{"runnel":"route","port":"","lines":1}`,
		"route with non-string port": `{"runnel":"route","port":7,"lines":1}`,
		"route with both":            `{"runnel":"route","port":"p","lines":1,"bytes":3}`,
		"route with neither":         `{"runnel":"route","port":"p"}`,
		"route zero lines":           `{"runnel":"route","port":"p","lines":0}`,
		"route zero bytes":           `{"runnel":"route","port":"p","bytes":0}`,
		"checkpoint without out":     `{"runnel":"checkpoint","in":{"bytes":1}}`,
		"checkpoint out not object":  `{"runnel":"checkpoint","out":5}`,
		"checkpoint out both":        `{"runnel":"checkpoint","out":{"bytes":1,"lines":1}}`,
		"checkpoint out neither":     `{"runnel":"checkpoint","out":{}}`,
		"checkpoint in neither":      `{"runnel":"checkpoint","in":{},"out":{"bytes":1}}`,
		"checkpoint oversized state": `{"runnel":"checkpoint","out":{"bytes":1},"state":` + bigState + `}`,
		"unknown kind":               `{"runnel":"frobnicate"}`,
		"negative count":             `{"runnel":"route","port":"p","lines":-1}`,
		"negative checkpoint count":  `{"runnel":"checkpoint","out":{"bytes":-5}}`,
		"float count":                `{"runnel":"route","port":"p","bytes":1.5}`,
		"float integral count":       `{"runnel":"route","port":"p","bytes":2.0}`,
		"exponent count":             `{"runnel":"route","port":"p","bytes":1e3}`,
		"string count":               `{"runnel":"route","port":"p","lines":"3"}`,
		"null count":                 `{"runnel":"route","port":"p","lines":null}`,
		"overflowing count":          `{"runnel":"route","port":"p","bytes":18446744073709551616}`,
	} {
		c, isControl, err := ParseLine([]byte(line))
		require.ErrorIs(t, err, ErrBadControl, name)
		require.True(t, isControl, name)
		require.Equal(t, Control{}, c, name)
	}
}

// A node that is not parallel fails on a batch message, valid or not, with
// the text of any unknown kind, as before the kind was defined.
func TestBatchControlOnOrdinaryNodeIsBad(t *testing.T) {
	for name, rest := range map[string]string{
		"valid":     `,"in":{"lines":1},"out":{"bytes":0}`,
		"malformed": ``,
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
			r := e.run("src", 1, sh(fmt.Sprintf(`echo '%s' >&2; sleep 1`, control("batch", rest)))...)
			r.requireExit(ExitBadControl)
			require.Contains(t, r.stderr.String(), `bad control message: "batch": unknown kind`)
		})
	}
}
