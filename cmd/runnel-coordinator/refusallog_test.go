package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
)

type fixedAuth struct {
	id  coord.Identity
	err error
}

func (f fixedAuth) Authenticate(context.Context, string) (coord.Identity, error) { return f.id, f.err }

// A refusal is logged with its reason, never the token; a temporary failure
// and a success are not logged.
func TestRefusalLog(t *testing.T) {
	const token = "secret-token-value"
	var b bytes.Buffer
	refused := refusalLog{fixedAuth{err: errors.New("kube: pod a/forged: controlled by run r, which does not exist in its namespace")}, &b}
	_, err := refused.Authenticate(t.Context(), token)
	require.Error(t, err)
	require.Equal(t, `runnel-coordinator: refused a HELLO: "kube: pod a/forged: controlled by run r, which does not exist in its namespace"`+"\n", b.String())

	// Names a tenant chose cannot forge log lines: control characters are
	// escaped, and the refusal stays one line.
	b.Reset()
	forging := refusalLog{fixedAuth{err: errors.New("kube: pod a/p: controlled by run x\nrunnel-coordinator: forged line\rmore")}, &b}
	_, err = forging.Authenticate(t.Context(), token)
	require.Error(t, err)
	require.Equal(t, 1, strings.Count(b.String(), "\n"), "%q", b.String())
	require.True(t, strings.HasSuffix(b.String(), "\n"))
	require.NotContains(t, b.String(), "\r")
	require.Contains(t, b.String(), `controlled by run x\nrunnel-coordinator: forged line\rmore`)
	require.NotContains(t, b.String(), token)

	b.Reset()
	temporary := refusalLog{fixedAuth{err: fmt.Errorf("review: %w", coord.ErrUnavailable)}, &b}
	_, err = temporary.Authenticate(t.Context(), token)
	require.ErrorIs(t, err, coord.ErrUnavailable)
	ok := refusalLog{fixedAuth{id: coord.Identity{Namespace: "a", RunUID: "u", Node: "n", Attempt: 1}}, &b}
	id, err := ok.Authenticate(t.Context(), token)
	require.NoError(t, err)
	require.Equal(t, "n", id.Node)
	require.Empty(t, b.String())

	// An identity the coordinator refuses itself ("invalid identity") is
	// a refusal for good too, logged in the same form.
	b.Reset()
	invalid := refusalLog{fixedAuth{id: coord.Identity{Namespace: "a", RunUID: "u", Node: "a..b", Attempt: 1}}, &b}
	_, err = invalid.Authenticate(t.Context(), token)
	require.NoError(t, err, "the coordinator answers it")
	require.Equal(t, `runnel-coordinator: refused a HELLO: "invalid identity: namespace \"a\", run \"u\", node \"a..b\", attempt 1"`+"\n", b.String())
	require.NotContains(t, b.String(), token)
}
