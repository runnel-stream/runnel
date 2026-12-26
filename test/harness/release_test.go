package harness

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// Release plays the operator: the run is marked ended in its topology and
// released at its owner among two coordinators; the ended object names the
// due hour, and a later HELLO of the run is refused for good.
func TestRelease(t *testing.T) {
	c := Start(t, Options{Coordinators: 2})
	r := c.Run([]Node{
		{ID: "gen", Cmd: []string{c.Prog("gen"), "-bytes", "65536", "-seed", "5"}},
		{ID: "load", Cmd: []string{c.Prog("ctl"), "discard"}, NoOutputs: true,
			Input: &coord.EdgeRef{Node: "gen", Port: "output"}},
	})
	require.NoError(t, r.Wait(time.Minute))
	due := time.Now().Add(90 * time.Minute)
	c.Release(r, due)

	key := coord.EndedKey(names.Product, Namespace, due, r.uid)
	data, _, err := c.Store().Get(context.Background(), key)
	require.NoError(t, err)
	var e coord.Ended
	require.NoError(t, json.Unmarshal(data, &e))
	require.Equal(t, "Succeeded", e.Phase)
	require.True(t, due.UTC().Equal(e.DeleteAfter))
	keys, err := c.Store().List(context.Background(), coord.EndedPrefix(names.Product, Namespace))
	require.NoError(t, err)
	require.Len(t, keys, 1)

	// The released run is not held, and its pods are refused.
	owner := c.OwnerOf(r, 0, 1)
	tokenFile, err := c.issueToken(identity{Namespace: Namespace, RunUID: r.uid, Node: "load", Attempt: 2})
	require.NoError(t, err)
	tok, err := os.ReadFile(tokenFile)
	require.NoError(t, err)
	conn, err := net.Dial("tcp", c.coordinator(owner).addr)
	require.NoError(t, err)
	defer conn.Close()
	f, err := wire.Encode(&wire.Hello{Token: string(tok), Reconnect: true})
	require.NoError(t, err)
	require.NoError(t, wire.WriteFrame(conn, f))
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(10*time.Second)))
	fr, err := wire.ReadFrame(conn)
	require.NoError(t, err)
	m, err := wire.Decode(fr)
	require.NoError(t, err)
	em, ok := m.(*wire.ErrorMsg)
	require.True(t, ok, "want ERROR{auth}, got %#v", m)
	require.Equal(t, wire.KindAuth, em.Kind)
	require.Contains(t, em.Message, "the run has ended")
	require.Empty(t, c.Holder(r))

	// Releasing again changes nothing.
	c.Release(r, due)
	keys, err = c.Store().List(context.Background(), coord.EndedPrefix(names.Product, Namespace))
	require.NoError(t, err)
	require.Len(t, keys, 1)
}

// A run released with afterEnd 0 is gone from the store after the next
// sweep of the coordinator that sweeps its namespace, its ended object
// included; another run of the namespace is untouched.
func TestRetentionDeletesReleasedRun(t *testing.T) {
	c := Start(t, Options{Coordinators: 2, RetentionSweep: 200 * time.Millisecond, RetentionAdopt: -1})
	nodes := func(seed string) []Node {
		return []Node{
			{ID: "gen", Cmd: []string{c.Prog("gen"), "-bytes", "65536", "-seed", seed}},
			{ID: "load", Cmd: []string{c.Prog("ctl"), "discard"}, NoOutputs: true,
				Input: &coord.EdgeRef{Node: "gen", Port: "output"}},
		}
	}
	r := c.Run(nodes("5"))
	kept := c.Run(nodes("6"))
	require.NoError(t, r.Wait(time.Minute))
	require.NoError(t, kept.Wait(time.Minute))
	ctx := context.Background()
	list := func(prefix string) []objstore.ObjectInfo {
		objs, err := c.Store().List(ctx, prefix)
		require.NoError(t, err)
		return objs
	}
	require.NotEmpty(t, list(coord.RunPrefix(names.Product, Namespace, r.uid)))
	keptObjs := list(coord.RunPrefix(names.Product, Namespace, kept.uid))
	require.NotEmpty(t, keptObjs)

	c.Release(r, time.Now())
	require.Eventually(t, func() bool {
		return len(list(coord.RunPrefix(names.Product, Namespace, r.uid))) == 0 &&
			len(list(coord.EndedPrefix(names.Product, Namespace))) == 0
	}, 30*time.Second, 100*time.Millisecond)
	require.Equal(t, keptObjs, list(coord.RunPrefix(names.Product, Namespace, kept.uid)))
}
