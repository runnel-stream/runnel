package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/harness"
)

// sealKillTries bounds the runs TestKillAfterSeal makes until one kill
// lands after the seal and before the node exits on its own.
const sealKillTries = 20

// sealKillPorts are the router's ports, one per first letter of gen's
// lines; sealKillRoute routes the lines to them; sealKillCats are the
// ports read downstream.
var (
	sealKillPorts, sealKillRoute = letterPorts()
	sealKillCats                 = []string{"a", "m", "z"}
)

func letterPorts() ([]string, string) {
	var ports, routes []string
	for b := byte('a'); b <= 'z'; b++ {
		ports = append(ports, string(b))
		routes = append(routes, fmt.Sprintf("%c-%c:%c", b, b, b))
	}
	return ports, "route=" + strings.Join(routes, ",")
}

// TestKillAfterSeal (F1, R47): a node killed right after its first output
// was sealed, before its other outputs were sealed or every EOS echo
// reached it, is replaced without failing the run: the replacement finds
// the node complete (the coordinator seals what is left), and every stream
// is exact. The node is a router with a port per letter: the coordinator
// seals its ports one after the other, which leaves a window for the kill.
func TestKillAfterSeal(t *testing.T) {
	const size = 4 << 20
	for _, tc := range []struct {
		mode  stream.Mode
		extra []string
	}{{stream.ModeReplay, nil}, {stream.ModeCheckpoint, []string{"ckpt-every=2000"}}} {
		t.Run(string(tc.mode), func(t *testing.T) {
			c := harness.Start(t, harness.Options{})
			want := map[string]harness.Digest{}
			for _, p := range sealKillPorts {
				want[p] = pipeDigest(t, genCmd(c, size, 31), []string{"grep", "^" + p})
			}
			nodes := []harness.Node{
				{ID: "gen", Cmd: genCmd(c, size, 31)},
				{ID: "x", Cmd: append([]string{c.Prog("ctl"), sealKillRoute}, tc.extra...), Mode: tc.mode,
					Outputs: sealKillPorts, Input: edge("gen")},
			}
			for _, p := range sealKillCats {
				nodes = append(nodes, harness.Node{ID: "cat-" + p, Cmd: []string{"cat"},
					Input: &coord.EdgeRef{Node: "x", Port: p}})
			}
			for try := 1; try <= sealKillTries; try++ {
				r := c.Run(nodes)
				deadline := time.Now().Add(time.Minute)
				for !r.Sealed("x", sealKillPorts[0]) {
					require.True(t, time.Now().Before(deadline), "x not sealed within a minute")
				}
				r.Kill("x")
				require.NoError(t, r.Wait(2*time.Minute), "run with x killed after its first seal")
				for _, p := range sealKillPorts {
					require.Equal(t, want[p], r.StreamDigest("x", p), "x/%s", p)
					require.True(t, r.Sealed("x", p), "x/%s sealed", p)
				}
				for _, p := range sealKillCats {
					require.Equal(t, want[p], r.StreamDigest("cat-"+p, "output"), "cat-%s", p)
				}
				if r.Attempts("x") == 1 {
					t.Logf("try %d: x exited before the kill", try)
					continue
				}
				require.Equal(t, 2, r.Attempts("x"))
				st, found, err := r.Status("x")
				require.NoError(t, err)
				require.True(t, found)
				require.True(t, st.Done)
				require.Equal(t, 2, st.Attempt)
				t.Logf("try %d: x killed after its first seal and replaced", try)
				return
			}
			t.Fatalf("no kill landed between x's first seal and its exit in %d runs", sealKillTries)
		})
	}
}

// TestKillBetweenSealsNonDeterministic (R47): a non-deterministic node with
// two output ports, killed together with the coordinator after its first
// port was sealed and before the seal of its second was complete, is not
// run again: every input line is on exactly one port, as the attempt that
// sealed the first port routed it. A seal writes the port's successor key
// and then its sealed.json; the store gate holds one of the two writes of
// the second port's seal, so the kill always lands inside that seal:
//
//   - key held: the seal of b never reached the store. The new coordinator
//     finds a sealed and b not, and seals b itself, sealed.json included.
//   - sealed.json held: the seal of b was cut between its key and its
//     sealed.json. b is sealed by the key alone, as every reader of the
//     store sees it; the new coordinator finds both ports sealed and the
//     node complete, and nobody writes b's sealed.json later.
func TestKillBetweenSealsNonDeterministic(t *testing.T) {
	const size = 2 << 20 // 32768 input lines, not a multiple of -every
	ports := []string{"a", "b"}
	// The run's only node x writes its first attempt as epoch 1 (epochs are
	// numbered from 1, and x is not restarted before the seal), so the seal
	// of b writes b's successor key of epoch 1. bKey is that key's suffix
	// below the run, nodes/x/ports/b/next/0000000001, computed from
	// stream.SuccessorKey so that it follows the key's layout.
	ref := stream.Key{Node: "x", Port: "b"}
	bKey := "nodes/x/ports/b/" + strings.TrimPrefix(stream.SuccessorKey("", ref, 1), stream.PortPrefix("", ref))
	for _, cut := range []struct {
		name string
		held string // the suffix of the key of the write the gate holds
		// keyLanded says whether b's successor key is in the store when the
		// coordinator dies, and so whether b is sealed then.
		keyLanded bool
	}{{"key held", bKey, false}, {"sealed.json held", "nodes/x/ports/b/sealed.json", true}} {
		for _, tc := range []struct {
			mode  stream.Mode
			every string
		}{{stream.ModeCheckpoint, "2000"}, {stream.ModeAtomic, "0"}} {
			t.Run(cut.name+"/"+string(tc.mode), func(t *testing.T) {
				c := harness.Start(t, harness.Options{StoreGate: true})
				held, release := c.HoldWrites(cut.held)
				defer release()
				r := c.Run([]harness.Node{
					{ID: "gen", Cmd: genCmd(c, size, 33)},
					{ID: "x", Cmd: []string{c.Prog("ndckpt"), "-every", tc.every, "-ports", strings.Join(ports, ",")},
						Mode: tc.mode, Outputs: ports, Input: edge("gen")},
				})
				select {
				case <-held:
				case <-r.Done():
					t.Fatalf("run finished before x sealed b: %v", r.Wait(0))
				case <-time.After(2 * time.Minute):
					t.Fatal("x did not seal b within two minutes")
				}
				require.True(t, r.Sealed("x", "a"), "a sealed before b")
				c.KillCoordinator()
				require.True(t, r.Kill("x"), "x exited before the kill")
				release()
				require.Equal(t, cut.keyLanded, r.Sealed("x", "b"), "b sealed when the coordinator died")
				require.False(t, r.HasSealedJSON("x", "b"), "b's held seal landed")
				c.StartCoordinator()

				require.NoError(t, r.Wait(2*time.Minute), "run with x killed between its seals")
				for _, p := range ports {
					require.True(t, r.Sealed("x", p), "x/%s sealed", p)
				}
				require.True(t, r.HasSealedJSON("x", "a"), "a has its sealed.json")
				// The new coordinator seals only a stream not sealed yet: b's
				// sealed.json exists only when the new coordinator sealed b.
				require.Equal(t, !cut.keyLanded, r.HasSealedJSON("x", "b"), "b has its sealed.json")
				require.Equal(t, 2, r.Attempts("x"))
				st, found, err := r.Status("x")
				require.NoError(t, err)
				require.True(t, found)
				require.True(t, st.Done)
				require.Equal(t, 2, st.Attempt)
				checkNDPorts(t, r, "x", ports, size/genLine)
			})
		}
	}
}
