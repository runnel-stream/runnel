package trimchaos

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/harness"
)

// membersPickup is how long a coordinator may take to read a changed
// members file: its poll period (cmd/runnel-coordinator's membersPoll,
// 200 ms) and a poll of the test's.
const membersPickup = 200*time.Millisecond + pollEvery

// capRate is soaksrc's pace in TestNoTrimWhileAMemberLacksTheCapability.
const capRate = 16 << 20

// TestNoTrimWhileAMemberLacksTheCapability (review E, uncovered property 1;
// ruling P11): two coordinators, one of which does not announce the trim
// capability (a coordinator of the previous version, as the trim gate sees
// it). While it is a member nothing is trimmed and no checkpoint is
// deleted, for longer than the settle period and several trim intervals,
// though data flows and both checkpoint-mode nodes store more checkpoints
// than cleanup keeps. Then the member is replaced by one that announces
// the capability: the first trim comes no earlier than one settle period
// after that, and does come, within the settle period, the members file's
// pickup and trimWithin.
func TestNoTrimWhileAMemberLacksTheCapability(t *testing.T) {
	if testing.Short() {
		t.Skip("seconds of data flow")
	}
	// keep is how many checkpoints of a node cleanup leaves below its
	// choice (coord's checkpoint cleanup); a node with more than twice as
	// many has some cleanup could delete.
	const keep = 16
	c := harness.Start(t, harness.Options{
		Coordinators:    2,
		Segment:         stream.Options{SegmentBytes: segment, SegmentAge: 100 * time.Millisecond},
		TrimInterval:    trimInterval,
		TrimSettle:      trimSettle,
		BatchLeaseGrace: batchLeaseGrace,
		RetentionSweep:  -1,
		RetentionAdopt:  -1,
		WithoutTrimCap:  []int{1},
	})
	r := c.RunWith(soakNodes(c, 0, capRate), harness.RunOptions{TrimConsumed: true})
	t.Cleanup(r.Stop)
	ctx := context.Background()
	uid := r.Topology().RunUID

	// checkpoints lists node's checkpoint sequence numbers.
	checkpoints := func(node string) []uint64 {
		seqs, err := stream.ListCheckpoints(ctx, c.Store(), c.Prefix(), harness.Namespace, uid, node)
		require.NoError(t, err)
		return seqs
	}
	// Phase 1: a member lacks the capability. Every look: no trim marker,
	// and every checkpoint seen is still there.
	started := time.Now()
	hold := trimSettle + 5*trimInterval + passAllowance
	seen := map[string]map[uint64]bool{"soaksrc": {}, "digest": {}}
	for {
		src, par, err := trimPoints(c, r)
		require.NoError(t, err)
		require.Zero(t, src, "soaksrc's stream trimmed while a member lacks the capability")
		require.Zero(t, par, "par's records trimmed while a member lacks the capability")
		enough := true
		for node, had := range seen {
			now := map[uint64]bool{}
			for _, s := range checkpoints(node) {
				now[s] = true
			}
			for s := range had {
				require.True(t, now[s], "checkpoint %d of %s deleted while a member lacks the capability", s, node)
			}
			seen[node] = now
			enough = enough && len(now) > 2*keep
		}
		select {
		case <-r.Done():
			require.NoError(t, r.Wait(0))
			t.Fatal("the endless run ended")
		default:
		}
		if enough && time.Since(started) > hold {
			break
		}
		require.Less(t, time.Since(started), time.Minute, "the nodes stored too few checkpoints (soaksrc %d, digest %d)",
			len(seen["soaksrc"]), len(seen["digest"]))
		time.Sleep(pollEvery)
	}
	t.Logf("no trim and no checkpoint deleted for %v (settle %v + 5 trim intervals + a pass); checkpoints soaksrc %d, digest %d",
		time.Since(started).Round(time.Millisecond), trimSettle, len(seen["soaksrc"]), len(seen["digest"]))

	// Phase 2: the member is replaced by one that announces the
	// capability. Each coordinator's gate sees every member announce it
	// once it reads its members file (at or after announced), and opens a
	// settle period later; the trims are possible from then (every
	// checkpoint they need is stored), and come within trimWithin.
	announced := time.Now()
	c.AnnounceTrim(1)
	due := announced.Add(membersPickup + trimSettle + trimWithin)
	for {
		at := time.Now()
		src, par, err := trimPoints(c, r)
		require.NoError(t, err)
		if src > 0 || par > 0 {
			require.False(t, at.Before(announced.Add(trimSettle)),
				"trimmed %v after the capability was announced, before the settle period %v", at.Sub(announced), trimSettle)
			t.Logf("the first trim seen %v after the capability was announced (settle %v, due by %v): soaksrc's stream %d, par's records %d",
				at.Sub(announced).Round(time.Millisecond), trimSettle, due.Sub(announced), src, par)
			break
		}
		require.False(t, at.After(due), "no trim %v after the capability was announced", at.Sub(announced))
		time.Sleep(pollEvery)
	}
	r.Stop()
	requireNoFatalExit(t, r)
}
