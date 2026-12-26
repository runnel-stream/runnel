package operator

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
)

// TestSlotsParkAndWake: a caller that gets fewer slots than it wants is
// parked once, in order; each released slot wakes one parked caller; a
// caller that later gets all it wants leaves the list; next wakes a
// parked caller only while a slot is free; the namespace's state is
// dropped when nothing is held or parked.
func TestSlotsParkAndWake(t *testing.T) {
	var s nsSlots
	k := func(n string) types.NamespacedName { return types.NamespacedName{Namespace: "a", Name: n} }
	require.Equal(t, 2, s.acquireOrPark("a", 2, 2, k("r1")))
	require.Zero(t, s.acquireOrPark("a", 1, 2, k("r2")))
	require.Zero(t, s.acquireOrPark("a", 1, 2, k("r3")))
	require.Zero(t, s.acquireOrPark("a", 1, 2, k("r2")), "parked once")
	require.Equal(t, 2, s.parkedCount("a"))

	w, ok := s.release("a", 1)
	require.True(t, ok)
	require.Equal(t, k("r2"), w, "first parked, first woken")
	// r3 is served by a pass of its own (another event) and leaves.
	require.Equal(t, 1, s.acquireOrPark("a", 1, 2, k("r3")))
	require.Zero(t, s.parkedCount("a"))
	_, ok = s.release("a", 1)
	require.False(t, ok, "r3 left the list")

	// One slot is held (r1's). r4 wants 3, gets the free one, and parks.
	require.Equal(t, 1, s.acquireOrPark("a", 3, 2, k("r4")))
	_, ok = s.next("a", 2)
	require.False(t, ok, "no slot is free: next wakes no one")
	s.mu.Lock()
	s.ns["a"].used-- // a slot frees without a release's wake
	s.mu.Unlock()
	w, ok = s.next("a", 2)
	require.True(t, ok)
	require.Equal(t, k("r4"), w)
	_, ok = s.next("a", 2)
	require.False(t, ok, "nobody left")

	s.release("a", 1)
	require.Zero(t, s.inFlight("a"))
	s.mu.Lock()
	require.Empty(t, s.ns, "nothing held or parked: no state")
	s.mu.Unlock()
}
