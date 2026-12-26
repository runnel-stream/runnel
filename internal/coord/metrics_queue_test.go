package coord

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/queue"
)

// TestQueueInstrumentsRegistered: the queue instruments live on the
// namespace's meter, labelled namespace and queue; pushes count created
// and exists only; the items gauge shows the last stats of each queue and
// forgets a queue that is gone.
func TestQueueInstrumentsRegistered(t *testing.T) {
	m, collect := testMetrics(t)
	m.QueuePush("team-a", "q1", "created", 3)
	m.QueuePush("team-a", "q1", "exists", 2)
	m.QueuePush("team-a", "q1", "busy", 5)
	m.QueuePush("team-a", "q1", "error", 5)
	m.QueuePush("team-a", "q1", "created", 0)
	m.QueueRefused("team-a", "q1")
	m.QueueRefused("team-b", "q9")
	m.QueueAttempt("team-a", "q1", queue.OutcomeSucceeded)
	m.QueueAttempt("team-a", "q1", queue.OutcomeTimeout)
	m.QueueStarted("team-a", "q1", 3*time.Second)
	m.QueueItems("team-a", "q1", queue.Stats{Waiting: 4, Running: 1, Failed: 2})
	m.QueueItems("team-a", "q2", queue.Stats{Done: 7})
	m.QueueItems("team-a", "q2", queue.Stats{Done: 8}) // the last call counts

	rm := collect()
	q1 := []string{attrNamespace, "team-a", attrQueue, "q1"}
	v, ok := value(rm, metricQueuePushes, append(q1, attrResult, "created")...)
	require.True(t, ok)
	require.EqualValues(t, 3, v)
	v, _ = value(rm, metricQueuePushes, append(q1, attrResult, "exists")...)
	require.EqualValues(t, 2, v)
	v, _ = value(rm, metricQueuePushes, q1...)
	require.EqualValues(t, 5, v, "busy and error are not counted")

	v, _ = value(rm, metricQueueRefused, q1...)
	require.EqualValues(t, 1, v)
	v, _ = value(rm, metricQueueRefused, attrNamespace, "team-b", attrQueue, "q9")
	require.EqualValues(t, 1, v)

	v, _ = value(rm, metricQueueAttempts, append(q1, attrOutcome, string(queue.OutcomeTimeout))...)
	require.EqualValues(t, 1, v)
	v, _ = value(rm, metricQueueAttempts, q1...)
	require.EqualValues(t, 2, v)

	require.EqualValues(t, 1, count(rm, metricQueueStartDelay, q1...))

	v, _ = value(rm, metricQueueItems, append(q1, attrState, "waiting")...)
	require.EqualValues(t, 4, v)
	v, _ = value(rm, metricQueueItems, append(q1, attrState, "failed")...)
	require.EqualValues(t, 2, v)
	v, ok = value(rm, metricQueueItems, append(q1, attrState, "done")...)
	require.True(t, ok, "every state has its series")
	require.EqualValues(t, 0, v)
	v, _ = value(rm, metricQueueItems, attrNamespace, "team-a", attrQueue, "q2", attrState, "done")
	require.EqualValues(t, 8, v)

	// Each queue instrument lives in its namespace's scope.
	for _, sm := range rm.ScopeMetrics {
		for _, x := range sm.Metrics {
			if x.Name == metricQueueRefused {
				require.Contains(t, []string{"runnel.stream/namespace/team-a", "runnel.stream/namespace/team-b"}, sm.Scope.Name)
			}
		}
	}

	m.QueueGone("team-a", "q2")
	rm = collect()
	_, ok = value(rm, metricQueueItems, attrNamespace, "team-a", attrQueue, "q2")
	require.False(t, ok, "a queue gone has no items series")
	_, ok = value(rm, metricQueueItems, q1...)
	require.True(t, ok)

	var nilm *Metrics // records nothing
	nilm.QueuePush("a", "b", "created", 1)
	nilm.QueueRefused("a", "b")
	nilm.QueueAttempt("a", "b", queue.OutcomeFailed)
	nilm.QueueStarted("a", "b", time.Second)
	nilm.QueueItems("a", "b", queue.Stats{})
	nilm.QueueGone("a", "b")
}

// TestQueueItemsGaugeForgetsStaleQueues: a queue QueueItems has not fed for
// longer than queueStale has no items series any more, and its entry is
// gone; feeding it again brings it back.
func TestQueueItemsGaugeForgetsStaleQueues(t *testing.T) {
	m, collect := testMetrics(t)
	now := time.Unix(1_000_000, 0)
	m.now = func() time.Time { return now }
	q1 := []string{attrNamespace, "team-a", attrQueue, "q1"}
	q2 := []string{attrNamespace, "team-a", attrQueue, "q2"}
	m.QueueItems("team-a", "q1", queue.Stats{Waiting: 3})
	m.QueueItems("team-a", "q2", queue.Stats{Done: 1})

	v, ok := value(collect(), metricQueueItems, append(q1, attrState, "waiting")...)
	require.True(t, ok)
	require.EqualValues(t, 3, v)

	now = now.Add(queueStale)
	m.QueueItems("team-a", "q2", queue.Stats{Done: 2}) // q2 is still fed
	rm := collect()
	_, ok = value(rm, metricQueueItems, q1...)
	require.True(t, ok, "exactly queueStale old is still reported")

	now = now.Add(time.Second)
	rm = collect()
	_, ok = value(rm, metricQueueItems, q1...)
	require.False(t, ok, "not fed for longer than queueStale")
	v, ok = value(rm, metricQueueItems, append(q2, attrState, "done")...)
	require.True(t, ok)
	require.EqualValues(t, 2, v)
	i := m.forQueue("team-a")
	i.mu.Lock()
	_, kept := i.stats["q1"]
	i.mu.Unlock()
	require.False(t, kept, "the stale entry is forgotten")

	m.QueueItems("team-a", "q1", queue.Stats{Waiting: 5})
	v, ok = value(collect(), metricQueueItems, append(q1, attrState, "waiting")...)
	require.True(t, ok, "fed again, reported again")
	require.EqualValues(t, 5, v)
}
