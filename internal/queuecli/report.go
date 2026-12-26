package queuecli

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

// Waiting for a push.
const (
	pollEvery = 2 * time.Second
	// maxPollBackoff is the longest pause between polls while the
	// coordinator cannot be reached: the pause starts at pollEvery and
	// doubles up to it.
	maxPollBackoff = 30 * time.Second
	// settle is how long after the last push answer an idle reading is
	// believed: the coordinator reuses its counts of waiting, retrying and
	// running items for up to 10 s, so an idle reading taken sooner may
	// predate the push. One idle reading at least settle after the last
	// answer ends the wait.
	settle = 11 * time.Second
	// lostNoticeEvery is how often the line saying the coordinator is lost
	// is repeated while it stays lost.
	lostNoticeEvery = 5 * time.Minute
)

// waitAndReport waits until the queue is idle (or timeout, when not 0,
// has passed), then prints the report of the items of rep. It returns
// whether an item of the push failed or was dropped, or the wait timed out.
//
// A poll that fails is repeated for as long as the wait lasts (until
// timeout or ctx ends): a busy answer after the time it asks for; a
// coordinator that cannot be reached or answers another error, or that
// refuses a token that can change (a token file, the pod's, a minted one),
// with a pause growing from pollEvery to maxPollBackoff. One line on
// stderr says the coordinator is lost, repeated every lostNoticeEvery
// while it stays lost with how long it has been, and one that it is back. Only a
// refusal (401 or 403) of a fixed token (RUNNEL_QUEUE_TOKEN) or a queue
// that does not exist ends the wait at once.
func (s *sys) waitAndReport(ctx context.Context, c *command, rep *pushReport, timeout time.Duration) (bool, error) {
	start := s.clock.Now()
	var last queue.Stats
	known, timedOut := false, false
	var backoff time.Duration // the pause after a failed poll; 0: the last poll was answered
	var lostAt, toldAt time.Time // when the coordinator was lost, and when that was last said
	lastSeen := func() string {
		if !known {
			return ""
		}
		return fmt.Sprintf("; last seen: %d waiting, %d retrying, %d running", last.Waiting, last.Retrying, last.Running)
	}
wait:
	for {
		st, err := c.cl.Stats(ctx)
		var be *queueapi.BusyError
		refused := errors.Is(err, queueapi.ErrUnauthenticated) || errors.Is(err, queueapi.ErrForbidden)
		switch {
		case err == nil:
			if backoff > 0 {
				fmt.Fprintf(s.stderr, "runnel: the coordinator answers again; waiting on\n")
				backoff = 0
			}
		case ctx.Err() != nil:
			return false, ctx.Err()
		case errors.Is(err, queueapi.ErrNoQueue):
			return false, c.callError(err)
		case refused && c.t.fixedToken:
			return false, unreachablef("the token was refused while waiting (%v); the items keep running: run `runnel queue stats %s`%s",
				err, c.queue, lastSeen())
		default:
			d := pollEvery
			if errors.As(err, &be) {
				d = max(be.RetryAfter, minRetryAfter)
			} else {
				what := "cannot be reached"
				if refused {
					what = "refused the token (it is read again for every poll)"
				}
				now := s.clock.Now()
				if backoff == 0 {
					fmt.Fprintf(s.stderr, "runnel: the coordinator %s: %v; the items keep running; asking again until it answers%s\n",
						what, err, lastSeen())
					backoff, lostAt, toldAt = pollEvery, now, now
				} else {
					backoff = min(2*backoff, maxPollBackoff)
					if now.Sub(toldAt) >= lostNoticeEvery {
						fmt.Fprintf(s.stderr, "runnel: the coordinator still %s, for %v now: %v; the items keep running; asking again%s\n",
							what, now.Sub(lostAt).Round(time.Second), err, lastSeen())
						toldAt = now
					}
				}
				d = backoff
			}
			if timeout > 0 {
				left := start.Add(timeout).Sub(s.clock.Now())
				if left <= 0 {
					timedOut = true
					break wait
				}
				d = min(d, left)
			}
			if err := s.clock.Sleep(ctx, d); err != nil {
				return false, err
			}
			continue
		}
		last, known = st, true
		now := s.clock.Now()
		if st.Waiting == 0 && st.Retrying == 0 && st.Running == 0 && now.Sub(rep.lastAnswer) >= settle {
			break wait
		}
		if timeout > 0 && !now.Before(start.Add(timeout)) {
			timedOut = true
			break wait
		}
		if err := s.clock.Sleep(ctx, pollEvery); err != nil {
			return false, err
		}
	}
	if timedOut && backoff > 0 {
		// Nothing more can be read: the report needs the coordinator.
		fmt.Fprintf(s.stderr, "runnel: stopped waiting after %v; the coordinator has not answered since it was lost%s; the items keep running\n",
			timeout, lastSeen())
		return true, nil
	}

	// Every figure counts items, the ids of this push: a repeated line is
	// one item, and its first answer decides whether it was skipped.
	skippedID := func(p pushed) bool { return p.result == "exists" && p.state == queue.StateDone }
	skipped := 0
	for _, p := range rep.ids {
		if skippedID(p) {
			skipped++
		}
	}
	pick := func(st queue.State) ([]queueapi.ItemView, error) {
		all, err := s.listAll(ctx, c, st, 0)
		if err != nil {
			return nil, err
		}
		var mine []queueapi.ItemView
		seen := map[string]bool{}
		for _, it := range all {
			if p, ok := rep.ids[it.ID]; ok && !skippedID(p) && !seen[it.ID] {
				seen[it.ID] = true
				mine = append(mine, it)
			}
		}
		sort.Slice(mine, func(i, j int) bool { return label(mine[i]) < label(mine[j]) })
		return mine, nil
	}
	failed, err := pick(queue.StateFailed)
	if err != nil {
		return false, err
	}
	dropped, err := pick(queue.StateDropped)
	if err != nil {
		return false, err
	}
	if timedOut {
		fmt.Fprintf(s.stderr, "runnel: stopped waiting after %v: the queue still has %d waiting, %d retrying, %d running\n",
			timeout, last.Waiting, last.Retrying, last.Running)
	} else {
		fmt.Fprintf(s.stdout, "%-9s%d\n", "done", max(0, len(rep.ids)-skipped-len(failed)-len(dropped)))
	}
	fmt.Fprintf(s.stdout, "%-9s%d   (already done before this push)\n", "skipped", skipped)
	fmt.Fprintf(s.stdout, "%-9s%d\n", "failed", len(failed))
	fmt.Fprintf(s.stdout, "%-9s%d\n", "dropped", len(dropped))
	for _, it := range failed {
		fmt.Fprintf(s.stdout, "  %s  %s  tries %d  %s\n", clean(it.ID, messageColumns), keyColumn(it), tries(it), clean(it.Message, messageColumns))
	}
	for _, it := range dropped {
		msg := "dropped"
		if it.Message != "" {
			msg += ": " + it.Message
		}
		fmt.Fprintf(s.stdout, "  %s  %s  tries %d  %s\n", clean(it.ID, messageColumns), keyColumn(it), tries(it), clean(msg, messageColumns))
	}
	return timedOut || len(failed) > 0 || len(dropped) > 0, nil
}

// label is what the report sorts its items by, printable: the key, or
// the id when there is none.
func label(it queueapi.ItemView) string {
	if it.Key != "" {
		return clean(it.Key, messageColumns)
	}
	return clean(it.ID, messageColumns)
}

// keyColumn is an item's key in the report, printable; "-" when it has
// none.
func keyColumn(it queueapi.ItemView) string {
	if it.Key == "" {
		return "-"
	}
	return clean(it.Key, messageColumns)
}
