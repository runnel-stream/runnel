package coord

import (
	"context"
	"time"

	"runnel.stream/runnel/internal/wire"
)

// idleSweepInterval is how often runs are checked for idleness: a tenth of
// the idle period, between one second and one minute.
func idleSweepInterval(idle time.Duration) time.Duration {
	return min(max(idle/10, time.Second), time.Minute)
}

// sweepIdle evicts idle runs every cfg.idleSweep until stop is closed.
func (s *Server) sweepIdle(stop <-chan struct{}) {
	tick := time.NewTicker(s.cfg.idleSweep)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
			s.evictIdle()
		}
	}
}

// evictIdle starts the eviction of every run without a live session for
// cfg.IdleEvict. It does not wait for the teardowns.
func (s *Server) evictIdle() {
	now := s.cfg.idleNow()
	s.mu.Lock()
	runs := make([]*runState, 0, len(s.runs))
	for _, r := range s.runs {
		runs = append(runs, r)
	}
	s.mu.Unlock()
	for _, r := range runs {
		if r.idleFor(now) >= s.cfg.IdleEvict {
			r.evict(&wire.ErrorMsg{Kind: wire.KindNotOwner, Message: "idle run evicted"})
		}
	}
}

// touch records activity on the run at now.
func (r *runState) touch(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if now.After(r.idleSince) {
		r.idleSince = now
	}
}

// sessionStarted and sessionEnded count the run's live sessions; an ended
// session is activity at now.
func (r *runState) sessionStarted() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.live++
}

func (r *runState) sessionEnded(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.live--
	r.giveBackLocked()
	if now.After(r.idleSince) {
		r.idleSince = now
	}
}

// idleFor returns how long the run has had no live session at now; zero
// while it has one.
func (r *runState) idleFor(now time.Time) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.live > 0 {
		return 0
	}
	return now.Sub(r.idleSince)
}

// awaitEviction waits for an eviction's teardown to finish, or for ctx to
// end. A finished teardown wins: it is never reported as unfinished
// because ctx has ended as well.
func awaitEviction(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	default:
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		select {
		case <-done:
			return nil
		default:
			return ctx.Err()
		}
	}
}
