package coord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// Ended is the body of a run's ended object (EndedKey): the run is over,
// and, when Explicit, its objects are due for deletion after DeleteAfter.
// The operator sends it with the release of a run that reached a terminal
// phase.
//
// Explicit says the run's frozen pipeline spec set retention.afterEnd: only
// then is the run ever deleted. Without it the run is kept (until retention
// policies, which come later), its object is filed under KeptHour and
// DeleteAfter is not stored. An ended object written before Explicit
// existed has none, and cannot say: it is kept too, and the fast sweep files
// it again under KeptHour the first time it reads it.
type Ended struct {
	Run         string    `json:"run"`
	Phase       string    `json:"phase"`
	EndedAt     time.Time `json:"endedAt"`
	DeleteAfter time.Time `json:"deleteAfter,omitzero"`
	Explicit    bool      `json:"explicit,omitempty"`
}

// KeptHour is the hour the ended objects of kept runs are filed under: one
// no sweep reaches (the fast sweep stops at the current hour), so a kept
// run costs the sweeps nothing, while the object still tells the slow
// sweep that the run has ended (its directory is not an orphan).
var KeptHour = time.Date(9999, 12, 31, 23, 0, 0, 0, time.UTC)

// KeptKey is the key of the ended object of a kept run:
// <prefix>/<ns>/ended/99991231T23/<uid>.
func KeptKey(prefix, namespace, runUID string) string {
	return EndedKey(prefix, namespace, KeptHour, runUID)
}

const (
	// endedDir is the directory of a namespace's ended objects, beside
	// runs/: <prefix>/<ns>/ended/<due>/<run-uid>. No reader of an older
	// version looks there.
	endedDir = "ended"
	// runsDir is the directory of a namespace's runs, one directory per
	// run UID (stream.NodePrefix).
	runsDir = "runs"
	// endedHour is the layout of <due>: the due time in UTC to the hour,
	// in a form that sorts.
	endedHour = "20060102T15"
	// releasedFor is how long a release is remembered for the HELLOs that
	// were authenticated before it (Server.released). A HELLO is checked
	// within two helloTimeouts (the authentication, then the run's load),
	// so this outlasts any of them with the default timeouts.
	releasedFor = time.Minute
)

// errEnded: the run's topology says it has ended.
var errEnded = errors.New("coord: the run has ended")

// errReleased: the run was released after the HELLO's authentication
// began, so what the authentication read may predate the run's end.
var errReleased = errors.New("coord: the run was released while this HELLO was checked")

// endedDue is the hour a run due at deleteAfter is filed under: the hour
// that holds deleteAfter, in UTC (deleteAfter rounded down to the hour).
// The key only tells the sweep when to look: it reads every key of the
// hours up to and including the current one and decides from the exact
// time (Server.sweepDue), so afterEnd 0 is deleted at the next sweep and
// nothing is deleted before its time.
func endedDue(deleteAfter time.Time) time.Time {
	return deleteAfter.UTC().Truncate(time.Hour)
}

// EndedKey is the key of the ended object of a run due at due:
// <prefix>/<ns>/ended/<YYYYMMDDTHH>/<uid>, the hour being the one that
// holds due, in UTC.
func EndedKey(prefix, namespace string, due time.Time, runUID string) string {
	return EndedPrefix(prefix, namespace) + endedDue(due).Format(endedHour) + "/" + runUID
}

// EndedPrefix is the directory of a namespace's ended objects:
// <prefix>/<ns>/ended/.
func EndedPrefix(prefix, namespace string) string {
	return prefix + "/" + namespace + "/" + endedDir + "/"
}

// ParseEndedKey reads an EndedKey: the namespace, the hour the run is filed
// under (UTC) and the run UID. ok is false for any other key.
func ParseEndedKey(prefix, key string) (namespace string, due time.Time, runUID string, ok bool) {
	rest, found := strings.CutPrefix(key, prefix+"/")
	if !found {
		return "", time.Time{}, "", false
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 4 || parts[1] != endedDir || !SafeName(parts[0]) || !SafeName(parts[3]) {
		return "", time.Time{}, "", false
	}
	due, err := time.ParseInLocation(endedHour, parts[2], time.UTC)
	if err != nil || due.Format(endedHour) != parts[2] {
		return "", time.Time{}, "", false
	}
	return parts[0], due, parts[3], true
}

// Release drops the run from memory as Evict does, every live session
// getting ERROR{not_owner}, and then, when e is not nil, creates the run's
// ended object (an existing one is success: the call is repeated until it
// succeeds, and names the same object each time). The object is written
// only once the drop has completed: the run's sessions, checkpoint
// workers, parallel loops and janitor have stopped and its logs are
// closed, so nothing of the run's state in this process writes after it.
// It returns ctx's error if ctx ends before that; the teardown continues
// in the background and the object is not written. An explicit e (see
// Ended) is filed under the hour of its DeleteAfter, any other one under
// KeptHour, without a DeleteAfter. An e with an invalid namespace or run
// UID, or explicit without DeleteAfter, is refused (ErrInvalid) before
// anything is done, and so is one whose Phase is not a terminal
// phase of a Run (names.PhaseSucceeded, PhaseFailed, PhaseCancelled) or
// whose Run is empty: an operator bug becomes an error, not an ended
// object.
//
// From the moment it is called, a HELLO for the run whose authentication
// began earlier is refused (ERROR{not_owner}; the shim reconnects): what
// that authentication read of the Run may predate the run's end, and the
// Run the topology shows may be older still. A HELLO authenticated afterwards
// is checked against what the operator stored before it released the run:
// the terminal phase (Identity.RunEnded, RunTopology.Ended).
func (s *Server) Release(ctx context.Context, namespace, runUID string, e *Ended) error {
	if e != nil {
		switch {
		case !SafeName(namespace) || !SafeName(runUID):
			return fmt.Errorf("release of %q/%q: invalid name: %w", namespace, runUID, ErrInvalid)
		case e.Explicit && e.DeleteAfter.IsZero():
			return fmt.Errorf("release of %s/%s: explicit without a deleteAfter: %w", namespace, runUID, ErrInvalid)
		case e.Run == "":
			return fmt.Errorf("release of %s/%s: no run name: %w", namespace, runUID, ErrInvalid)
		case !terminalPhase(e.Phase):
			return fmt.Errorf("release of %s/%s: phase %q is not a terminal phase: %w", namespace, runUID, e.Phase, ErrInvalid)
		}
	}
	s.markReleased(runKey{namespace, runUID})
	s.dropProgram(runKey{namespace, runUID})
	if r := s.lookupRun(namespace, runUID); r != nil {
		if err := awaitEviction(ctx, r.evict(errMsg(wire.KindNotOwner, "run released"))); err != nil {
			return err
		}
	}
	if e == nil {
		return nil
	}
	// The run has ended for good: its owner merges every attempt's logs.
	s.mu.Lock()
	owns := s.ownsLocked(runKey{namespace, runUID})
	s.mu.Unlock()
	if owns {
		s.hist.releaseRun(namespace, runUID)
	}
	body := *e
	key := KeptKey(s.cfg.Prefix, namespace, runUID)
	if body.Explicit {
		key = EndedKey(s.cfg.Prefix, namespace, body.DeleteAfter, runUID)
	} else {
		body.DeleteAfter = time.Time{}
	}
	data, err := json.Marshal(&body)
	if err != nil {
		return err
	}
	err = s.cfg.Store.PutIfAbsent(ctx, key, data, wire.CRC32C(data))
	if err != nil && !errors.Is(err, objstore.ErrExists) {
		return fmt.Errorf("release of %s/%s: writing %s: %w", namespace, runUID, key, err)
	}
	return nil
}

// terminalPhase reports whether p is a phase a Run never leaves.
func terminalPhase(p string) bool {
	switch p {
	case names.PhaseSucceeded, names.PhaseFailed, names.PhaseCancelled:
		return true
	}
	return false
}

// markReleased records that k is being released now, forgetting releases
// older than releasedFor.
func (s *Server) markReleased(k runKey) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, at := range s.released {
		if now.Sub(at) > releasedFor {
			delete(s.released, key)
		}
	}
	s.released[k] = now
	s.budget.forget(func(w runKey) bool { return w == k })
}

// staleLocked reports whether a HELLO for k whose authentication began at
// authAt must be refused because k was released since (zero authAt: not a
// HELLO, never refused). s.mu is held.
func (s *Server) staleLocked(k runKey, authAt time.Time) bool {
	if authAt.IsZero() {
		return false
	}
	at, ok := s.released[k]
	return ok && !authAt.After(at)
}

// The retention sweeps delete whole runs. Their rule, from core section 8
// and design B1: an object is deleted only when it belongs to a run that
// has ended for good and whose data is due, and both are decided afresh
// for each deletion from a listing of the store and a look at the Run by
// UID, never from what a process remembers. Every step is idempotent, so
// two replicas sweeping one namespace during a membership change (each
// deciding from the same store and the same kind of Run view) delete the
// same objects, and either may do any step twice: deleting a deleted key
// is not an error, writing an ended object that exists is success. The
// sweeps hold no lock of the server or of a run while they list, read or
// delete, and stop at Shutdown.

// errLaterHour stops the listing of a namespace's ended objects at the
// first key of an hour after the current one.
var errLaterHour = errors.New("coord: ended objects of a later hour")

// errStopNamespace marks an error of a fast pass that affects every run
// of a namespace (a failed Run lookup): the namespace's pass stops there.
// Any other error concerns one run: it is logged and counted, and the pass
// goes on with the next run.
var errStopNamespace = errors.New("coord: the namespace's pass stops")

// minAbsentGap is the least time between the two fast passes that must
// both find a Run absent before its run is deleted (absentGap).
const minAbsentGap = time.Minute

// absentGap is how far apart the two fast passes that find a due run's Run
// absent must be: the sweep interval, at least minAbsentGap.
func (s *Server) absentGap() time.Duration {
	return max(s.cfg.RetentionSweep, minAbsentGap)
}

// retentionLoop runs pass every interval, the interval counted from the
// end of the previous pass (so that two passes are at least interval
// apart, which the slow sweep's two-passes-in-a-row rule relies on),
// until Shutdown. A failed pass is logged; the next pass starts afresh
// from the store.
func (s *Server) retentionLoop(what string, interval time.Duration, pass func(ctx context.Context, now time.Time) error) {
	defer s.sweeps.Done()
	t := time.NewTimer(interval)
	defer t.Stop()
	for {
		select {
		case <-s.sweepCtx.Done():
			return
		case <-t.C:
		}
		if err := pass(s.sweepCtx, s.cfg.Segment.Now()); err != nil && s.sweepCtx.Err() == nil {
			s.cfg.Logf("retention: %s: %v; the next pass starts afresh from the store", what, err)
		}
		t.Reset(interval)
	}
}

// sweptNamespaces lists the namespaces this process sweeps: the first path
// level under the store prefix (objects directly under it, such as the
// start-up probe, are not directories) that OwnsNamespace gives it.
func (s *Server) sweptNamespaces(ctx context.Context) ([]string, error) {
	dirs, err := s.cfg.Store.ListDirs(ctx, s.cfg.Prefix+"/")
	if err != nil {
		return nil, fmt.Errorf("listing namespaces: %w", err)
	}
	var out []string
	for _, ns := range dirs {
		if SafeName(ns) && (s.cfg.OwnsNamespace == nil || s.cfg.OwnsNamespace(ns)) {
			out = append(out, ns)
		}
	}
	return out, nil
}

// sweepDue is one pass of the fast sweep: in every namespace this process
// sweeps, it reads the ended objects filed under the hours up to and
// including the current one, in key order, stopping at the first key of a
// later hour (so a pass costs what the due runs cost, and those due within
// the hour, never what the retained ones cost), and deletes every run of
// them that is due (sweepEnded). An error that concerns one run is logged
// and counted (result "error") and the pass goes on; a failed listing or
// Run lookup stops that namespace's pass; the other namespaces are swept.
// Passes of one process do not overlap: each rebuilds the memory of the
// due runs whose Run it found absent (Server.dueAbsent).
func (s *Server) sweepDue(ctx context.Context, now time.Time) error {
	s.dueMu.Lock()
	defer s.dueMu.Unlock()
	nss, err := s.sweptNamespaces(ctx)
	if err != nil {
		return err
	}
	seen := map[runKey]time.Time{}
	var errs []error
	for _, ns := range nss {
		if err := s.sweepDueIn(ctx, ns, now, seen); err != nil {
			errs = append(errs, fmt.Errorf("namespace %s: %w", ns, err))
		}
		if ctx.Err() != nil {
			break
		}
	}
	// What this pass did not see (a namespace it could not finish) is
	// forgotten: only a delay.
	s.dueAbsent = seen
	return errors.Join(errs...)
}

// sweepDueIn is sweepDue for namespace ns; seen collects the due runs
// whose Run is absent, with when that was first found.
func (s *Server) sweepDueIn(ctx context.Context, ns string, now time.Time, seen map[runKey]time.Time) error {
	last := now.UTC().Truncate(time.Hour)
	var errs []error
	err := s.cfg.Store.ListPages(ctx, EndedPrefix(s.cfg.Prefix, ns), "", func(page []objstore.ObjectInfo) error {
		for _, o := range page {
			kns, hour, uid, ok := ParseEndedKey(s.cfg.Prefix, o.Key)
			if !ok || kns != ns {
				continue // not an ended object: nothing to decide from
			}
			if hour.After(last) {
				return errLaterHour
			}
			err := s.sweepEnded(ctx, ns, uid, hour, o, now, seen)
			switch {
			case err == nil:
			case errors.Is(err, errStopNamespace) || ctx.Err() != nil:
				return fmt.Errorf("run %s: %w", uid, err)
			default:
				// One run's trouble (an object that cannot be read or
				// deleted) must not hold back the runs filed after it.
				if first, ok := s.dueAbsent[runKey{ns, uid}]; ok {
					if _, kept := seen[runKey{ns, uid}]; !kept {
						seen[runKey{ns, uid}] = first // a failed read keeps the chain
					}
				}
				s.cfg.Metrics.retentionRun(retentionError)
				s.cfg.Logf("retention: run %s/%s: %v; the next pass tries again", ns, uid, err)
				errs = append(errs, fmt.Errorf("run %s: %w", uid, err))
			}
		}
		return nil
	})
	if errors.Is(err, errLaterHour) {
		err = nil
	}
	return errors.Join(append(errs, err)...)
}

// sweepEnded deletes run uid of ns, whose ended object is ended (filed
// under hour), when it is due at now. seen collects the due runs whose Run
// is absent (see below).
//
// What is kept, whatever the times say (the run's data stays until
// retention policies, which come later, delete it):
//   - An ended object that is not Explicit, or that does not decode: the
//     run's spec set no afterEnd, or the object was written before that
//     was recorded and cannot say. It is filed again under KeptHour (the
//     same bytes, written there before the old key is deleted, so the run
//     always has an ended object), where no later pass reads it.
//   - A terminal Run of that UID that records no deleteAfter: the operator
//     records one only when the spec sets afterEnd, so the Run says the
//     run is kept (a person may also have taken it away to keep the run).
//     Counted as kept and logged at each pass; the object stays where it
//     is, so the run is deleted at its time if the Run records one later,
//     or once the Run is gone.
//
// Safety argument (why no live run can need what this deletes). Core
// section 8 recovers a run only from its own prefix, runs/<uid>/, and only
// for a run that is still in progress: a run in a terminal phase never
// leaves it, its pods are refused at HELLO for good (Identity.RunEnded,
// RunTopology.Ended), and nothing reads its prefix but the read API, which
// answers 404 once it is gone. So the prefix of uid may go once a Run of
// that UID is known to have ended or not to exist, and its retention has
// passed. Identity and time first:
//   - The run is named by the UID in the ended object's key, the Run is
//     looked up by that UID (Runs.ByUID), and the prefix deleted is that
//     UID's. Nothing of the body is trusted for identity: a body naming
//     another run, or a Run of the same name created again (a new UID, a
//     new prefix), changes nothing here.
//   - The time is the Run's own status.retention.deleteAfter when a
//     terminal Run of that UID records one: the operator's record wins
//     over the store, so an ended object with an earlier time deletes
//     nothing early. Only without a Run of that UID does the body's exact
//     deleteAfter decide; an explicit body without one is due at the end
//     of the hour it is filed under, which no deleteAfter filed there is
//     after.
//   - Runs.ByUID answers from a complete view or fails, and a failure
//     deletes nothing and stops the namespace's pass.
//
// What protects a live run whose prefix an ended object names (a forged
// release, or one sent with the wrong UID), case by case of what the view
// shows:
//   - Its Run present and not terminal: refused, logged and counted,
//     whatever the store says.
//   - Its Run present and terminal: it is not live (a terminal phase is
//     never left), and is deleted at its first due pass.
//   - Held in this process's memory: skipped, logged and counted. Checked
//     before the deletion and again immediately before every delete
//     request (the deleter's guard, retentionGuard), which also stops at
//     Shutdown; Shutdown stops the sweeps before it drops any run, so the
//     check never sees a run "not held" because of the shutdown.
//   - Its Run absent: deleted only when this process found it absent and
//     due on an earlier fast pass too, without a pass in between that found
//     it present, the first such pass at least absentGap (the sweep
//     interval, at least a minute) before this one, and then only after
//     Runs.ConfirmAbsent, an uncached read of the API server itself (a
//     paged list of the namespace's Runs, matched by UID), says no Run of
//     that UID exists. A Run it shows is refused (the chain broken); a read
//     that fails deletes nothing (the chain kept, the next pass asks
//     again). The two passes keep the common case, a Run just created that
//     the cache has not seen, from costing a list at all, and cover a read
//     that races the Run's creation. The memory is the process's, rebuilt
//     by every pass and lost at restart: a restart only delays.
//     A replica cut off from the API server keeps a frozen cache and a
//     frozen membership view and goes on sweeping its namespaces; its
//     uncached read fails, so it deletes nothing of an absent Run however
//     long the cut lasts.
//
// What remains: the API server's own answer, read after the gap, says no
// Run of that UID exists while the run is live. A Run's data exists only
// once its pods have said HELLO, which needs the Run (the operator makes
// the pods from it, and every HELLO reads the Run of the pod's owner
// reference from the API server), so a Run whose create has not committed
// has no data. The state left is a Run that the API server had returned
// (its data was written) and no longer returns, that is, a Run deleted
// while it ran, whose data is then garbage: deleting it is what retention
// is for. No live run is in that state, on the condition that the API
// server's list is consistent (a quorum read, which a list without a
// resourceVersion is).
//
// The order makes a crash at any point harmless: every object of the
// prefix is deleted first, each page waited for, and the ended object
// last, so an interrupted deletion is found again by the next pass, and a
// run directory left without an ended object (a write that landed after
// the listing, from a coordinator with an old view: garbage under a run
// that has ended, never data a live run needs) is adopted by the slow
// sweep and deleted by a later fast pass while its Run exists (once the
// Run is gone it is kept: sweepAdopt).
func (s *Server) sweepEnded(ctx context.Context, ns, uid string, hour time.Time, ended objstore.ObjectInfo, now time.Time, seen map[runKey]time.Time) error {
	data, _, err := s.cfg.Store.Get(ctx, ended.Key)
	if errors.Is(err, objstore.ErrNotFound) {
		return nil // another replica has just finished it
	}
	if err != nil {
		return fmt.Errorf("reading %s: %w", ended.Key, err)
	}
	var body Ended
	if json.Unmarshal(data, &body) != nil || !body.Explicit {
		return s.refileKept(ctx, ns, uid, ended, data)
	}
	due := hour.Add(time.Hour)
	if !body.DeleteAfter.IsZero() {
		due = body.DeleteAfter
	}
	info, err := s.cfg.Runs.ByUID(ctx, ns, uid)
	if err != nil {
		return fmt.Errorf("looking the Run up: %w: %w", err, errStopNamespace)
	}
	if info.Exists && info.Terminal && !info.DeleteAfter.IsZero() {
		due = info.DeleteAfter
	}
	k := runKey{ns, uid}
	switch {
	case now.Before(due):
		return nil
	case info.Exists && info.Terminal && info.DeleteAfter.IsZero():
		s.cfg.Metrics.retentionRun(retentionKept)
		s.cfg.Logf("retention: keeping run %s/%s: its Run records no deleteAfter", ns, uid)
		return nil
	case info.Exists && !info.Terminal:
		s.refuseRetention(ns, uid, "its Run is not in a terminal phase (a forged or mistaken release)")
		return nil
	case s.lookupRun(ns, uid) != nil:
		s.refuseRetention(ns, uid, "this coordinator holds the run in memory")
		return nil
	case !info.Exists:
		first, found := s.dueAbsent[k]
		if !found {
			first = now
		}
		// Kept before anything is tried, so that a failed attempt is
		// retried at the next pass; dropped once the run is deleted.
		seen[k] = first
		if !found || now.Sub(first) < s.absentGap() {
			return nil // looked at again by a later pass
		}
		absent, err := s.cfg.Runs.ConfirmAbsent(ctx, ns, uid)
		if err != nil {
			return fmt.Errorf("confirming by an uncached read that its Run is absent: %w", err)
		}
		if !absent {
			delete(seen, k)
			s.refuseRetention(ns, uid, "an uncached read of the API server shows its Run (the cache lags)")
			return nil
		}
	}
	guard := s.retentionGuard(ns, uid)
	err = s.cfg.Store.ListPages(ctx, RunPrefix(s.cfg.Prefix, ns, uid), "", func(page []objstore.ObjectInfo) error {
		return s.deleter.runGuarded(ctx, reasonRetention, page, guard)
	})
	if err == nil {
		err = s.deleter.runGuarded(ctx, reasonRetention, []objstore.ObjectInfo{ended}, guard)
	}
	switch {
	case errors.Is(err, errGuardFailed) && s.sweepCtx.Err() != nil:
		return fmt.Errorf("deleting the run: %w", s.sweepCtx.Err())
	case errors.Is(err, errGuardFailed):
		s.refuseRetention(ns, uid, "this coordinator holds the run in memory")
		return nil
	case err != nil:
		return fmt.Errorf("deleting the run: %w", err)
	}
	delete(seen, k)
	s.cfg.Metrics.retentionRun(retentionDeleted)
	s.cfg.Logf("retention: deleted the objects of run %s/%s (due %s)", ns, uid, due.UTC().Format(time.RFC3339))
	return nil
}

// refileKept files the ended object ended of run uid of ns, whose body data
// is not Explicit (or does not decode), again under KeptHour: the same
// bytes are written to KeptKey (an existing object is success) before the
// old key is deleted, so the run has an ended object at every moment and
// the slow sweep never takes its directory for an orphan. The run's
// objects are not touched.
func (s *Server) refileKept(ctx context.Context, ns, uid string, ended objstore.ObjectInfo, data []byte) error {
	key := KeptKey(s.cfg.Prefix, ns, uid)
	if ended.Key == key {
		return nil
	}
	err := s.cfg.Store.PutIfAbsent(ctx, key, data, wire.CRC32C(data))
	if err != nil && !errors.Is(err, objstore.ErrExists) {
		return fmt.Errorf("filing %s again under the kept hour: writing %s: %w", ended.Key, key, err)
	}
	if err := s.cfg.Store.Delete(ctx, ended.Key); err != nil && !errors.Is(err, objstore.ErrNotFound) {
		return fmt.Errorf("filing %s again under the kept hour: deleting it: %w", ended.Key, err)
	}
	s.cfg.Metrics.retentionRun(retentionKept)
	s.cfg.Logf("retention: keeping run %s/%s: its ended object does not say its spec set afterEnd; filed under %s", ns, uid, key)
	return nil
}

// retentionGuard is what must hold immediately before every delete request
// of run uid of ns: the server is not shutting down, and the run is not
// held in this process's memory.
func (s *Server) retentionGuard(ns, uid string) func() bool {
	return func() bool { return s.sweepCtx.Err() == nil && s.lookupRun(ns, uid) == nil }
}

// refuseRetention logs and counts a run that is due and is not deleted.
func (s *Server) refuseRetention(ns, uid, why string) {
	s.cfg.Metrics.retentionRun(retentionRefused)
	s.cfg.Logf("retention: not deleting run %s/%s: %s", ns, uid, why)
}

// adoption is an ended object the slow sweep writes: explicit, due at due,
// or kept (filed under KeptHour).
type adoption struct {
	ns, uid  string
	explicit bool
	due      time.Time
	// first is when the run was first found absent (zero: its Run is
	// terminal), kept when the write fails.
	first time.Time
}

// sweepAdopt is one pass of the slow sweep: in every namespace this
// process sweeps, a run directory (runs/<uid>/) without an ended object
// gets one when its Run is terminal, or when no Run of that UID exists on
// two consecutive passes of this process at least RetentionAdopt apart. A
// run held in this process's memory, or whose Run exists and is not
// terminal, never gets one. What it gets:
//   - A terminal Run whose frozen spec sets afterEnd (RunInfo.AfterEndSet):
//     an explicit one, due at the Run's recorded deleteAfter, or now +
//     RetentionDefault without one.
//   - A terminal Run whose spec does not: a kept one (KeptKey), whatever
//     deleteAfter an earlier version recorded.
//   - No Run: a kept one. The run history is always on (every coordinator
//     has a history writer, and the operator writes records for every
//     Run), so the run has history records that refer to this data, which
//     stays with them (a Run deleted while it ran is released without an
//     ended object and lands here). Looking for the run's own record
//     instead would mean listing every day of history/runs/ or reading the
//     Parquet files: a per-UID lookup the layout does not index. The cost:
//     objects a stale coordinator writes after the fast sweep deleted a
//     run (the late writes of sweepEnded) are kept too when the Run is
//     gone by then (afterEnd at least the operator's 24 h for ended Runs);
//     while the Run exists they are adopted and deleted as before.
//
// The pass writes nothing, and keeps its memory of absent runs as it was,
// unless every listing and every Run lookup of the pass succeeded: a
// failed or partial look marks nothing. Its memory is the process's and is
// lost at restart, which only delays an adoption.
//
// Safety argument. Adopting deletes nothing: it files the run for the fast
// sweep, which decides again from the store and the Run at its due time
// (sweepEnded), so a wrong adoption of a live run is refused there. It
// still never adopts what may be live: a terminal Run never runs again; a
// Run absent from a complete view on two looks at least RetentionAdopt
// apart was deleted, since a Run created after the view's last event shows
// up within the view's lag, not a day later; and it is due only
// RetentionDefault after that. A kept one never makes anything due.
func (s *Server) sweepAdopt(ctx context.Context, now time.Time) error {
	s.adoptMu.Lock()
	defer s.adoptMu.Unlock()
	nss, err := s.sweptNamespaces(ctx)
	if err != nil {
		return err
	}
	var adopt []adoption
	absent := map[runKey]time.Time{}
	for _, ns := range nss {
		dirs, err := s.cfg.Store.ListDirs(ctx, s.cfg.Prefix+"/"+ns+"/"+runsDir+"/")
		if err != nil {
			return fmt.Errorf("namespace %s: listing runs: %w", ns, err)
		}
		if len(dirs) == 0 {
			continue
		}
		ended, err := s.endedRuns(ctx, ns)
		if err != nil {
			return fmt.Errorf("namespace %s: %w", ns, err)
		}
		for _, uid := range dirs {
			k := runKey{ns, uid}
			if !SafeName(uid) || ended[uid] || s.lookupRun(ns, uid) != nil {
				continue
			}
			info, err := s.cfg.Runs.ByUID(ctx, ns, uid)
			if err != nil {
				return fmt.Errorf("namespace %s: run %s: looking the Run up: %w", ns, uid, err)
			}
			switch {
			case info.Exists && info.Terminal && info.AfterEndSet:
				due := info.DeleteAfter
				if due.IsZero() {
					due = now.Add(s.cfg.RetentionDefault)
				}
				adopt = append(adopt, adoption{ns: ns, uid: uid, explicit: true, due: due})
			case info.Exists && info.Terminal:
				adopt = append(adopt, adoption{ns: ns, uid: uid})
			case info.Exists:
			default:
				first, seen := s.absent[k]
				if seen && now.Sub(first) >= s.cfg.RetentionAdopt {
					adopt = append(adopt, adoption{ns: ns, uid: uid, first: first})
				} else if seen {
					absent[k] = first
				} else {
					absent[k] = now
				}
			}
		}
	}
	var errs []error
	for _, a := range adopt {
		if err := s.adopt(ctx, a, now); err != nil {
			errs = append(errs, err)
			if !a.first.IsZero() {
				absent[runKey{a.ns, a.uid}] = a.first
			}
		}
	}
	s.absent = absent
	return errors.Join(errs...)
}

// endedRuns lists ns's ended objects (one paged listing) and returns the
// UIDs they name.
func (s *Server) endedRuns(ctx context.Context, ns string) (map[string]bool, error) {
	out := map[string]bool{}
	err := s.cfg.Store.ListPages(ctx, EndedPrefix(s.cfg.Prefix, ns), "", func(page []objstore.ObjectInfo) error {
		for _, o := range page {
			if kns, _, uid, ok := ParseEndedKey(s.cfg.Prefix, o.Key); ok && kns == ns {
				out[uid] = true
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("listing ended objects: %w", err)
	}
	return out, nil
}

// adopt writes a's ended object. Its body names no run and no phase (the
// sweep does not know them, and nothing trusts them); endedAt is when the
// sweep adopted it.
func (s *Server) adopt(ctx context.Context, a adoption, now time.Time) error {
	body := Ended{EndedAt: now.UTC()}
	key := KeptKey(s.cfg.Prefix, a.ns, a.uid)
	if a.explicit {
		body.DeleteAfter, body.Explicit = a.due.UTC(), true
		key = EndedKey(s.cfg.Prefix, a.ns, a.due, a.uid)
	}
	data, err := json.Marshal(&body)
	if err != nil {
		return err
	}
	err = s.cfg.Store.PutIfAbsent(ctx, key, data, wire.CRC32C(data))
	if err != nil && !errors.Is(err, objstore.ErrExists) {
		return fmt.Errorf("namespace %s: run %s: writing %s: %w", a.ns, a.uid, key, err)
	}
	s.cfg.Metrics.retentionRun(retentionAdopted)
	if a.explicit {
		s.cfg.Logf("retention: run %s/%s had no ended object; due %s", a.ns, a.uid, a.due.UTC().Format(time.RFC3339))
	} else {
		s.cfg.Logf("retention: run %s/%s had no ended object; kept", a.ns, a.uid)
	}
	return nil
}

// RunPrefix is the directory of every object of a run: <prefix>/<ns>/runs/<uid>/.
func RunPrefix(prefix, namespace, runUID string) string {
	return prefix + "/" + namespace + "/" + runsDir + "/" + runUID + "/"
}
