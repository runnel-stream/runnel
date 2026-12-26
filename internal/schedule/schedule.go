// Package schedule holds the firing rules of a Schedule: parsing its cron and
// time zone, the base a fire time must follow, the latest due fire time, the
// starting deadline and the name of the Run made for a fire time. It is pure:
// every function takes the current time as an argument.
//
// Daylight saving follows github.com/robfig/cron/v3: a fire time inside the
// skipped hour does not fire that day; a fire time inside the repeated hour
// fires twice, once per offset. Those are two instants, so two Run names.
package schedule

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // the operator embeds the time zone database

	"github.com/robfig/cron/v3"
)

const (
	DefaultTimeZone         = "UTC"
	DefaultStartingDeadline = 10 * time.Minute
	MinStartingDeadline     = time.Minute
	MaxStartingDeadline     = 24 * time.Hour
)

// parser takes the five standard fields and nothing else. Beyond numbers,
// ranges, lists and steps it accepts day and month names (MON, mon-fri, JAN)
// and reads ? as *. It refuses day-of-week 7 (Sunday is 0), a sixth field for
// seconds, descriptors such as @daily or @every, and L, W and #.
var parser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

// Spec is a parsed cron in a time zone.
type Spec struct {
	sched cron.Schedule
	loc   *time.Location
}

// Error says which field is wrong; its Error() is the message the operator's
// condition and the console's 400 carry.
type Error struct {
	Field string // "cron" | "timeZone"
	Msg   string
}

func (e *Error) Error() string { return e.Msg }

func cronErr(format string, a ...any) error {
	return &Error{Field: "cron", Msg: fmt.Sprintf(format, a...)}
}

// Parse parses a five-field cron in an IANA time zone (empty is UTC). now is
// used only to check that the cron fires within five years. Errors are *Error.
func Parse(cronSpec, timeZone string, now time.Time) (Spec, error) {
	c := strings.TrimSpace(cronSpec)
	switch {
	case c == "":
		return Spec{}, cronErr("cron is required")
	case strings.HasPrefix(c, "TZ=") || strings.HasPrefix(c, "CRON_TZ="):
		return Spec{}, cronErr("cron %q: put the time zone in timeZone, not in cron", cronSpec)
	case strings.HasPrefix(c, "@"):
		return Spec{}, cronErr("cron %q: macros such as @daily are not allowed; use five fields: minute hour day-of-month month day-of-week", cronSpec)
	}
	sched, err := parser.Parse(c)
	if err != nil {
		return Spec{}, cronErr("cron %q: %v", cronSpec, err)
	}
	loc, err := location(timeZone)
	if err != nil {
		return Spec{}, err
	}
	s := Spec{sched: sched, loc: loc}
	if s.Next(now).IsZero() {
		return Spec{}, cronErr("cron %q never fires within five years", cronSpec)
	}
	return s, nil
}

func location(timeZone string) (*time.Location, error) {
	tz := normZone(timeZone)
	if tz == "Local" {
		return nil, &Error{Field: "timeZone", Msg: fmt.Sprintf("unknown time zone %q", timeZone)}
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return nil, &Error{Field: "timeZone", Msg: fmt.Sprintf("unknown time zone %q", timeZone)}
	}
	return loc, nil
}

func normZone(timeZone string) string {
	if timeZone == "" {
		return DefaultTimeZone
	}
	return timeZone
}

// Location is the Spec's time zone.
func (s Spec) Location() *time.Location { return s.loc }

// Next is the first fire time strictly after after, in the Spec's zone; zero
// when there is none within five years.
func (s Spec) Next(after time.Time) time.Time {
	if s.sched == nil || s.loc == nil {
		return time.Time{} // a zero Spec never fires
	}
	// The parsed schedule's zone is time.Local, which the library reads as
	// "the zone of the time given": so give it the Spec's zone.
	t := s.sched.Next(after.In(s.loc))
	if t.IsZero() {
		return t
	}
	return t.In(s.loc)
}

// Upcoming is the next n fire times after after (fewer if the cron stops).
func (s Spec) Upcoming(after time.Time, n int) []time.Time {
	out := make([]time.Time, 0, max(n, 0))
	for len(out) < n {
		t := s.Next(after)
		if t.IsZero() {
			break
		}
		out = append(out, t)
		after = t
	}
	return out
}

// searchWindows bound the work of Latest over a long gap: the first window
// ending at now that holds a fire time gives the latest one.
var searchWindows = []time.Duration{
	time.Hour,
	24 * time.Hour,
	32 * 24 * time.Hour,
	367 * 24 * time.Hour,
	5 * 366 * 24 * time.Hour,
}

// Latest is the latest fire time t with base < t <= now.
func (s Spec) Latest(base, now time.Time) (time.Time, bool) {
	if !base.Before(now) {
		return time.Time{}, false
	}
	for _, w := range searchWindows {
		start := now.Add(-w)
		if start.Before(base) {
			start = base
		}
		if t, ok := s.latestIn(start, now); ok {
			return t, true
		}
		if start.Equal(base) {
			break // the whole gap is searched
		}
	}
	return time.Time{}, false
}

// latestIn is the latest fire time t with start < t <= now, found by
// bisection rather than by walking every fire: "a fire in (x, now]", that is
// Next(x) <= now, holds for every x below the latest fire L and for none from
// L on, so the largest x for which it holds is L-1ns, and Next of it is L.
// Some 60 calls of Next, however dense the cron.
func (s Spec) latestIn(start, now time.Time) (time.Time, bool) {
	fires := func(x time.Time) bool {
		t := s.Next(x)
		return !t.IsZero() && !t.After(now)
	}
	if !fires(start) {
		return time.Time{}, false
	}
	lo, hi := start, now // fires(lo); !fires(hi), as Next(now) > now
	for hi.Sub(lo) > time.Nanosecond {
		mid := lo.Add(hi.Sub(lo) / 2)
		if fires(mid) {
			lo = mid
		} else {
			hi = mid
		}
	}
	return s.Next(lo), true
}

// Action is what a pass does about a Schedule.
type Action int

const (
	Wait       Action = iota // nothing due
	Fire                     // start a Run for Decision.Time
	SkipMissed               // Decision.Time is past the starting deadline
)

func (a Action) String() string {
	switch a {
	case Wait:
		return "Wait"
	case Fire:
		return "Fire"
	case SkipMissed:
		return "SkipMissed"
	}
	return "Action(" + strconv.Itoa(int(a)) + ")"
}

// Decision is the outcome of Decide.
type Decision struct {
	Action Action
	Time   time.Time // the fire time, for Fire and SkipMissed
	Next   time.Time // the first fire time after the later of base and now
}

// Decide applies the rules to the latest due fire time: none is Wait; one
// older than deadline is SkipMissed; otherwise Fire. Only the latest due time
// is considered, so downtime never causes a burst.
func Decide(s Spec, base, now time.Time, deadline time.Duration) Decision {
	d := Decision{Action: Wait, Next: s.Next(later(base, now))}
	t, ok := s.Latest(base, now)
	if !ok {
		return d
	}
	d.Time = t
	if now.Sub(t) > deadline {
		d.Action = SkipMissed
	} else {
		d.Action = Fire
	}
	return d
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// Deadline is the starting deadline to use: nil is the default, and a value
// outside [MinStartingDeadline, MaxStartingDeadline] is clamped.
func Deadline(d *time.Duration) time.Duration {
	if d == nil {
		return DefaultStartingDeadline
	}
	return min(max(*d, MinStartingDeadline), MaxStartingDeadline)
}

// Anchor remembers the last change that moves the base: creation, a change of
// cron or time zone, a resume.
type Anchor struct {
	Time      time.Time
	Cron      string
	TimeZone  string
	Suspended bool
}

// NextAnchor is the anchor after a pass that sees cron, timeZone and suspend
// at now. Without a previous anchor it starts at created. A change of cron or
// time zone (empty is UTC) or a resume moves its time to now; a suspend keeps
// the time. A change of cron that only moves whitespace between its fields is
// no change; the anchor stores cron as given. changed says whether it must be
// written.
func NextAnchor(prev *Anchor, created time.Time, cron, timeZone string, suspend bool, now time.Time) (Anchor, bool) {
	tz := normZone(timeZone)
	if prev == nil {
		return Anchor{Time: created, Cron: cron, TimeZone: tz, Suspended: suspend}, true
	}
	a := *prev
	changed := false
	if normCron(a.Cron) != normCron(cron) || normZone(a.TimeZone) != tz {
		a.Time, a.Cron, a.TimeZone = now, cron, tz
		changed = true
	}
	if a.Suspended != suspend {
		if !suspend {
			a.Time = now
		}
		a.Suspended = suspend
		changed = true
	}
	return a, changed
}

func normCron(c string) string { return strings.Join(strings.Fields(c), " ") }

// Base is the time a fire must follow: the later of the last fire time and
// the anchor's time.
func Base(lastScheduleTime *time.Time, a Anchor) time.Time {
	if lastScheduleTime == nil {
		return a.Time
	}
	return later(*lastScheduleTime, a.Time)
}

// RunName is the name of the Run made for fire time t: the same for the same
// instant whatever its zone, so a fire is never made twice.
func RunName(schedule string, t time.Time) string {
	return schedule + "-" + strconv.FormatInt(t.Unix()/60, 10)
}
