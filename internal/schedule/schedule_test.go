package schedule

import (
	"errors"
	"math/rand"
	"strconv"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

var t0 = time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)

func at(h, m, s int) time.Time {
	return t0.Add(time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(s)*time.Second)
}

func mustParse(t *testing.T, cron, tz string) Spec {
	t.Helper()
	s, err := Parse(cron, tz, t0)
	if err != nil {
		t.Fatalf("Parse(%q, %q): %v", cron, tz, err)
	}
	return s
}

func TestParse(t *testing.T) {
	for _, c := range []string{"*/5 * * * *", "0 9 * * 1-5", "0 0 29 2 *"} {
		if _, err := Parse(c, "", t0); err != nil {
			t.Errorf("Parse(%q): %v", c, err)
		}
	}
	macro := "macros such as @daily are not allowed; use five fields: minute hour day-of-month month day-of-week"
	cases := []struct{ cron, tz, field, msg string }{
		{"", "", "cron", "cron is required"},
		{"@daily", "", "cron", `cron "@daily": ` + macro},
		{"@every 1h", "", "cron", `cron "@every 1h": ` + macro},
		{"CRON_TZ=UTC 0 * * * *", "", "cron", `cron "CRON_TZ=UTC 0 * * * *": put the time zone in timeZone, not in cron`},
		{"TZ=UTC 0 * * * *", "", "cron", `cron "TZ=UTC 0 * * * *": put the time zone in timeZone, not in cron`},
		{"0 0 * * * *", "", "cron", `cron "0 0 * * * *": expected exactly 5 fields, found 6: [0 0 * * * *]`},
		{"61 * * * *", "", "cron", `cron "61 * * * *": end of range (61) above maximum (59): 61`},
		{"0 0 30 2 *", "", "cron", `cron "0 0 30 2 *" never fires within five years`},
		{"0 * * * *", "Mars/Base", "timeZone", `unknown time zone "Mars/Base"`},
		{"0 * * * *", "Local", "timeZone", `unknown time zone "Local"`},
	}
	for _, c := range cases {
		_, err := Parse(c.cron, c.tz, t0)
		var se *Error
		if !errors.As(err, &se) {
			t.Errorf("Parse(%q, %q) = %v, want *Error", c.cron, c.tz, err)
			continue
		}
		if se.Field != c.field || err.Error() != c.msg {
			t.Errorf("Parse(%q, %q) = {%s} %q, want {%s} %q", c.cron, c.tz, se.Field, err.Error(), c.field, c.msg)
		}
	}
	// What the parser takes beyond numbers, and what it refuses.
	for _, c := range []string{"0 9 * * MON", "0 9 * * mon-fri", "0 0 1 JAN *", "0 0 ? * *", "0 0 * * ?"} {
		if _, err := Parse(c, "", t0); err != nil {
			t.Errorf("Parse(%q): %v", c, err)
		}
	}
	for _, c := range []string{"0 0 * * 7", "0 0 L * *", "0 0 15W * *", "0 0 * * 1#2", "0 0 0 * * *"} {
		if _, err := Parse(c, "", t0); err == nil {
			t.Errorf("Parse(%q) accepted", c)
		}
	}
	if a, b := mustParse(t, "0 9 * * MON", ""), mustParse(t, "0 9 * * 1", ""); !a.Next(t0).Equal(b.Next(t0)) {
		t.Errorf("MON is not 1")
	}
	if a, b := mustParse(t, "0 0 ? * *", ""), mustParse(t, "0 0 * * *", ""); !a.Next(t0).Equal(b.Next(t0)) {
		t.Errorf("? is not *")
	}

	if got := mustParse(t, "0 * * * *", "").Location().String(); got != "UTC" {
		t.Errorf("empty timeZone: Location = %q, want UTC", got)
	}
}

func TestLatest(t *testing.T) {
	every := mustParse(t, "* * * * *", "")
	cases := []struct {
		name      string
		s         Spec
		base, now time.Time
		want      time.Time
		ok        bool
	}{
		{"now counts", every, at(10, 0, 30), at(10, 3, 0), at(10, 3, 0), true},
		{"none yet", every, at(10, 0, 30), at(10, 0, 59), time.Time{}, false},
		{"base excluded", every, at(10, 3, 0), at(10, 3, 0), time.Time{}, false},
		{"yearly over two years", mustParse(t, "0 0 1 1 *", ""),
			time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
			time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), true},
		{"base after now", every, at(11, 0, 0), at(10, 0, 0), time.Time{}, false},
		{"base older than five years, a fire in the last five", mustParse(t, "0 0 29 2 *", ""),
			time.Date(2016, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2028, 2, 28, 0, 0, 0, 0, time.UTC),
			time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC), true},
		{"base older than five years, no fire in the last five",
			Spec{sched: onceAt(time.Date(2016, 3, 2, 0, 0, 0, 0, time.UTC)), loc: time.UTC},
			time.Date(2016, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2028, 2, 28, 0, 0, 0, 0, time.UTC),
			time.Time{}, false},
		{"the stub fires once", Spec{sched: onceAt(at(10, 0, 0)), loc: time.UTC},
			at(9, 0, 0), at(11, 0, 0), at(10, 0, 0), true},
	}
	for _, c := range cases {
		got, ok := c.s.Latest(c.base, c.now)
		if ok != c.ok || !got.Equal(c.want) {
			t.Errorf("%s: Latest = %v, %v; want %v, %v", c.name, got, ok, c.want, c.ok)
		}
	}

	now := at(10, 3, 0)
	start := time.Now()
	got, ok := every.Latest(now.AddDate(-3, 0, 0), now)
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Errorf("Latest over three years took %v", d)
	}
	if !ok || !got.Equal(now) {
		t.Errorf("Latest over three years = %v, %v", got, ok)
	}
}

// onceAt is a cron.Schedule that fires once, at t.
type onceAt time.Time

func (o onceAt) Next(after time.Time) time.Time {
	if t := time.Time(o); after.Before(t) {
		return t
	}
	return time.Time{}
}

// A cron dense in part of the year must not make Latest walk every fire of
// the window that holds the latest one.
func TestLatestDenseIsFast(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 3, 0, 0, time.UTC)
	base := now.AddDate(-3, 0, 0)
	cases := []struct {
		cron string
		want time.Time
	}{
		{"* * * 1-10 *", time.Date(2026, 10, 31, 23, 59, 0, 0, time.UTC)},
		{"* * * 1 *", time.Date(2026, 1, 31, 23, 59, 0, 0, time.UTC)},
	}
	for _, c := range cases {
		s := mustParse(t, c.cron, "")
		start := time.Now()
		got, ok := s.Latest(base, now)
		d := time.Since(start)
		t.Logf("%s: Latest took %v", c.cron, d)
		if d > 20*time.Millisecond {
			t.Errorf("%s: Latest took %v", c.cron, d)
		}
		if !ok || !got.Equal(c.want) {
			t.Errorf("%s: Latest = %v, %v; want %v", c.cron, got, ok, c.want)
		}
	}
}

// slowLatest is Latest done the simple way: the same windows, each walked
// fire by fire. ok is false when it gives up after budget steps.
func slowLatest(s Spec, base, now time.Time, budget int) (t time.Time, found, ok bool) {
	if !base.Before(now) {
		return time.Time{}, false, true
	}
	for _, w := range searchWindows {
		start := now.Add(-w)
		if start.Before(base) {
			start = base
		}
		var last time.Time
		for x := s.Next(start); !x.IsZero() && !x.After(now); x = s.Next(x) {
			if budget--; budget < 0 {
				return time.Time{}, false, false
			}
			last = x
		}
		if !last.IsZero() {
			return last, true, true
		}
		if start.Equal(base) {
			break
		}
	}
	return time.Time{}, false, true
}

func TestLatestMatchesSlowLatest(t *testing.T) {
	crons := []string{
		"* * * * *", "*/7 * * * *", "* * * 1-10 *", "* * * 1 *", "0 * * * *",
		"30 2 * * *", "0 9 * * 1-5", "15 3 * * 0", "0 0 13 * 5", "0 0 1 1 *",
		"0 0 29 2 *", "5,35 1-3 * 3,10 *",
	}
	zones := []string{"UTC", "Europe/Berlin", "America/New_York", "Australia/Lord_Howe", "Asia/Kolkata"}
	gaps := []time.Duration{
		time.Minute, time.Hour, 24 * time.Hour, 40 * 24 * time.Hour,
		400 * 24 * time.Hour, 6 * 366 * 24 * time.Hour,
	}
	from := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	r := rand.New(rand.NewSource(1))
	checked, skipped := 0, 0
	for range 400 {
		cron, zone := crons[r.Intn(len(crons))], zones[r.Intn(len(zones))]
		s := mustParse(t, cron, zone)
		now := from.Add(time.Duration(r.Int63n(int64(6 * 366 * 24 * time.Hour))))
		if r.Intn(2) == 0 {
			now = now.Truncate(time.Minute) // often exactly on a fire time
		}
		base := now.Add(-time.Duration(r.Int63n(int64(gaps[r.Intn(len(gaps))]))))
		if r.Intn(4) == 0 {
			base = base.Truncate(time.Minute)
		}
		want, wantOK, done := slowLatest(s, base, now, 50000)
		if !done {
			skipped++
			continue
		}
		checked++
		got, ok := s.Latest(base, now)
		if ok != wantOK || !got.Equal(want) {
			t.Errorf("%q in %s, base %v, now %v: Latest = %v, %v; want %v, %v",
				cron, zone, base, now, got, ok, want, wantOK)
		}
	}
	t.Logf("%d tuples checked, %d too slow for the reference", checked, skipped)
	if checked < 300 {
		t.Errorf("only %d tuples checked (%d too slow for the reference)", checked, skipped)
	}
}

func TestZeroSpec(t *testing.T) {
	var s Spec
	if got := s.Next(t0); !got.IsZero() {
		t.Errorf("Next = %v", got)
	}
	if got := s.Upcoming(t0, 3); len(got) != 0 {
		t.Errorf("Upcoming = %v", got)
	}
	if got, ok := s.Latest(t0, t0.Add(time.Hour)); ok || !got.IsZero() {
		t.Errorf("Latest = %v, %v", got, ok)
	}
	if got := Decide(s, t0, t0.Add(time.Hour), DefaultStartingDeadline); got != (Decision{Action: Wait}) {
		t.Errorf("Decide = %+v", got)
	}
}

func TestDecide(t *testing.T) {
	s := mustParse(t, "0 * * * *", "")
	d := 10 * time.Minute
	ft := at(10, 0, 0)
	base := at(9, 30, 0)
	cases := []struct {
		name      string
		base, now time.Time
		action    Action
		tm, next  time.Time
	}{
		{"on the fire time", base, ft, Fire, ft, at(11, 0, 0)},
		{"on the deadline", base, ft.Add(d), Fire, ft, at(11, 0, 0)},
		{"past the deadline", base, ft.Add(d + time.Nanosecond), SkipMissed, ft, at(11, 0, 0)},
		{"only the latest", at(11, 0, 0), at(13, 30, 0), SkipMissed, at(13, 0, 0), at(14, 0, 0)},
		{"nothing due", at(10, 0, 0), at(10, 30, 0), Wait, time.Time{}, at(11, 0, 0)},
		{"clock skew", at(12, 5, 0), at(10, 30, 0), Wait, time.Time{}, at(13, 0, 0)},
	}
	for _, c := range cases {
		got := Decide(s, c.base, c.now, d)
		if got.Action != c.action || !got.Time.Equal(c.tm) || !got.Next.Equal(c.next) {
			t.Errorf("%s: Decide = %+v; want {%v %v %v}", c.name, got, c.action, c.tm, c.next)
		}
		if c.name == "clock skew" && !got.Next.After(c.base) {
			t.Errorf("clock skew: Next %v not after base %v", got.Next, c.base)
		}
	}
}

func TestNextAnchor(t *testing.T) {
	created := at(8, 0, 0)
	now := at(10, 0, 20)
	got, changed := NextAnchor(nil, created, "0 10 * * *", "", false, now)
	if !changed || got != (Anchor{Time: created, Cron: "0 10 * * *", TimeZone: "UTC"}) {
		t.Errorf("nil prev: %+v, %v", got, changed)
	}

	prev := Anchor{Time: created, Cron: "0 10 * * *", TimeZone: "UTC"}
	susp := Anchor{Time: created, Cron: "0 10 * * *", TimeZone: "UTC", Suspended: true}
	cases := []struct {
		name     string
		prev     Anchor
		cron, tz string
		suspend  bool
		want     Anchor
		changed  bool
	}{
		{"same", prev, "0 10 * * *", "UTC", false, prev, false},
		{"empty zone is UTC", prev, "0 10 * * *", "", false, prev, false},
		{"empty zone in anchor is UTC", Anchor{Time: created, Cron: "0 10 * * *"}, "0 10 * * *", "UTC", false,
			Anchor{Time: created, Cron: "0 10 * * *"}, false},
		{"cron changed", prev, "0 11 * * *", "UTC", false, Anchor{Time: now, Cron: "0 11 * * *", TimeZone: "UTC"}, true},
		{"zone changed", prev, "0 10 * * *", "Europe/Berlin", false, Anchor{Time: now, Cron: "0 10 * * *", TimeZone: "Europe/Berlin"}, true},
		{"resumed", Anchor{Time: created, Cron: "0 10 * * *", TimeZone: "UTC", Suspended: true}, "0 10 * * *", "UTC", false,
			Anchor{Time: now, Cron: "0 10 * * *", TimeZone: "UTC"}, true},
		{"suspended", prev, "0 10 * * *", "UTC", true, Anchor{Time: created, Cron: "0 10 * * *", TimeZone: "UTC", Suspended: true}, true},
		{"stays suspended", susp, "0 10 * * *", "UTC", true, susp, false},
		{"cron changed while suspended", susp, "0 11 * * *", "UTC", true,
			Anchor{Time: now, Cron: "0 11 * * *", TimeZone: "UTC", Suspended: true}, true},
		{"whitespace only", prev, "  0  10 * *\t* ", "UTC", false, prev, false},
		{"whitespace only in anchor", Anchor{Time: created, Cron: "0 10  * * * ", TimeZone: "UTC"}, "0 10 * * *", "UTC", false,
			Anchor{Time: created, Cron: "0 10  * * * ", TimeZone: "UTC"}, false},
	}
	for _, c := range cases {
		p := c.prev
		got, changed := NextAnchor(&p, created, c.cron, c.tz, c.suspend, now)
		if changed != c.changed || !got.Time.Equal(c.want.Time) || got.Cron != c.want.Cron ||
			got.TimeZone != c.want.TimeZone || got.Suspended != c.want.Suspended {
			t.Errorf("%s: %+v, %v; want %+v, %v", c.name, got, changed, c.want, c.changed)
		}
	}

	// An edit just after a fire time not yet acted on does not fire it.
	last := at(10, 0, 0).AddDate(0, 0, -1)
	edited := Anchor{Time: at(10, 0, 20), Cron: "0 10 * * *", TimeZone: "UTC"}
	b := Base(&last, edited)
	if !b.Equal(edited.Time) {
		t.Errorf("Base = %v, want %v", b, edited.Time)
	}
	dec := Decide(mustParse(t, "0 10 * * *", ""), b, at(10, 0, 40), DefaultStartingDeadline)
	if dec.Action != Wait || !dec.Next.Equal(at(10, 0, 0).AddDate(0, 0, 1)) {
		t.Errorf("Decide after edit = %+v, want Wait until tomorrow 10:00", dec)
	}
	if b := Base(nil, edited); !b.Equal(edited.Time) {
		t.Errorf("Base(nil) = %v", b)
	}
	later := at(12, 0, 0)
	if b := Base(&later, edited); !b.Equal(later) {
		t.Errorf("Base(later) = %v", b)
	}
}

func TestDST(t *testing.T) {
	s := mustParse(t, "30 2 * * *", "Europe/Berlin")
	cet := time.FixedZone("CET", 3600)
	cest := time.FixedZone("CEST", 7200)
	check := func(after time.Time, want ...time.Time) []time.Time {
		t.Helper()
		got := s.Upcoming(after, len(want))
		if len(got) != len(want) {
			t.Fatalf("Upcoming(%v) = %v, want %v", after, got, want)
		}
		for i := range want {
			if !got[i].Equal(want[i]) {
				t.Errorf("Upcoming(%v)[%d] = %v, want %v", after, i, got[i], want[i])
			}
		}
		return got
	}
	check(time.Date(2026, 3, 28, 12, 0, 0, 0, cet),
		time.Date(2026, 3, 30, 2, 30, 0, 0, cest), time.Date(2026, 3, 31, 2, 30, 0, 0, cest))
	got := check(time.Date(2026, 10, 24, 12, 0, 0, 0, cest),
		time.Date(2026, 10, 25, 2, 30, 0, 0, cest), time.Date(2026, 10, 25, 2, 30, 0, 0, cet),
		time.Date(2026, 10, 26, 2, 30, 0, 0, cet))
	if RunName("x", got[0]) == RunName("x", got[1]) {
		t.Errorf("repeated hour: both fires named %s", RunName("x", got[0]))
	}

	// The second 02:30 of the repeated hour fires after the first.
	dec := Decide(s, time.Date(2026, 10, 25, 2, 30, 0, 0, cest), time.Date(2026, 10, 25, 2, 31, 0, 0, cet), DefaultStartingDeadline)
	if want := time.Date(2026, 10, 25, 2, 30, 0, 0, cet); dec.Action != Fire || !dec.Time.Equal(want) {
		t.Errorf("repeated hour: Decide = %+v, want Fire %v", dec, want)
	}
}

func TestRunName(t *testing.T) {
	tm := time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)
	want := "nightly-" + strconv.FormatInt(tm.Unix()/60, 10)
	if got := RunName("nightly", tm); got != want {
		t.Errorf("RunName = %q, want %q", got, want)
	}
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Fatal(err)
	}
	if got := RunName("nightly", tm.In(berlin)); got != want {
		t.Errorf("RunName in Berlin = %q, want %q", got, want)
	}
	long := RunName(strings.Repeat("a", 63), tm)
	if len(long) != 72 {
		t.Errorf("long name has %d characters, want 72", len(long))
	}
	if errs := validation.IsDNS1123Subdomain(long); len(errs) > 0 {
		t.Errorf("long name %q: %v", long, errs)
	}
}

func TestDeadline(t *testing.T) {
	d := func(x time.Duration) *time.Duration { return &x }
	cases := []struct {
		in   *time.Duration
		want time.Duration
	}{
		{nil, 10 * time.Minute},
		{d(30 * time.Second), time.Minute},
		{d(48 * time.Hour), 24 * time.Hour},
		{d(15 * time.Minute), 15 * time.Minute},
	}
	for _, c := range cases {
		if got := Deadline(c.in); got != c.want {
			t.Errorf("Deadline(%v) = %v, want %v", c.in, got, c.want)
		}
	}
}

func TestNextAndUpcoming(t *testing.T) {
	s := mustParse(t, "0 9 * * *", "Europe/Berlin")
	n := s.Next(time.Date(2026, 12, 16, 8, 0, 0, 0, time.UTC))
	if want := time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC); !n.Equal(want) {
		t.Errorf("Next = %v, want %v", n, want)
	}
	if n.Location() != s.Location() {
		t.Errorf("Next in %v, want %v", n.Location(), s.Location())
	}
	if got := s.Upcoming(t0, 0); len(got) != 0 {
		t.Errorf("Upcoming(0) = %v", got)
	}
}
