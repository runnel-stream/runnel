package queue

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/util/validation"
)

func TestItemIDStable(t *testing.T) {
	a, b := ItemID("yt:dQw4w9WgXcQ"), ItemID("yt:dQw4w9WgXcQ")
	if a != b {
		t.Fatalf("same key, ids %q and %q", a, b)
	}
	if !ValidID(a) || len(a) != 32 || strings.ToLower(a) != a {
		t.Fatalf("id %q is not 32 lower-case hex characters", a)
	}
	if c := ItemID("yt:other"); c == a {
		t.Fatalf("two keys share id %q", a)
	}
	if ItemID("") == "" || !ValidID(ItemID("")) {
		t.Fatal("empty key has no valid id")
	}
	r1, r2 := RandomID(), RandomID()
	if !ValidID(r1) || !ValidID(r2) || r1 == r2 {
		t.Fatalf("random ids %q %q", r1, r2)
	}
	for _, s := range []string{"", a[:31], a + "0", strings.ToUpper(a), a[:31] + "g", a[:31] + "/"} {
		if ValidID(s) {
			t.Fatalf("ValidID(%q) = true", s)
		}
	}
}

func TestRunNameIsADNSSubdomain(t *testing.T) {
	longQueue := strings.Repeat("q", validation.DNS1123LabelMaxLength)
	for _, q := range []string{"a", "my-queue", longQueue} {
		for _, attempt := range []int{1, 7, 1 << 30, int(^uint(0) >> 1)} {
			name := RunName(q, ItemID("k"), attempt)
			if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
				t.Fatalf("RunName(%q, _, %d) = %q: %v", q, attempt, name, errs)
			}
			if want := fmt.Sprintf("%s-%s-%d", q, ItemID("k"), attempt); name != want {
				t.Fatalf("RunName = %q, want %q", name, want)
			}
		}
	}
}

func TestStateOf(t *testing.T) {
	id := ItemID("k")
	pushed := time.UnixMilli(1732000000000).UTC()
	t1, t2, t3 := pushed.Add(time.Second), pushed.Add(2*time.Second), pushed.Add(3*time.Second)
	retryAt := pushed.Add(time.Minute)
	keepUntil := pushed.Add(24 * time.Hour)
	ms := func(t time.Time) string { return fmt.Sprintf("%013d", t.UnixMilli()) }
	life := RandomLife()
	il := id + "-" + life
	item := Item{ID: id, Life: life, Key: "k", Params: json.RawMessage(`{}`), PushedAt: pushed}

	started := func(at time.Time, attempt, try int) Event {
		return Event{Kind: EventStarted, At: at, Attempt: attempt, Try: try, Run: RunName("q", id, attempt)}
	}
	cases := []struct {
		name   string
		events []Event
		st     State
		entry  string
	}{
		{"none", nil, StateWaiting, "ready/" + ms(pushed) + "-w-" + il + "-0"},
		{"started", []Event{started(t1, 1, 1)}, StateRunning, "running/" + il + "-1"},
		{"retry", []Event{started(t1, 1, 1), {Kind: EventEnded, At: t2, Attempt: 1, Try: 1, Outcome: OutcomeFailed, RetryAt: &retryAt}},
			StateRetrying, "ready/" + ms(retryAt) + "-r-" + il + "-2"},
		{"succeeded", []Event{started(t1, 1, 1), {Kind: EventEnded, At: t2, Attempt: 1, Try: 1, Outcome: OutcomeSucceeded, DeleteAfter: &keepUntil}},
			StateDone, "done/" + ms(keepUntil) + "-" + il + "-2"},
		{"failed", []Event{started(t1, 1, 1), {Kind: EventEnded, At: t2, Attempt: 1, Try: 1, Outcome: OutcomeFailed, DeleteAfter: &keepUntil}},
			StateFailed, "failed/" + ms(keepUntil) + "-" + il + "-2"},
		{"start failed", []Event{started(t1, 1, 1), {Kind: EventEnded, At: t2, Attempt: 1, Try: 1, Outcome: OutcomeStartFailed, DeleteAfter: &keepUntil}},
			StateFailed, "failed/" + ms(keepUntil) + "-" + il + "-2"},
		{"requeued", []Event{started(t1, 1, 1), {Kind: EventEnded, At: t2, Attempt: 1, Try: 1, Outcome: OutcomeFailed, DeleteAfter: &keepUntil}, {Kind: EventRequeued, At: t3}},
			StateWaiting, "ready/" + ms(t3) + "-w-" + il + "-3"},
		{"requeued then started", []Event{started(t1, 1, 1), {Kind: EventEnded, At: t2, Attempt: 1, Try: 1, Outcome: OutcomeFailed, DeleteAfter: &keepUntil}, {Kind: EventRequeued, At: t3}, started(t3, 2, 1)},
			StateRunning, "running/" + il + "-2"},
		{"dropped", []Event{{Kind: EventDropped, At: t1, DeleteAfter: &keepUntil}}, StateDropped, "dropped/" + ms(keepUntil) + "-" + il + "-1"},
		{"started after a retry", []Event{started(t1, 1, 1), {Kind: EventEnded, At: t2, Attempt: 1, Try: 1, Outcome: OutcomeFailed, RetryAt: &retryAt}, started(retryAt, 2, 2)},
			StateRunning, "running/" + il + "-2"},
		{"dropped after a retry", []Event{started(t1, 1, 1), {Kind: EventEnded, At: t2, Attempt: 1, Try: 1, Outcome: OutcomeFailed, RetryAt: &retryAt}, {Kind: EventDropped, At: t3, DeleteAfter: &keepUntil}},
			StateDropped, "dropped/" + ms(keepUntil) + "-" + il + "-3"},
		{"final without a delete time", []Event{started(t1, 1, 1), {Kind: EventEnded, At: t2, Attempt: 1, Try: 1, Outcome: OutcomeSucceeded}},
			StateDone, "done/9999999999999-" + il + "-2"},
		{"dropped without a delete time", []Event{{Kind: EventDropped, At: t1}}, StateDropped, "dropped/9999999999999-" + il + "-1"},
		{"expired after done", []Event{started(t1, 1, 1), {Kind: EventEnded, At: t2, Attempt: 1, Try: 1, Outcome: OutcomeSucceeded, DeleteAfter: &keepUntil}, {Kind: EventExpired, At: keepUntil}},
			StateExpired, ""},
		{"expired after a drop", []Event{{Kind: EventDropped, At: t1, DeleteAfter: &keepUntil}, {Kind: EventExpired, At: keepUntil}}, StateExpired, ""},
	}
	for _, c := range cases {
		events := append([]Event(nil), c.events...)
		for i := range events {
			events[i].Seq = i + 1 // the caller's duty: Seq from the event's key
		}
		st, entry := StateOf(item, events)
		if st != c.st || entry != c.entry {
			t.Errorf("%s: StateOf = %q %q, want %q %q", c.name, st, entry, c.st, c.entry)
		}
	}
}

func TestViewOf(t *testing.T) {
	id := ItemID("k")
	pushed := time.UnixMilli(1732000000000).UTC()
	retryAt := pushed.Add(time.Minute)
	keep := pushed.Add(time.Hour)
	item := Item{ID: id, Key: "k", Params: json.RawMessage(`{}`), PushedAt: pushed}
	events := []Event{
		{Seq: 1, Kind: EventStarted, At: pushed, Attempt: 1, Try: 1, Run: RunName("q", id, 1)},
		{Seq: 2, Kind: EventEnded, At: pushed, Attempt: 1, Try: 1, Outcome: OutcomeFailed, Message: "boom", RetryAt: &retryAt},
		{Seq: 3, Kind: EventStarted, At: retryAt, Attempt: 2, Try: 2, Run: RunName("q", id, 2)},
		{Seq: 4, Kind: EventEnded, At: retryAt, Attempt: 2, Try: 2, Outcome: OutcomeFailed, Message: "bang", DeleteAfter: &keep},
		{Seq: 5, Kind: EventRequeued, At: retryAt},
	}
	v := ViewOf(item, events)
	if v.State != StateWaiting || v.Attempt != 2 || v.Try != 0 || v.Run != RunName("q", id, 2) || v.Message != "bang" || len(v.Events) != 5 {
		t.Fatalf("after requeue: %+v", v)
	}
	events = append(events, Event{Seq: 6, Kind: EventStarted, At: retryAt, Attempt: 3, Try: 1, Run: RunName("q", id, 3)})
	v = ViewOf(item, events)
	if v.State != StateRunning || v.Attempt != 3 || v.Try != 1 || v.Run != RunName("q", id, 3) {
		t.Fatalf("after restart: %+v", v)
	}
	if v := ViewOf(item, nil); v.State != StateWaiting || v.Attempt != 0 || v.Try != 0 || v.Run != "" {
		t.Fatalf("fresh: %+v", v)
	}
}

func TestBackoff(t *testing.T) {
	want := []time.Duration{10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second,
		160 * time.Second, 320 * time.Second, 600 * time.Second, 600 * time.Second}
	for i, w := range want {
		if got := Backoff(10*time.Second, 10*time.Minute, i+1); got != w {
			t.Errorf("try %d: %v, want %v", i+1, got, w)
		}
	}
	for _, try := range []int{63, 64, 100, 1 << 40} {
		if got := Backoff(10*time.Second, 10*time.Minute, try); got != 10*time.Minute {
			t.Errorf("try %d: %v", try, got)
		}
	}
	huge := time.Duration(1<<63 - 1)
	if got := Backoff(time.Hour, huge, 100); got <= 0 || got > huge {
		t.Errorf("huge max: %v", got)
	}
	if got := Backoff(10*time.Second, 10*time.Minute, 0); got != 10*time.Second {
		t.Errorf("try 0: %v", got)
	}
}

func TestFollows(t *testing.T) {
	const maxAttempts = 3
	cases := []struct {
		o     Outcome
		try   int
		final bool
		st    State
	}{
		{OutcomeSucceeded, 1, true, StateDone},
		{OutcomeSucceeded, maxAttempts, true, StateDone},
		{OutcomeStartFailed, 1, true, StateFailed},
		{OutcomeStartFailed, maxAttempts, true, StateFailed},
		{OutcomeCancelled, 1, true, StateFailed},
		{OutcomeCancelled, maxAttempts, true, StateFailed},
		{OutcomeDeleted, 1, true, StateFailed},
		{OutcomeDeleted, maxAttempts, true, StateFailed},
		{OutcomeFailed, 1, false, StateRetrying},
		{OutcomeFailed, maxAttempts, true, StateFailed},
		{OutcomeTimeout, 1, false, StateRetrying},
		{OutcomeTimeout, maxAttempts, true, StateFailed},
	}
	for _, c := range cases {
		final, st := Follows(c.o, c.try, maxAttempts)
		if final != c.final || st != c.st {
			t.Errorf("Follows(%s, %d, %d) = %v %s, want %v %s", c.o, c.try, maxAttempts, final, st, c.final, c.st)
		}
	}
	if final, st := Follows(OutcomeFailed, 1, 1); !final || st != StateFailed {
		t.Errorf("maxAttempts 1: %v %s", final, st)
	}
}

func TestValidatePush(t *testing.T) {
	big := `{"a":"` + strings.Repeat("x", MaxParamsBytes-7) + `"}`
	if len(big) != MaxParamsBytes+1 {
		t.Fatalf("test setup: %d bytes", len(big))
	}
	refused := []struct {
		key    string
		params string
	}{
		{"", `[]`}, {"", `"x"`}, {"", `null`}, {"", ``}, {"", `{`}, {"", `{} {}`}, {"", big},
		{strings.Repeat("k", MaxKeyBytes+1), `{}`}, {"\xff", `{}`},
		{"", `{"a":1,"a":2}`}, {"", `{"a":1,"b":{},"\u0061":2}`},
	}
	for _, r := range refused {
		if err := ValidatePush(r.key, []byte(r.params)); err == nil {
			t.Errorf("ValidatePush(key of %d bytes, %.20q) accepted", len(r.key), r.params)
		} else if !strings.HasPrefix(err.Error(), "queue: ") {
			t.Errorf("error %q", err)
		}
	}
	for _, p := range []string{`{}`, ` {"a": 1} `, `{"a":{"x":1,"x":2},"b":[1,1]}`, big[:len(big)-3] + `"}`} {
		if err := ValidatePush(strings.Repeat("k", MaxKeyBytes), []byte(p)); err != nil {
			t.Errorf("ValidatePush(%.20q): %v", p, err)
		}
	}
}

func TestTruncate(t *testing.T) {
	msg := strings.Repeat("aé€😀", 200) // 10 bytes per round
	if len(msg) != 2000 {
		t.Fatalf("test setup: %d bytes", len(msg))
	}
	for _, m := range []string{msg, "x" + msg, "xx" + msg, "xxx" + msg} {
		got := Truncate(m)
		if len(got) > MaxMessageBytes || !utf8.ValidString(got) || !strings.HasPrefix(m, got) {
			t.Fatalf("Truncate: %d bytes, valid %v", len(got), utf8.ValidString(got))
		}
		if len(got) < MaxMessageBytes-utf8.UTFMax {
			t.Fatalf("Truncate cut too much: %d bytes", len(got))
		}
	}
	if got := Truncate("short"); got != "short" {
		t.Fatalf("Truncate(short) = %q", got)
	}
	if got := Truncate("a\xffb"); !utf8.ValidString(got) {
		t.Fatalf("Truncate kept invalid UTF-8: %q", got)
	}
}

func TestJSONNames(t *testing.T) {
	at := time.UnixMilli(1732000000000).UTC()
	b, err := json.Marshal(Attempt{ID: "i", Attempt: 1, Try: 1, Run: "r", Params: json.RawMessage(`{}`), PushedAt: at, StartedAt: at})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{`"id"`, `"attempt"`, `"try"`, `"run"`, `"params"`, `"pushedAt"`, `"startedAt"`} {
		if !strings.Contains(string(b), f) {
			t.Errorf("Attempt JSON %s lacks %s", b, f)
		}
	}
	b, _ = json.Marshal(Stats{Waiting: 1})
	if strings.Contains(string(b), "oldestWaiting") || !strings.Contains(string(b), `"waiting":1`) {
		t.Errorf("Stats JSON %s", b)
	}
	b, _ = json.Marshal(Stats{OldestWaiting: at})
	if !strings.Contains(string(b), `"oldestWaiting"`) {
		t.Errorf("Stats JSON %s", b)
	}
	b, _ = json.Marshal(Item{ID: "i", Key: "k", Params: json.RawMessage(`{}`), PushedAt: at})
	for _, f := range []string{`"id"`, `"key"`, `"params"`, `"pushedAt"`} {
		if !strings.Contains(string(b), f) {
			t.Errorf("Item JSON %s lacks %s", b, f)
		}
	}
}
