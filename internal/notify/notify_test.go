package notify

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

var (
	t0900 = time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)
	t0905 = time.Date(2026, 12, 16, 9, 5, 0, 0, time.UTC)
)

func failedRun() *v1alpha1.Run {
	run := &v1alpha1.Run{}
	run.Name = "etl-1"
	run.UID = "u1"
	run.CreationTimestamp = metav1.NewTime(t0900.Add(-time.Minute))
	run.Labels = map[string]string{
		names.StartedViaLabel: names.StartedViaCron,
		names.LabelSchedule:   "nightly",
	}
	run.Spec.PipelineRef.Name = "etl"
	run.Status.Phase = v1alpha1.RunFailed
	run.Status.Message = strings.Repeat("é", 5000)
	run.Status.Nodes = []v1alpha1.NodeStatus{
		{ID: "a", Phase: v1alpha1.NodeFailed, Message: "boom"},
		{ID: "b", Phase: v1alpha1.NodeSucceeded},
	}
	st, ct := metav1.NewTime(t0900), metav1.NewTime(t0905)
	run.Status.StartTime = &st
	run.Status.CompletionTime = &ct
	return run
}

func asMap(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("body is not JSON: %v\n%s", err, b)
	}
	return m
}

func TestPayloadOf(t *testing.T) {
	ended := t0905.Add(time.Hour)
	b, err := Body(FormatJSON, PayloadOf(failedRun(), "p", "dev", EventFailed, ended))
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf(`{"version":1,"event":"failed","project":"p","environment":"dev",
		"run":{"name":"etl-1","uid":"u1","pipeline":"etl","phase":"Failed","message":%q,
		"startedAt":"2026-12-16T09:00:00Z","finishedAt":"2026-12-16T09:05:00Z","startedVia":"cron","schedule":"nightly"},
		"failedNodes":[{"id":"a","message":"boom"}]}`, strings.Repeat("é", 2000))
	if got, w := asMap(t, b), asMap(t, []byte(want)); !reflect.DeepEqual(got, w) {
		t.Errorf("body\n got %v\nwant %v", got, w)
	}

	// A queue Run: queue and item, no schedule.
	q := failedRun()
	q.Labels = map[string]string{names.LabelQueue: "jobs", names.LabelQueueItem: "item-7"}
	b, _ = Body(FormatJSON, PayloadOf(q, "p", "dev", EventFailed, ended))
	run := asMap(t, b)["run"].(map[string]any)
	if run["queue"] != "jobs" || run["item"] != "item-7" || run["startedVia"] != "queue" {
		t.Errorf("queue run: %v", run)
	}
	if _, ok := run["schedule"]; ok {
		t.Errorf("queue run has a schedule: %v", run)
	}

	// FailedAtStart without startTime, completionTime or nodes.
	f := failedRun()
	f.Status.FailedAtStart = true
	f.Status.StartTime, f.Status.CompletionTime, f.Status.Nodes = nil, nil, nil
	b, _ = Body(FormatJSON, PayloadOf(f, "p", "dev", EventFailed, ended))
	if !strings.Contains(string(b), `"failedNodes":[]`) {
		t.Errorf("failedNodes is not []: %s", b)
	}
	run = asMap(t, b)["run"].(map[string]any)
	if run["startedAt"] != "2026-12-16T08:59:00Z" || run["finishedAt"] != "2026-12-16T10:05:00Z" {
		t.Errorf("fallback times: %v %v", run["startedAt"], run["finishedAt"])
	}

	// A test payload: no run, failedNodes [].
	b, _ = Body(FormatJSON, TestPayload("p", "dev", "ops"))
	m := asMap(t, b)
	if _, ok := m["run"]; ok || m["event"] != "test" || !strings.Contains(string(b), `"failedNodes":[]`) {
		t.Errorf("test payload: %s", b)
	}
	if strings.Contains(string(b), "ops") {
		t.Errorf("json test payload carries the notifier name: %s", b)
	}
}

func TestSlackText(t *testing.T) {
	r := failedRun()
	r.Status.Message = "line1\nline2 <!channel> & <x>"
	b, err := Body(FormatSlack, PayloadOf(r, "p", "dev", EventFailed, t0905))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"text":"Run etl-1 of etl in p/dev failed: line1 line2 &lt;!channel&gt; &amp; &lt;x&gt;"}`
	if string(b) != want {
		t.Errorf("slack body\n got %s\nwant %s", b, want)
	}

	long := PayloadOf(failedRun(), "p", "dev", EventFailed, t0905)
	long.Run.Message = strings.Repeat("é", 5000)
	txt := SlackText(long)
	msg := strings.TrimPrefix(txt, "Run etl-1 of etl in p/dev failed: ")
	if n := utf8.RuneCountInString(msg); n != MaxMessageRunes {
		t.Errorf("message runes %d, want %d", n, MaxMessageRunes)
	}

	s := failedRun()
	s.Status.Phase = v1alpha1.RunSucceeded
	s.Status.Message = "all\tgood"
	if got := SlackText(PayloadOf(s, "p", "dev", EventSucceeded, t0905)); got != "Run etl-1 of etl in p/dev succeeded" {
		t.Errorf("succeeded: %q", got)
	}
	if got := SlackText(TestPayload("p", "dev", "ops")); got != "Runnel test delivery from p/dev (notifier ops)" {
		t.Errorf("test: %q", got)
	}
	for _, r := range []string{"\u2028", "\u2029", "\u202e", "\u200b", "\u0085"} {
		u := failedRun()
		u.Status.Message = "a" + r + "b"
		if got := SlackText(PayloadOf(u, "p", "dev", EventFailed, t0905)); got != "Run etl-1 of etl in p/dev failed: a b" {
			t.Errorf("%U: %q", []rune(r)[0], got)
		}
	}
	tab := failedRun()
	tab.Status.Message = "a\r\nb\tc"
	for _, txt := range []string{txt, SlackText(PayloadOf(tab, "p", "dev", EventFailed, t0905))} {
		if strings.ContainsAny(txt, "\n\r\t") {
			t.Errorf("text has a line break or tab: %q", txt)
		}
	}
}

func TestSign(t *testing.T) {
	body := []byte(`{"a":1}`)
	mac := hmac.New(sha256.New, []byte("s3cret"))
	mac.Write(body)
	want := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if got := Sign([]byte("s3cret"), body); got != want {
		t.Errorf("Sign = %s, want %s", got, want)
	}

	id := DeliveryID("u1", "n1")
	h := Headers(EventFailed, id, []byte("s3cret"), body)
	if h.Get("X-Runnel-Signature") != want {
		t.Errorf("signature header %q", h.Get("X-Runnel-Signature"))
	}
	if h.Get("X-Runnel-Event") != "failed" || h.Get("X-Runnel-Delivery") != id {
		t.Errorf("headers %v", h)
	}
	if h.Get("Content-Type") != "application/json" || h.Get("User-Agent") != "runnel-notifier/1" {
		t.Errorf("headers %v", h)
	}
	if _, ok := Headers(EventFailed, id, nil, body)["X-Runnel-Signature"]; ok {
		t.Error("signature header without a key")
	}

	if DeliveryID("u1", "n1") != id {
		t.Error("DeliveryID not stable")
	}
	if len(id) != 32 {
		t.Errorf("DeliveryID %q is not 32 characters", id)
	}
	if _, err := hex.DecodeString(id); err != nil {
		t.Errorf("DeliveryID %q is not hex", id)
	}
	sum := sha256.Sum256([]byte("u1/n1"))
	if id != hex.EncodeToString(sum[:])[:32] {
		t.Errorf("DeliveryID %q is not sha256(run/notifier)", id)
	}
	if DeliveryID("u1", "n2") == id {
		t.Error("DeliveryID same for another notifier")
	}
	if TestDeliveryID("123-abc") != "test-123-abc" {
		t.Error("TestDeliveryID")
	}
}

type permErr struct{}

func (permErr) Error() string   { return "permanent" }
func (permErr) Permanent() bool { return true }

func TestClassify(t *testing.T) {
	for _, c := range []struct {
		status int
		want   Outcome
	}{
		{200, Delivered}, {204, Delivered},
		{408, Retry}, {425, Retry}, {429, Retry}, {500, Retry}, {503, Retry},
		{301, GiveUp}, {302, GiveUp}, {400, GiveUp}, {401, GiveUp}, {403, GiveUp}, {404, GiveUp}, {410, GiveUp},
	} {
		if got := Classify(c.status, nil); got != c.want {
			t.Errorf("Classify(%d) = %v, want %v", c.status, got, c.want)
		}
	}
	for _, c := range []struct {
		err  error
		want Outcome
	}{
		{context.DeadlineExceeded, Retry},
		{&net.OpError{Op: "dial", Err: errors.New("connection refused")}, Retry},
		{fmt.Errorf("try: %w", permErr{}), GiveUp},
	} {
		if got := Classify(0, c.err); got != c.want {
			t.Errorf("Classify(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}

func TestNextWait(t *testing.T) {
	for tries, want := range map[int]time.Duration{1: 10 * time.Second, 2: 30 * time.Second, 3: 2 * time.Minute, 4: 10 * time.Minute} {
		if got, ok := NextWait(tries); !ok || got != want {
			t.Errorf("NextWait(%d) = %v %v, want %v", tries, got, ok, want)
		}
	}
	if _, ok := NextWait(5); ok {
		t.Error("NextWait(5) wants another try")
	}
}

func TestCut(t *testing.T) {
	if got := Cut("ééé", 2); got != "éé" {
		t.Errorf("Cut = %q", got)
	}
	if got := Cut("ab", 5); got != "ab" {
		t.Errorf("Cut short = %q", got)
	}
	if got := Cut("a\xffb", 10); !utf8.ValidString(got) {
		t.Errorf("Cut leaves invalid UTF-8: %q", got)
	}
}

// TestFailedNodesCapped: at most MaxFailedNodes failed nodes, in node
// order, and the count of the rest in moreFailedNodes (absent when none).
func TestFailedNodesCapped(t *testing.T) {
	r := failedRun()
	r.Status.Nodes = nil
	for i := range MaxFailedNodes + 3 {
		r.Status.Nodes = append(r.Status.Nodes, v1alpha1.NodeStatus{ID: fmt.Sprintf("n%02d", i), Phase: v1alpha1.NodeFailed, Message: "x"})
	}
	r.Status.Nodes = append(r.Status.Nodes, v1alpha1.NodeStatus{ID: "ok", Phase: v1alpha1.NodeSucceeded})
	p := PayloadOf(r, "p", "dev", EventFailed, t0905)
	if len(p.FailedNodes) != MaxFailedNodes || p.FailedNodes[0].ID != "n00" || p.FailedNodes[MaxFailedNodes-1].ID != "n19" {
		t.Errorf("failed nodes: %v", p.FailedNodes)
	}
	b, _ := Body(FormatJSON, p)
	if got := asMap(t, b)["moreFailedNodes"]; got != float64(3) {
		t.Errorf("moreFailedNodes = %v, want 3: %s", got, b)
	}
	b, _ = Body(FormatJSON, PayloadOf(failedRun(), "p", "dev", EventFailed, t0905))
	if _, ok := asMap(t, b)["moreFailedNodes"]; ok {
		t.Errorf("moreFailedNodes without more: %s", b)
	}
}
