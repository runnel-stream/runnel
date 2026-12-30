package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const (
	testToken = "ya29.test-token"
	subPath   = "/v1/projects/my-project/subscriptions/orders"
	topicPath = "/v1/projects/my-project/topics/orders"
	pullBase  = `"mode":"pull","project":"my-project","subscription":"orders"`
	pubBase   = `"mode":"publish","project":"my-project","topic":"orders"`
)

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// request is a request the fake server got.
type request struct {
	method   string // pull, acknowledge, …
	AckIDs   []string
	Deadline int `json:"ackDeadlineSeconds"`
	Max      int `json:"maxMessages"`
	Messages []message
	size     int
}

// fake is a Pub/Sub server with one subscription and one topic.
type fake struct {
	*httptest.Server
	t testing.TB
	// before may answer a request itself; n counts those of its method,
	// from 1.
	before func(w http.ResponseWriter, r *http.Request, q request, n int) bool

	mu    sync.Mutex
	queue []received
	got   []request
	bad   []string
}

func newFake(t testing.TB, queue ...received) *fake {
	f := &fake{t: t, queue: queue}
	f.Server = httptest.NewServer(f)
	t.Cleanup(func() {
		f.Close()
		for _, b := range f.bad {
			t.Error(b)
		}
	})
	return f
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	path, method, _ := strings.Cut(r.URL.Path, ":")
	q := request{method: method, size: len(body)}
	f.mu.Lock()
	if err := json.Unmarshal(body, &q); err != nil {
		f.bad = append(f.bad, "a body that is not JSON")
	}
	want := subPath
	if method == "publish" {
		want = topicPath
	}
	if r.Method != http.MethodPost || path != want || r.Header.Get("Authorization") != "Bearer "+testToken {
		f.bad = append(f.bad, fmt.Sprintf("%s %s, Authorization %q", r.Method, r.URL.Path, r.Header.Get("Authorization")))
	}
	f.got = append(f.got, q)
	n := 0
	for _, g := range f.got {
		if g.method == method {
			n++
		}
	}
	before := f.before
	f.mu.Unlock()
	if before != nil && before(w, r, q, n) {
		return
	}
	switch method {
	case "pull":
		f.mu.Lock()
		some := f.queue[:min(q.Max, len(f.queue))]
		f.queue = f.queue[len(some):]
		f.mu.Unlock()
		if len(some) == 0 {
			<-r.Context().Done() // as the service, which waits for a message
			return
		}
		answer(w, 200, map[string]any{"receivedMessages": some})
	case "publish":
		ids := make([]string, len(q.Messages))
		for i := range ids {
			ids[i] = strconv.Itoa(i)
		}
		answer(w, 200, map[string]any{"messageIds": ids})
	default:
		answer(w, 200, struct{}{})
	}
}

func answer(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func refuse(w http.ResponseWriter, status int, name, text string) bool {
	answer(w, status, map[string]any{"error": map[string]any{"code": status, "status": name, "message": text}})
	return true
}

// of is the requests of a method.
func (f *fake) of(method string) (out []request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, q := range f.got {
		if q.method == method {
			out = append(out, q)
		}
	}
	return out
}

func (f *fake) acked() (ids []string) {
	for _, q := range f.of("acknowledge") {
		ids = append(ids, q.AckIDs...)
	}
	return ids
}

// released is the messages given back.
func (f *fake) released() (ids []string) {
	for _, q := range f.of("modifyAckDeadline") {
		if q.Deadline == 0 {
			ids = append(ids, q.AckIDs...)
		}
	}
	return ids
}

// fixed is a token that never changes.
type fixed string

func (f fixed) token(context.Context) (string, error) { return string(f), nil }
func (fixed) drop(string)                             {}

var quick = limits{token: time.Second, pull: 50 * time.Millisecond, request: 2 * time.Second, retry: 300 * time.Millisecond,
	backoff: 5 * time.Millisecond, lease: 2 * time.Minute, renew: time.Minute, release: time.Second, linger: 20 * time.Millisecond}

type result struct {
	code     int
	out, err string
}

func (r result) fails(t testing.TB, want ...string) {
	t.Helper()
	if r.code != 1 {
		t.Errorf("exit %d, want 1; stderr %s", r.code, r.err)
	}
	for _, s := range want {
		if !strings.Contains(r.err, s) {
			t.Errorf("stderr %q does not have %q", r.err, s)
		}
	}
	if strings.Contains(r.err, testToken) || strings.Contains(r.err, "s3cret") {
		t.Errorf("the log has what it must not: %s", r.err)
	}
}

func (r result) works(t testing.TB) {
	t.Helper()
	if r.code != 0 {
		t.Fatalf("exit %d, stderr %s", r.code, r.err)
	}
}

func (f *fake) options(cfg string) options {
	return options{configPath: rilltest.Config(f.t, "{"+cfg+"}"), limits: quick, endpoint: f.URL, tokens: fixed(testToken)}
}

func (f *fake) run(cfg, in string) result {
	return do(context.Background(), f.options(cfg), strings.NewReader(in))
}

func do(ctx context.Context, o options, in io.Reader) result {
	var out, errb rilltest.Buffer
	code := run(ctx, o, in, &out, &errb)
	return result{code, out.String(), errb.String()}
}

func msg(i int, data string) received {
	return received{AckID: fmt.Sprintf("ack-%d", i), Message: message{Data: base64.StdEncoding.EncodeToString([]byte(data)),
		MessageID: strconv.Itoa(i), PublishTime: "2026-12-01T10:00:00.123Z"}}
}

func many(n int) (out []received) {
	for i := range n {
		out = append(out, msg(i, "m"))
	}
	return out
}

func TestPull(t *testing.T) {
	a, b := msg(1, `é <b>`), msg(2, "")
	a.Message.Attributes, a.Message.OrderingKey, a.DeliveryAttempt = map[string]string{"k": "v"}, "c-1", 3
	f := newFake(t, a, b)
	r := f.run(pullBase, "")
	r.works(t)
	const want = `{"data":"é <b>","messageId":"1","attributes":{"k":"v"},"publishTime":"2026-12-01T10:00:00.123Z","orderingKey":"c-1","deliveryAttempt":3}
{"data":"","messageId":"2","attributes":{},"publishTime":"2026-12-01T10:00:00.123Z","orderingKey":null,"deliveryAttempt":null}
`
	if r.out != want {
		t.Errorf("got %s", r.out)
	}
	if got := f.acked(); !slices.Equal(got, []string{"ack-1", "ack-2"}) {
		t.Errorf("acknowledged %v", got)
	}
	if n := len(f.of("pull")); n != 1+defaultEmptyPulls {
		t.Errorf("%d pulls", n)
	}
	// Kept at once, before anything else.
	if q := f.of("modifyAckDeadline"); len(q) != 1 || q[0].Deadline != 120 || len(q[0].AckIDs) != 2 {
		t.Errorf("deadlines %+v", q)
	}
	if !strings.Contains(r.err, "pulled 2 messages of projects/my-project/subscriptions/orders, until no more came") {
		t.Error(r.err)
	}
}

func TestPullNothing(t *testing.T) {
	f := newFake(t)
	r := f.run(pullBase+`,"emptyPulls":1`, "")
	r.works(t)
	if r.out != "" || len(f.of("pull")) != 1 || len(f.of("acknowledge")) != 0 {
		t.Errorf("out %q, requests %+v", r.out, f.got)
	}
}

// The service may answer that there is nothing, and that its time is over.
func TestPullEmptyAnswers(t *testing.T) {
	f := newFake(t, msg(1, "a"))
	f.before = func(w http.ResponseWriter, _ *http.Request, q request, n int) bool {
		switch {
		case q.method == "pull" && n == 1:
			answer(w, 200, struct{}{})
			return true
		case q.method == "pull" && n == 2:
			return refuse(w, 504, "DEADLINE_EXCEEDED", "late")
		}
		return false
	}
	r := f.run(pullBase, "")
	r.works(t)
	if strings.Count(r.out, "\n") != 1 || len(f.of("pull")) != 6 {
		t.Errorf("out %q, %d pulls", r.out, len(f.of("pull")))
	}
}

// An answer that takes longer than a pull waits is read to its end.
func TestPullLongAnswer(t *testing.T) {
	f := newFake(t)
	f.before = func(w http.ResponseWriter, _ *http.Request, q request, n int) bool {
		if q.method != "pull" || n > 1 {
			return false
		}
		b, _ := json.Marshal(map[string]any{"receivedMessages": many(2)})
		_, _ = w.Write(b[:20])
		w.(http.Flusher).Flush()
		time.Sleep(3 * quick.pull)
		_, _ = w.Write(b[20:])
		return true
	}
	r := f.run(pullBase+`,"emptyPulls":1`, "")
	r.works(t)
	if len(f.acked()) != 2 {
		t.Errorf("acknowledged %v; %s", f.acked(), r.err)
	}
}

func TestPullFormats(t *testing.T) {
	f := newFake(t, msg(1, "{\"b\": 1.50,\n\"a\":\"<\"}"), msg(2, ""))
	r := f.run(pullBase+`,"format":"json"`, "")
	r.works(t)
	if !strings.HasPrefix(r.out, `{"data":{"b":1.50,"a":"<"},"messageId":"1"`) || !strings.Contains(r.out, `{"data":null,"messageId":"2"`) {
		t.Error(r.out)
	}
	f = newFake(t, msg(1, "\xff\x00"))
	r = f.run(pullBase+`,"format":"base64"`, "")
	r.works(t)
	if !strings.HasPrefix(r.out, `{"data":"/wA=",`) {
		t.Error(r.out)
	}
	for format, data := range map[string]string{"json": "s3cret", "text": "s3cret\xff"} {
		f := newFake(t, msg(1, `1`), msg(77, data))
		f.run(pullBase+`,"format":"`+format+`"`, "").fails(t, "message 77: the data is not", "no message was acknowledged", "gave 2 messages back")
		if len(f.acked()) != 0 || len(f.released()) != 2 {
			t.Errorf("acknowledged %v, given back %v", f.acked(), f.released())
		}
	}
}

func TestMaxMessages(t *testing.T) {
	f := newFake(t, many(2500)...)
	r := f.run(pullBase+`,"maxMessages":2100`, "")
	r.works(t)
	var sizes []int
	for _, q := range f.of("pull") {
		sizes = append(sizes, q.Max)
	}
	if !slices.Equal(sizes, []int{1000, 1000, 100}) || strings.Count(r.out, "\n") != 2100 {
		t.Errorf("pulls of %v, %d rows", sizes, strings.Count(r.out, "\n"))
	}
	// Acknowledged in chunks, each message once.
	acks := f.of("acknowledge")
	if ids := f.acked(); len(acks) != 3 || len(ids) != 2100 || ids[2099] != "ack-2099" {
		t.Errorf("%d requests for %d messages", len(acks), len(ids))
	}
}

func TestMaxSeconds(t *testing.T) {
	f := newFake(t)
	f.before = func(w http.ResponseWriter, _ *http.Request, q request, n int) bool {
		if q.method == "pull" { // without end
			time.Sleep(10 * time.Millisecond)
			answer(w, 200, map[string]any{"receivedMessages": []received{msg(n, "m")}})
			return true
		}
		return false
	}
	r := f.run(pullBase+`,"maxSeconds":1`, "")
	r.works(t)
	if n := strings.Count(r.out, "\n"); n == 0 || n != len(f.acked()) || !strings.Contains(r.err, "until maxSeconds was over") {
		t.Errorf("%d rows, %d acknowledged, %s", n, len(f.acked()), r.err)
	}
}

// With a server that only fails, or is not there, maxSeconds is no success.
func TestMaxSecondsWithoutAnswer(t *testing.T) {
	f := newFake(t)
	f.before = func(w http.ResponseWriter, _ *http.Request, _ request, _ int) bool {
		return refuse(w, 503, "UNAVAILABLE", "")
	}
	o := f.options(pullBase + `,"maxSeconds":1`)
	o.limits.retry = time.Minute
	do(t.Context(), o, nil).fails(t, "until maxSeconds was over", "503 UNAVAILABLE")
	o.endpoint = "http://" + unused(t)
	do(t.Context(), o, nil).fails(t, "until maxSeconds was over", "the connection to Pub/Sub failed")
}

func unused(t *testing.T) string {
	s := httptest.NewServer(nil)
	defer s.Close()
	return s.Listener.Addr().String()
}

// waits is an output whose reader takes nothing until it is let go.
type waits struct {
	rilltest.Buffer
	begun, free chan struct{}
	once        sync.Once
}

func (w *waits) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.begun) })
	<-w.free
	return w.Buffer.Write(p)
}

// Nothing is acknowledged before the output has all rows, and what is held
// is kept meanwhile.
func TestAckAfterOutput(t *testing.T) {
	f := newFake(t, many(1500)...)
	o := f.options(pullBase + `,"maxMessages":1500`)
	o.limits.renew = 10 * time.Millisecond
	out := &waits{begun: make(chan struct{}), free: make(chan struct{})}
	var errb rilltest.Buffer
	code := make(chan int)
	go func() { code <- run(t.Context(), o, nil, out, &errb) }()
	<-out.begun
	for start := time.Now(); len(f.of("modifyAckDeadline")) < 6; time.Sleep(time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			t.Fatal("the messages are not kept")
		}
	}
	if n := len(f.acked()); n != 0 {
		t.Errorf("%d acknowledged before the output took the rows", n)
	}
	close(out.free)
	if c := <-code; c != 0 {
		t.Fatalf("exit %d: %s", c, errb.String())
	}
	if len(f.acked()) != 1500 {
		t.Errorf("%d acknowledged", len(f.acked()))
	}
	for _, q := range f.of("modifyAckDeadline") {
		if q.Deadline != 120 || len(q.AckIDs) > ackIDs {
			t.Errorf("a deadline of %d s for %d messages", q.Deadline, len(q.AckIDs))
		}
	}
}

// A message that comes again while the node holds it is one row, and is
// acknowledged by its newest ID.
func TestDeliveredAgain(t *testing.T) {
	again := msg(1, "m")
	again.AckID = "newer"
	f := newFake(t, msg(1, "m"), msg(2, "m"), again)
	r := f.run(pullBase, "")
	r.works(t)
	if strings.Count(r.out, "\n") != 2 || !slices.Equal(f.acked(), []string{"newer", "ack-2"}) {
		t.Errorf("%s acknowledged %v", r.out, f.acked())
	}
}

func TestKeeping(t *testing.T) {
	for _, c := range []struct {
		status int
		ok     bool
	}{{400, true}, {403, false}} {
		f := newFake(t, many(3)...)
		f.before = func(w http.ResponseWriter, _ *http.Request, q request, _ int) bool {
			return q.method == "modifyAckDeadline" && q.Deadline > 0 && refuse(w, c.status, "NOPE", "no")
		}
		r := f.run(pullBase, "")
		if c.ok {
			r.works(t)
			if strings.Count(r.err, "WARNING") != 1 || len(f.acked()) != 3 {
				t.Errorf("%d: %s", c.status, r.err)
			}
			continue
		}
		r.fails(t, "keeping the messages", "roles/pubsub.subscriber")
		if len(f.acked()) != 0 {
			t.Errorf("acknowledged %v", f.acked())
		}
	}
}

func TestAckFailures(t *testing.T) {
	run := func(before func(w http.ResponseWriter, n int) bool) (*fake, result) {
		f := newFake(t, many(2500)...)
		f.before = func(w http.ResponseWriter, _ *http.Request, q request, n int) bool {
			return q.method == "acknowledge" && before(w, n)
		}
		return f, f.run(pullBase+`,"maxMessages":2500`, "")
	}
	// Refused as a whole: nothing is acknowledged, so the node may fail.
	f, r := run(func(w http.ResponseWriter, _ int) bool { return refuse(w, 403, "PERMISSION_DENIED", "no") })
	r.fails(t, "acknowledging, after all rows were written: HTTP 403 PERMISSION_DENIED: no", "no message was acknowledged")
	if len(f.of("acknowledge")) != 1 || len(f.released()) != 2500 {
		t.Errorf("%d requests, %d given back", len(f.of("acknowledge")), len(f.released()))
	}
	// Once some are, a failure would lose their rows.
	_, r = run(func(w http.ResponseWriter, n int) bool { return n > 1 && refuse(w, 403, "PERMISSION_DENIED", "no") })
	r.works(t)
	if !strings.Contains(r.err, "WARNING: only 1000 of 2500 messages are known to be acknowledged") {
		t.Error(r.err)
	}
	// Nor may it fail when it does not know.
	_, r = run(func(w http.ResponseWriter, _ int) bool { return refuse(w, 500, "INTERNAL", "") })
	r.works(t)
	if !strings.Contains(r.err, "WARNING: only 0 of 2500") || strings.Count(r.out, "\n") != 2500 {
		t.Error(r.err)
	}
	// With exactly-once delivery: the rest goes on.
	f, r = run(func(w http.ResponseWriter, n int) bool { return n == 1 && refuse(w, 400, "FAILED_PRECONDITION", "old") })
	r.works(t)
	if len(f.of("acknowledge")) != 3 || !strings.Contains(r.err, "only 1500 of 2500") {
		t.Error(r.err)
	}
	// What passes is tried again.
	_, r = run(func(w http.ResponseWriter, n int) bool { return n < 3 && refuse(w, 503, "UNAVAILABLE", "") })
	r.works(t)
	if strings.Contains(r.err, "WARNING") {
		t.Error(r.err)
	}
}

func TestStopped(t *testing.T) {
	// While it pulls: everything goes back.
	f := newFake(t, many(3)...)
	ctx, cancel := context.WithCancel(t.Context())
	f.before = func(_ http.ResponseWriter, _ *http.Request, q request, n int) bool {
		if q.method == "pull" && n == 2 {
			cancel()
		}
		return false
	}
	if r := do(ctx, f.options(pullBase), nil); r.code != 0 || len(f.acked()) != 0 || len(f.released()) != 3 {
		t.Errorf("exit %d, acknowledged %v, given back %v: %s", r.code, f.acked(), f.released(), r.err)
	}
	// While it acknowledges: the rest goes back.
	f = newFake(t, many(2500)...)
	ctx, cancel = context.WithCancel(t.Context())
	f.before = func(_ http.ResponseWriter, r *http.Request, q request, n int) bool {
		if q.method == "acknowledge" && n == 2 {
			cancel()
			<-r.Context().Done()
			return true
		}
		return false
	}
	r := do(ctx, f.options(pullBase+`,"maxMessages":2500`), nil)
	if r.code != 0 || len(f.released()) != 1500 || !strings.Contains(r.err, "stopped after 1000 of 2500") {
		t.Errorf("exit %d, %d given back: %s", r.code, len(f.released()), r.err)
	}
}

func TestTimeout(t *testing.T) {
	f := newFake(t, many(3)...)
	o := f.options(pullBase + `,"timeoutMs":200`)
	o.limits.pull = time.Minute
	do(t.Context(), o, nil).fails(t, "the node took more than 200 ms (timeoutMs); no message was acknowledged")
	if len(f.acked()) != 0 || len(f.released()) != 3 {
		t.Errorf("acknowledged %v, given back %v", f.acked(), f.released())
	}
	// An input that never ends.
	in, w := io.Pipe()
	defer w.Close()
	f = newFake(t)
	go func() { _, _ = io.WriteString(w, "{}\n") }()
	do(t.Context(), f.options(pubBase+`,"timeoutMs":300`), in).fails(t, "timeoutMs", "1 messages were published before")
	if len(f.of("publish")) != 1 {
		t.Error("the row waited for more")
	}
}

func TestPublish(t *testing.T) {
	f := newFake(t)
	f.run(pubBase, "{\"a\": 1}\r\n\n  \n{\"a\":2}").works(t)
	q := f.of("publish")
	if len(q) != 1 || len(q[0].Messages) != 2 {
		t.Fatalf("%+v", q)
	}
	if got := decode(t, q[0].Messages[0]); got != `{"a": 1}` {
		t.Errorf("data %q", got)
	}
	f = newFake(t)
	r := f.run(pubBase+`,"dataField":"body.x","orderingKeyField":"id","attributes":{"kind":"tags.0","n":"n","none":"none"}`,
		`{"body":{"x":"é <b>"},"id":7,"tags":["new"],"n":{"a": 1},"none":null}`+"\n"+`{"body":{"x":[1, 2]},"id":null,"tags":[""],"n":1.50,"none":null}`)
	r.works(t)
	ms := f.of("publish")[0].Messages
	if a := ms[0]; decode(t, a) != "é <b>" || a.OrderingKey != "7" || fmt.Sprint(a.Attributes) != `map[kind:new n:{"a":1}]` {
		t.Errorf("%+v", a)
	}
	if b := ms[1]; decode(t, b) != "[1,2]" || b.OrderingKey != "" || fmt.Sprint(b.Attributes) != `map[kind: n:1.50]` {
		t.Errorf("%+v", b)
	}
	if r.out != "" || !strings.Contains(r.err, "published 2 messages to projects/my-project/topics/orders") {
		t.Errorf("out %q, stderr %q", r.out, r.err)
	}
	f = newFake(t)
	f.run(pubBase+`,"dataField":"b","dataFormat":"base64"`, `{"b":"/wA="}`).works(t)
	if got := decode(t, f.of("publish")[0].Messages[0]); got != "\xff\x00" {
		t.Errorf("data %q", got)
	}
	f = newFake(t)
	f.run(pubBase, "").works(t)
	if len(f.of("publish")) != 0 {
		t.Error("something was published")
	}
}

func decode(t *testing.T, m message) string {
	t.Helper()
	b, err := base64.StdEncoding.DecodeString(m.Data)
	must(t, err)
	return string(b)
}

func TestPublishBatches(t *testing.T) {
	f := newFake(t)
	f.run(pubBase, strings.Repeat("{}\n", 2001)).works(t)
	var counts []int
	for _, q := range f.of("publish") {
		counts = append(counts, len(q.Messages))
	}
	sum := 0
	for _, n := range counts {
		sum += n
		if n > batchMessages {
			t.Errorf("a batch of %d", n)
		}
	}
	if sum != 2001 {
		t.Errorf("batches of %v", counts)
	}
	// By bytes: three of 4 MB are not in one request. One of 9 MB is more
	// than 10 MB as base64, and goes alone.
	f = newFake(t)
	o := f.options(pubBase)
	o.limits.linger = time.Minute
	o.limits.request = time.Minute
	mb := func(n int) string { return strings.Repeat("x", n*1_000_000) + "\n" }
	do(t.Context(), o, strings.NewReader(mb(3)+mb(3)+mb(3)+mb(9)+mb(1))).works(t)
	counts = nil
	for _, q := range f.of("publish") {
		counts = append(counts, len(q.Messages))
		if len(q.Messages) > 1 && q.size > batchBytes {
			t.Errorf("a request of %d bytes", q.size)
		}
	}
	if !slices.Equal(counts, []int{2, 1, 1, 1}) {
		t.Errorf("batches of %v", counts)
	}
}

// bodySize is never less than what the message takes in the body.
func TestBodySize(t *testing.T) {
	ms := []*message{{Data: "eA=="}, {Data: "eA==", Attributes: map[string]string{"<": "\u2028\n"}, OrderingKey: "&"}, {Attributes: map[string]string{"a": ""}}}
	b, err := json.Marshal(map[string]any{"messages": ms})
	must(t, err)
	sum := len(`{"messages":[]}`)
	for _, m := range ms {
		n, err := bodySize(m)
		must(t, err)
		sum += n
	}
	if sum < len(b) || sum > len(b)+20*len(ms) {
		t.Errorf("%d, and the body has %d", sum, len(b))
	}
}

func TestPublishBadRows(t *testing.T) {
	for _, c := range []struct{ cfg, row, want string }{
		{``, strings.Repeat("x", batchBytes+1), "the message has 10000001 bytes, and Pub/Sub takes 10000000"},
		{`,"dataField":"a"`, `{"b":"s3cret"}`, "dataField a: the row has no such field"},
		{`,"dataField":"a"`, `s3cret`, "the row is not JSON"},
		{`,"dataField":"a"`, "{\"a\":\"s3cret\xff\"}", "not valid UTF-8"},
		{`,"dataField":"a"`, `{"a":"s3cret\ud800"}`, "half a character"},
		{`,"dataField":"a"`, `{"a":null}`, "neither data nor an attribute"},
		{`,"dataField":"a","dataFormat":"base64"`, `{"a":"s3cret!"}`, "the value is not base64"},
		{`,"orderingKeyField":"a.0"`, `{"a":[]}`, "orderingKeyField a.0: the row has no such field"},
		{`,"orderingKeyField":"a"`, `{"a":"` + strings.Repeat("k", 1025) + `"}`, "an ordering key may have 1024"},
		{`,"attributes":{"x":"a"}`, `{"a":"` + strings.Repeat("k", 1025) + `"}`, "attribute x: the value has 1025 bytes"},
	} {
		f := newFake(t)
		o := f.options(pubBase + c.cfg)
		o.limits.linger = time.Minute
		do(t.Context(), o, strings.NewReader("\n"+c.row+"\n")).fails(t, "line 2: ", c.want, "0 messages were published before")
		if len(f.of("publish")) != 0 {
			t.Errorf("%s: published", c.want)
		}
	}
}

func TestPublishRetries(t *testing.T) {
	f := newFake(t)
	f.before = func(w http.ResponseWriter, _ *http.Request, _ request, n int) bool {
		switch n {
		case 1:
			return refuse(w, 429, "RESOURCE_EXHAUSTED", "slow down")
		case 2:
			return refuse(w, 503, "UNAVAILABLE", "")
		case 3:
			panic(http.ErrAbortHandler) // the connection breaks
		}
		return false
	}
	// In order, one request at a time.
	r := f.run(pubBase+`,"orderingKeyField":"k"`, strings.Repeat(`{"k":"a"}`+"\n", 1000)+`{"k":"b"}`)
	r.works(t)
	q := f.of("publish")
	if n := len(q); n < 5 || len(q[n-1].Messages) == 0 || q[n-1].Messages[len(q[n-1].Messages)-1].OrderingKey != "b" {
		t.Errorf("%d requests", n)
	}
	for i := range 3 {
		if len(q[i].Messages) != len(q[3].Messages) {
			t.Errorf("try %d had %d messages", i, len(q[i].Messages))
		}
	}

	f = newFake(t)
	f.before = func(w http.ResponseWriter, _ *http.Request, _ request, _ int) bool {
		return refuse(w, 503, "UNAVAILABLE", "down")
	}
	f.run(pubBase, "{}\n").fails(t, "publishing line 1: HTTP 503 UNAVAILABLE: down; gave up after", "may have been published")

	f = newFake(t)
	f.before = func(w http.ResponseWriter, _ *http.Request, _ request, _ int) bool {
		return refuse(w, 404, "NOT_FOUND", "Resource not found (resource=orders). "+testToken)
	}
	r = f.run(pubBase, "{}\n{}\n")
	r.fails(t, "HTTP 404 NOT_FOUND: Resource not found (resource=orders). [token]")
	if len(f.of("publish")) != 1 {
		t.Error("a 404 was tried again")
	}
}

// A redirect, which could take the token to another host, is not followed.
func TestRedirect(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("the redirect was followed") }))
	defer other.Close()
	for _, status := range []int{302, 307, 308} {
		f := newFake(t)
		f.before = func(w http.ResponseWriter, r *http.Request, _ request, _ int) bool {
			http.Redirect(w, r, other.URL+r.URL.Path, status)
			return true
		}
		f.run(pullBase, "").fails(t, fmt.Sprintf("HTTP %d: a redirect, which is not followed", status))
		f.run(pubBase, "{}").fails(t, "a redirect")
	}
}

func metadataServer(t *testing.T, h http.HandlerFunc) string {
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return strings.TrimPrefix(s.URL, "http://")
}

// The environment, which the author of a Pipeline sets, neither names the
// server nor where the token comes from.
func TestEnvironment(t *testing.T) {
	trap := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { t.Errorf("asked for %s", r.URL) }))
	defer trap.Close()
	addr := strings.TrimPrefix(trap.URL, "http://")
	key := rilltest.Config(t, fmt.Sprintf(`{"type":"external_account","audience":"a","subject_token_type":"urn:ietf:params:oauth:token-type:jwt",
		"token_url":"%s/sts","credential_source":{"url":"%s/subject"}}`, trap.URL, trap.URL))
	for k, v := range map[string]string{"PUBSUB_EMULATOR_HOST": addr, "GOOGLE_APPLICATION_CREDENTIALS": key, "GOOGLE_CLOUD_UNIVERSE_DOMAIN": addr,
		"HTTP_PROXY": trap.URL, "HTTPS_PROXY": trap.URL, "ALL_PROXY": trap.URL, "CLOUDSDK_API_ENDPOINT_OVERRIDES_PUBSUB": trap.URL,
		"GOOGLE_API_USE_MTLS_ENDPOINT": "always", "GOOGLE_CLOUD_PROJECT": "other"} {
		t.Setenv(k, v)
	}
	asked := 0
	t.Setenv(envMetadata, metadataServer(t, func(w http.ResponseWriter, r *http.Request) {
		asked++
		if r.URL.Path != tokenPath || r.Header.Get("Metadata-Flavor") != "Google" {
			t.Errorf("asked for %s", r.URL)
		}
		answer(w, 200, map[string]any{"access_token": testToken, "expires_in": 3000})
	}))
	f := newFake(t, many(1)...)
	o := f.options(pullBase)
	o.tokens = nil
	do(t.Context(), o, nil).works(t)
	if asked != 1 {
		t.Errorf("asked %d times for a token", asked)
	}
	if p := newHTTP().Transport.(*http.Transport).Proxy; p != nil {
		t.Error("the client takes a proxy")
	}
	var c config
	if got := c.endpoint(); got != "https://pubsub.googleapis.com" {
		t.Error(got)
	}
	c.Region = "europe-west1"
	if got := c.endpoint(); got != "https://europe-west1-pubsub.googleapis.com" {
		t.Error(got)
	}
}

func TestToken(t *testing.T) {
	run := func(ctx context.Context, host, cfg string) result {
		t.Setenv(envMetadata, host)
		f := newFake(t)
		o := f.options(pullBase + cfg)
		o.tokens = nil
		r := do(ctx, o, nil)
		if len(f.got) != 0 {
			t.Error("asked Pub/Sub without a token")
		}
		return r
	}
	begin := time.Now()
	run(t.Context(), "", "").fails(t, "could not produce a token: the node has no Google credential; the node needs credentials: {gcp: <name>}")
	run(t.Context(), unused(t), "").fails(t, "nothing answers where the node gets it")
	run(t.Context(), rilltest.Silent(t), "").fails(t, "nothing answered within 1s")
	run(t.Context(), rilltest.Silent(t), `,"timeoutMs":100`).fails(t, "more than 100 ms (timeoutMs)")
	run(t.Context(), metadataServer(t, func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "s3cret", 503) }), "").fails(t, "HTTP 503: see the node's log")
	run(t.Context(), metadataServer(t, func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "s3cret") }), "").fails(t, "the answer has none")
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if r := run(ctx, rilltest.Silent(t), ""); r.code != 0 {
		t.Errorf("stopped: exit %d", r.code)
	}
	if d := time.Since(begin); d > 10*time.Second {
		t.Errorf("it took %v", d)
	}
}

func TestTokenRenewed(t *testing.T) {
	n, fail := 0, false
	seconds := 3000
	m := newMetadata(metadataServer(t, func(w http.ResponseWriter, _ *http.Request) {
		if fail {
			http.Error(w, "", 404)
			return
		}
		n++
		answer(w, 200, map[string]any{"access_token": fmt.Sprint("t", n), "expires_in": seconds})
	}), quick)
	want := func(s string) {
		t.Helper()
		if got, err := m.token(t.Context()); got != s || err != nil {
			t.Errorf("%q %v, want %s", got, err, s)
		}
	}
	want("t1")
	want("t1")
	m.drop("other")
	want("t1")
	m.drop("t1")
	seconds = 30 // ends soon
	want("t2")
	want("t3")
	fail = true
	want("t3") // still good
	m.expiry = time.Now()
	if _, err := m.token(t.Context()); !errors.As(err, new(tokenError)) {
		t.Errorf("%v", err)
	}
}

// A token Google does not take is got anew, once.
func TestUnauthorized(t *testing.T) {
	asked := 0
	t.Setenv(envMetadata, metadataServer(t, func(w http.ResponseWriter, _ *http.Request) {
		asked++
		answer(w, 200, map[string]any{"access_token": testToken, "expires_in": 3000})
	}))
	f := newFake(t)
	f.before = func(w http.ResponseWriter, _ *http.Request, _ request, _ int) bool {
		return refuse(w, 401, "UNAUTHENTICATED", "no")
	}
	o := f.options(pubBase)
	o.tokens = nil
	do(t.Context(), o, strings.NewReader("{}")).fails(t, "HTTP 401 UNAUTHENTICATED: no (Google does not accept the node's credential)")
	if asked != 2 || len(f.of("publish")) != 2 {
		t.Errorf("%d tokens, %d requests", asked, len(f.of("publish")))
	}
}

func TestConfig(t *testing.T) {
	good := func(s, path string) {
		t.Helper()
		var c config
		must(t, json.Unmarshal([]byte("{"+s+"}"), &c))
		if err := c.check(); err != nil {
			t.Errorf("%s: %v", s, err)
		} else if got := c.path("x"); got != path {
			t.Errorf("%s: path %s", s, got)
		}
	}
	good(pullBase, subPath+":x")
	good(pullBase+`,"dataFormat":"text","region":"us-central1"`, subPath+":x")
	good(pubBase+`,"format":"text","maxMessages":100000,"emptyPulls":3`, topicPath+":x")
	good(`"mode":"pull","subscription":"projects/my-project/subscriptions/orders"`, subPath+":x")
	good(`"mode":"publish","project":"example.com:my-project","topic":"a%2F..b"`, "/v1/projects/example.com:my-project/topics/a%252F..b:x")
	for s, want := range map[string]string{
		``:                                      "mode is required",
		`"mode":"push"`:                         "is not pull or publish",
		`"mode":"pull","project":"my-project"`:  "subscription is required",
		`"mode":"pull","subscription":"orders"`: "project is required",
		`"mode":"pull","project":"My","subscription":"orders"`:                                              "not a project ID",
		`"mode":"pull","project":"my-project/x","subscription":"orders"`:                                    "not a project ID",
		`"mode":"pull","project":"my-project","subscription":"or"`:                                          "is not a name",
		`"mode":"pull","project":"my-project","subscription":"a?b=c"`:                                       "is not a name",
		`"mode":"pull","project":"my-project","subscription":"a:b"`:                                         "is not a name",
		`"mode":"pull","project":"my-project","subscription":"abc\n"`:                                       "is not a name",
		`"mode":"pull","project":"my-project","subscription":"../../x"`:                                     "is not a name or projects/",
		`"mode":"pull","subscription":"projects/my-project/topics/orders"`:                                  "is not a name or projects/",
		`"mode":"pull","subscription":"projects/../subscriptions/orders"`:                                   "not a project ID",
		`"mode":"pull","project":"other-project","subscription":"projects/my-project/subscriptions/orders"`: "leave project out",
		pullBase + `,"region":"evil.example.com/"`:                                                          "is not a region",
		pullBase + `,"region":"us-central1.evil"`:                                                           "is not a region",
		pullBase + `,"topic":"orders"`:                                                                      "topic is not for mode pull",
		pullBase + `,"dataField":"a"`:                                                                       "not for mode pull",
		pubBase + `,"maxMessages":5`:                                                                        "not for mode publish",
		pullBase + `,"maxMessages":100001`:                                                                  "want 0 to 100000",
		pullBase + `,"maxSeconds":-1`:                                                                       "maxSeconds is -1",
		pullBase + `,"format":"xml"`:                                                                        "is not one of",
		pubBase + `,"dataFormat":"base64"`:                                                                  "needs dataField",
		pubBase + `,"dataField":"a..b"`:                                                                     "empty step",
		pubBase + `,"attributes":{"googx":"a"}`:                                                             "not a name Pub/Sub takes",
		pubBase + `,"attributes":{"x":""}`:                                                                  "empty step",
	} {
		var c config
		must(t, json.Unmarshal([]byte("{"+s+"}"), &c))
		if err := c.check(); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", s, err, want)
		}
	}
	f := newFake(t)
	f.run(pullBase+`,"endpoint":"https://evil.example.com"`, "").fails(t, "unknown field")
}

func TestChunks(t *testing.T) {
	var ids []string
	for range 3000 {
		ids = append(ids, strings.Repeat("a", 500))
	}
	n := 0
	for _, c := range chunks(ids) {
		b, err := json.Marshal(c)
		must(t, err)
		if len(c) > ackIDs || len(b) > ackBytes+2 {
			t.Errorf("%d IDs, %d bytes", len(c), len(b))
		}
		n += len(c)
	}
	if n != 3000 || chunks(nil) != nil {
		t.Errorf("%d IDs", n)
	}
}
