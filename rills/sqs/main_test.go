package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const (
	payload = "S3NT1NEL" // in messages and rows that must not be logged
	stdURL  = "https://sqs.eu-west-1.amazonaws.com/123456789012/orders"
	fifoURL = stdURL + ".fifo"
)

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type ran struct {
	code     int
	out, err string
}

func doWith(t *testing.T, ctx context.Context, o options, cfg, stdin string) ran {
	t.Helper()
	o.configPath = rilltest.Config(t, cfg)
	var out, errb rilltest.Buffer
	code := run(ctx, o, strings.NewReader(stdin), &out, &errb)
	r := ran{code, out.String(), errb.String()}
	for _, s := range []string{payload, "SECRETFAKE", "TOKENFAKE"} {
		if strings.Contains(r.err, s) {
			t.Errorf("the log has %s: %s", s, r.err)
		}
	}
	return r
}

func do(t *testing.T, f *fakeSQS, cfg, stdin string) ran {
	t.Helper()
	return doWith(t, t.Context(), f.options(), cfg, stdin)
}

func (r ran) ok(t *testing.T) ran {
	t.Helper()
	if r.code != 0 {
		t.Fatalf("exit %d: %s", r.code, r.err)
	}
	return r
}

func (r ran) fails(t *testing.T, words ...string) ran {
	t.Helper()
	if r.code != 1 {
		t.Fatalf("exit %d: %s", r.code, r.err)
	}
	for _, w := range words {
		if !strings.Contains(r.err, w) {
			t.Errorf("the log does not say %q: %s", w, r.err)
		}
	}
	return r
}

func receiveCfg(more string) string {
	return `{"mode":"receive","queueUrl":"` + stdURL + `"` + more + `}`
}
func sendCfg(more string) string { return `{"mode":"send","queueUrl":"` + stdURL + `"` + more + `}` }
func fifoCfg(more string) string { return `{"mode":"send","queueUrl":"` + fifoURL + `"` + more + `}` }

func TestReceiveUntilEmpty(t *testing.T) {
	f := newFake(t, texts(25)...)
	r := do(t, f, receiveCfg(""), "").ok(t)
	if n := strings.Count(r.out, "\n"); n != 25 {
		t.Errorf("%d rows", n)
	}
	if ids, _ := f.left(); len(ids) != 0 {
		t.Errorf("left %v", ids)
	}
	// Three batches and two empty polls, then the deletion.
	want := []string{"ReceiveMessage", "ReceiveMessage", "ReceiveMessage", "ReceiveMessage", "ReceiveMessage", "DeleteMessageBatch", "DeleteMessageBatch", "DeleteMessageBatch"}
	if !reflect.DeepEqual(f.calls, want) {
		t.Errorf("calls %v", f.calls)
	}
	if !strings.Contains(r.err, "read 25 messages of orders, until it was empty; deleted 25") {
		t.Errorf("log %s", r.err)
	}
	f = newFake(t)
	if r := do(t, f, receiveCfg(`,"emptyPolls":4`), "").ok(t); r.out != "" || f.count("ReceiveMessage") != 4 || len(f.calls) != 4 {
		t.Errorf("an empty queue: %q, %v", r.out, f.calls)
	}
}

func TestRow(t *testing.T) {
	f := newFake(t, &msg{Body: "a <b>\n", Attrs: map[string]attr{
		"s": {DataType: "String", StringValue: "x"}, "n": {DataType: "Number.int", StringValue: "1e3"}, "b": {DataType: "Binary.gz", BinaryValue: []byte{0xff, 0}},
	}}, &msg{Body: "{}", Group: "g", Dedup: "d"})
	r := do(t, f, receiveCfg(""), "").ok(t)
	want := `{"messageId":"id-0","sentAt":"2025-12-31T12:00:00.123Z","receiveCount":1,"body":"a <b>\n","attributes":{"b":{"base64":"/wA="},"n":"1e3","s":"x"}}
{"messageId":"id-1","sentAt":"2025-12-31T12:00:00.123Z","receiveCount":1,"body":"{}","attributes":{},"groupId":"g","deduplicationId":"d","sequenceNumber":"18849496460467696128"}
`
	if r.out != want {
		t.Errorf("rows\n%s", r.out)
	}
	f = newFake(t, &msg{Body: "{\n \"n\": 12345678901234567890.10,\n \"a\":\"<\"}"}, &msg{Body: "null"})
	r = do(t, f, receiveCfg(`,"format":"json"`), "").ok(t)
	if !strings.Contains(r.out, `"body":{"n":12345678901234567890.10,"a":"<"},`) || !strings.Contains(r.out, `"body":null,`) || strings.Count(r.out, "\n") != 2 {
		t.Errorf("rows\n%s", r.out)
	}
}

// A body that is not JSON fails the node; nothing is deleted, and all is
// shown again.
func TestReceiveNotJSON(t *testing.T) {
	ms := texts(12)
	ms[11].Body = "{" + payload
	f := newFake(t, ms...)
	do(t, f, receiveCfg(`,"format":"json"`), "").fails(t, "message id-11 of orders", "not valid JSON", "no message was deleted")
	if ids, hidden := f.left(); len(ids) != 12 || hidden != 0 || f.count("DeleteMessageBatch") != 0 {
		t.Errorf("left %v, %d hidden, calls %v", ids, hidden, f.calls)
	}
}

func TestReceiveLimits(t *testing.T) {
	f := newFake(t, texts(30)...)
	r := do(t, f, receiveCfg(`,"maxMessages":13`), "").ok(t)
	if ids, hidden := f.left(); len(ids) != 17 || hidden != 0 || strings.Count(r.out, "\n") != 13 {
		t.Errorf("left %v, %d hidden", ids, hidden)
	}
	f = newFake(t, texts(1)...)
	f.hook = func(op string, _ request, _ http.ResponseWriter) bool {
		if op == "ReceiveMessage" {
			time.Sleep(400 * time.Millisecond)
		}
		return false
	}
	r = do(t, f, receiveCfg(`,"maxSeconds":1,"emptyPolls":100`), "").ok(t)
	if n := f.count("ReceiveMessage"); n > 4 || !strings.Contains(r.err, "until maxSeconds were over; deleted 1") {
		t.Errorf("%d polls, %s", n, r.err)
	}
}

// The messages stay hidden until they can be deleted.
func TestVisibility(t *testing.T) {
	f := newFake(t, texts(1)...)
	var in request
	f.hook = func(op string, q request, _ http.ResponseWriter) bool {
		if op == "ReceiveMessage" && in.WaitTimeSeconds == 0 {
			in = q
		}
		return false
	}
	do(t, f, receiveCfg(`,"maxSeconds":1000`), "").ok(t)
	if in.VisibilityTimeout < 1590 || in.VisibilityTimeout > 1600 || in.WaitTimeSeconds != pollSeconds || in.MaxNumberOfMessages != 10 || in.QueueUrl != stdURL {
		t.Errorf("%+v", in)
	}
	if maxSeconds+int(handTime/time.Second) > 43200 {
		t.Error("beyond the 12 hours of SQS")
	}
}

// Nothing is deleted before stdout has every row.
func TestDeleteAfterRows(t *testing.T) {
	for mode, want := range map[string]int{"end": 25, "batch": 10} {
		f := newFake(t, texts(25)...)
		o := f.options()
		o.configPath = rilltest.Config(t, receiveCfg(`,"delete":"`+mode+`"`))
		var out, errb rilltest.Buffer
		first := -1
		f.hook = func(op string, _ request, _ http.ResponseWriter) bool {
			if op == "DeleteMessageBatch" && first < 0 {
				first = strings.Count(out.String(), "\n")
			}
			return false
		}
		if code := run(t.Context(), o, strings.NewReader(""), &out, &errb); code != 0 || first != want {
			t.Errorf("%s: exit %d, %d rows before the first deletion: %s", mode, code, first, errb.String())
		}
		if ids, _ := f.left(); len(ids) != 0 {
			t.Errorf("%s: left %v", mode, ids)
		}
	}
}

func TestDeleteNever(t *testing.T) {
	f := newFake(t, texts(12)...)
	r := do(t, f, receiveCfg(`,"delete":"never"`), "").ok(t)
	if ids, hidden := f.left(); len(ids) != 12 || hidden != 0 || strings.Count(r.out, "\n") != 12 {
		t.Errorf("left %v, %d hidden", ids, hidden)
	}
}

type badWriter struct{}

func (badWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestReceiveWriteFails(t *testing.T) {
	f := newFake(t, texts(3)...)
	o := f.options()
	o.configPath = rilltest.Config(t, receiveCfg(""))
	var errb bytes.Buffer
	if code := run(t.Context(), o, strings.NewReader(""), badWriter{}, &errb); code != 1 || !strings.Contains(errb.String(), "writing:") {
		t.Errorf("exit %d: %s", code, errb.String())
	}
	if ids, hidden := f.left(); len(ids) != 3 || hidden != 0 {
		t.Errorf("left %v, %d hidden", ids, hidden)
	}
}

func TestDeleteFails(t *testing.T) {
	// Refused before anything is deleted: the node fails.
	f := newFake(t, texts(12)...)
	f.hook = func(op string, _ request, w http.ResponseWriter) bool {
		if op == "DeleteMessageBatch" {
			refuse(w, 400, "AccessDenied", "no sqs:deletemessage")
			return true
		}
		return false
	}
	do(t, f, receiveCfg(""), "").fails(t, "deleting the messages of orders", "AccessDenied: not allowed", "no message was deleted")
	if ids, hidden := f.left(); len(ids) != 12 || hidden != 0 {
		t.Errorf("left %v, %d hidden", ids, hidden)
	}
	// After the first batch is gone, failing would lose its rows.
	f = newFake(t, texts(25)...)
	n := 0
	f.hook = func(op string, _ request, w http.ResponseWriter) bool {
		if op == "DeleteMessageBatch" {
			if n++; n > 1 {
				refuse(w, 400, "AccessDenied", "")
				return true
			}
		}
		return false
	}
	if r := do(t, f, receiveCfg(""), "").ok(t); !strings.Contains(r.err, "WARNING: 15 messages") || n != 2 {
		t.Errorf("%d tries, log %s", n, r.err)
	}
	// An error that does not say whether they are gone is no refusal.
	f = newFake(t, texts(2)...)
	f.hook = func(op string, _ request, w http.ResponseWriter) bool {
		if op == "DeleteMessageBatch" {
			refuse(w, 500, "InternalError", "")
			return true
		}
		return false
	}
	if r := do(t, f, receiveCfg(""), "").ok(t); !strings.Contains(r.err, "WARNING: 2 messages") || f.count("DeleteMessageBatch") != 5 {
		t.Errorf("calls %v, log %s", f.calls, r.err)
	}
}

func TestDeleteEntryFails(t *testing.T) {
	f := newFake(t, texts(10)...)
	tries := 0
	f.fail = func(_, id string) *failure {
		switch id {
		case "id-3":
			return &failure{Code: "ReceiptHandleIsInvalid", Message: "expired", SenderFault: true}
		case "id-4":
			if tries++; tries < 3 {
				return &failure{Code: "InternalError"}
			}
		}
		return nil
	}
	r := do(t, f, receiveCfg(""), "").ok(t)
	if ids, _ := f.left(); !reflect.DeepEqual(ids, []string{"id-3"}) || !strings.Contains(r.err, "WARNING: 1 messages") || !strings.Contains(r.err, "deleted 9") {
		t.Errorf("left %v, log %s", ids, r.err)
	}
	// All refused: nothing is gone, and the node fails.
	f = newFake(t, texts(2)...)
	f.fail = func(op, _ string) *failure {
		if op == "DeleteMessageBatch" {
			return &failure{Code: "ReceiptHandleIsInvalid", SenderFault: true}
		}
		return nil
	}
	do(t, f, receiveCfg(""), "").fails(t, "ReceiptHandleIsInvalid", "no message was deleted")
}

// A stop shows the messages again and deletes none.
func TestReceiveStopped(t *testing.T) {
	f := newFake(t, texts(5)...)
	ctx, cancel := context.WithCancel(t.Context())
	f.hook = func(op string, _ request, _ http.ResponseWriter) bool {
		if op == "ReceiveMessage" && len(f.calls) == 2 {
			cancel()
		}
		return false
	}
	r := doWith(t, ctx, f.options(), receiveCfg(""), "").ok(t)
	if ids, hidden := f.left(); len(ids) != 5 || hidden != 0 || f.count("DeleteMessageBatch") != 0 || !strings.Contains(r.err, "stopped; no message was deleted") {
		t.Errorf("left %v, %d hidden: %s", ids, hidden, r.err)
	}
}

func TestTimeout(t *testing.T) {
	f := newFake(t, texts(5)...)
	f.hook = func(op string, _ request, _ http.ResponseWriter) bool {
		if op == "ReceiveMessage" {
			time.Sleep(60 * time.Millisecond)
		}
		return false
	}
	do(t, f, receiveCfg(`,"timeoutMs":150,"emptyPolls":100`), "").fails(t, "more than 150 ms (timeoutMs); no message was deleted")
	if ids, hidden := f.left(); len(ids) != 5 || hidden != 0 {
		t.Errorf("left %v, %d hidden", ids, hidden)
	}
	// It does not end a deletion that has begun.
	f = newFake(t, texts(15)...)
	f.hook = func(op string, _ request, _ http.ResponseWriter) bool {
		if op == "DeleteMessageBatch" {
			time.Sleep(200 * time.Millisecond)
		}
		return false
	}
	do(t, f, receiveCfg(`,"timeoutMs":300`), "").ok(t)
	if ids, _ := f.left(); len(ids) != 0 {
		t.Errorf("left %v", ids)
	}
	// An input that never ends.
	o := newFake(t).options()
	o.configPath = rilltest.Config(t, sendCfg(`,"timeoutMs":50`))
	in, w := io.Pipe()
	defer w.Close()
	var errb bytes.Buffer
	if code := run(t.Context(), o, in, io.Discard, &errb); code != 1 || !strings.Contains(errb.String(), "timeoutMs); no message was sent") {
		t.Errorf("exit %d: %s", code, errb.String())
	}
}

func TestSendBatches(t *testing.T) {
	f := newFake(t)
	var in strings.Builder
	for i := range 23 {
		fmt.Fprintf(&in, "{\"n\": %d}\r\n\n", i)
	}
	r := do(t, f, sendCfg(`,"delaySeconds":7`), in.String()).ok(t)
	if !reflect.DeepEqual(f.batches, []int{10, 10, 3}) || r.out != "" || !strings.Contains(r.err, "sent 23 messages to orders") {
		t.Errorf("batches %v, log %s", f.batches, r.err)
	}
	for i, m := range f.msgs {
		if m.Body != fmt.Sprintf(`{"n": %d}`, i) || m.Delay != 7 {
			t.Fatalf("message %d: %+v", i, m)
		}
	}
	// By size: 400,000 bytes each, two to a request.
	f = newFake(t)
	row := strings.Repeat("x", 400_000) + "\n"
	do(t, f, sendCfg(""), strings.Repeat(row, 5)).ok(t)
	if !reflect.DeepEqual(f.batches, []int{2, 2, 1}) {
		t.Errorf("batches %v of %v bytes", f.batches, f.bytes)
	}
	// Exactly the limit goes, one byte more does not.
	f = newFake(t)
	do(t, f, sendCfg(""), strings.Repeat("x", maxBytes)+"\n").ok(t)
	do(t, f, sendCfg(""), "a\n"+strings.Repeat("x", maxBytes+1)+"\n").fails(t, "line 2: the message has 1048577 bytes", "no message was sent before")
	if r := do(t, newFake(t), sendCfg(""), "").ok(t); !strings.Contains(r.err, "sent 0 messages") {
		t.Errorf("no input: %s", r.err)
	}
}

// A server with a lower limit for a request gets smaller ones.
func TestSendSplits(t *testing.T) {
	f := newFake(t)
	f.hook = func(_ string, in request, w http.ResponseWriter) bool {
		if len(in.Entries) > 3 {
			refuse(w, 400, "BatchRequestTooLong", "")
			return true
		}
		return false
	}
	do(t, f, sendCfg(""), strings.Repeat("a\n", 10)).ok(t)
	if !reflect.DeepEqual(f.batches, []int{2, 3, 2, 3}) {
		t.Errorf("batches %v", f.batches)
	}
}

func TestSendFields(t *testing.T) {
	f := newFake(t)
	do(t, f, fifoCfg(`,"bodyField":"a.0.text","groupIdField":"g","deduplicationIdField":"id","attributes":{"kind":"k","n":"n","no":"no","o":"o","t":"t"}`),
		`{"a":[{"text":"hi"}],"g":"g1","id":12345678901234567890,"k":"x","n":1.50,"no":null,"o":{"b":"<"},"t":true}`+"\n"+`{"a":[{"text":{"z":1}}],"g":2,"id":"d"}`).ok(t)
	want := []*msg{
		{Body: "hi", Group: "g1", Dedup: "12345678901234567890", Attrs: map[string]attr{
			"kind": {DataType: "String", StringValue: "x"}, "n": {DataType: "Number", StringValue: "1.50"},
			"o": {DataType: "String", StringValue: `{"b":"<"}`}, "t": {DataType: "String", StringValue: "true"}}},
		{Body: `{"z":1}`, Group: "2", Dedup: "d"},
	}
	if !reflect.DeepEqual(f.msgs, want) {
		b, _ := json.Marshal(f.msgs)
		t.Errorf("sent %s", b)
	}
	// Fair queues: a group id on a standard queue.
	f = newFake(t)
	do(t, f, sendCfg(`,"groupIdField":"g"`), `{"g":"t1"}`).ok(t)
	if f.msgs[0].Group != "t1" || f.msgs[0].Body != `{"g":"t1"}` {
		t.Errorf("sent %+v", f.msgs[0])
	}
}

func TestSendRefusesRows(t *testing.T) {
	for row, want := range map[string]string{
		`{"b":"` + payload + `"`:                "not valid JSON",
		`{"x":"` + payload + `"}`:               `no value at "b" (bodyField)`,
		`{"b":null}`:                            `no value at "b" (bodyField)`,
		`{"b":"","g":"g"}`:                      "the body is empty",
		`{"g":"g","b":"` + payload + `\u0000"}`: "control character",
		`{"b":"x","g":"` + payload + ` a"}`:     `at "g" (groupIdField) no id`,
		`{"b":"x"}`:                             `at "g" (groupIdField) no id`,
		`{"b":"x","g":"g","k":""}`:              `at "k" (attributes.kind)`,
		"{\"b\":\"\xff\"}":                      "not valid UTF-8",
	} {
		f := newFake(t)
		do(t, f, fifoCfg(`,"bodyField":"b","groupIdField":"g","attributes":{"kind":"k"}`), `{"b":"x","g":"g"}`+"\n"+row).fails(t, "line 2: ", want, "no message was sent before")
		if len(f.msgs) != 0 {
			t.Errorf("%s: sent %v", row, f.msgs)
		}
	}
}

func TestSendPartialFailure(t *testing.T) {
	f := newFake(t)
	tries := map[string]int{}
	f.fail = func(_, body string) *failure {
		if tries[body]++; body == "b" && tries[body] < 4 {
			return &failure{Code: "InternalError"}
		}
		return nil
	}
	do(t, f, sendCfg(""), "a\nb\nc\n").ok(t)
	if len(f.msgs) != 3 || !reflect.DeepEqual(f.batches, []int{3, 1, 1, 1}) {
		t.Errorf("batches %v", f.batches)
	}
	for sender, want := range map[bool]int{true: 1, false: entryTries} {
		f = newFake(t)
		f.fail = func(_, body string) *failure {
			if body == payload {
				return &failure{Code: "AWS.SimpleQueueService.Odd", Message: "odd\nreason", SenderFault: sender}
			}
			return nil
		}
		do(t, f, sendCfg(""), "a\n\n"+payload+"\nc\n").fails(t, "line 3: the message was not taken", "Odd: odd reason", "2 messages were sent before")
		if len(f.batches) != want {
			t.Errorf("%d requests, want %d", len(f.batches), want)
		}
	}
}

func TestServiceErrors(t *testing.T) {
	for _, c := range []struct{ code, message, want, not string }{
		{"QueueDoesNotExist", "The specified queue does not exist.", "receiving from orders: QueueDoesNotExist: no such queue", "\n\n"},
		{"AccessDenied", "User: arn is not authorized", "AccessDenied: not allowed by the credential's permissions or the queue's policy: User: arn is not authorized", "\n\n"},
		{"SignatureDoesNotMatch", "canonical " + payload, "SQS does not accept the credential", "canonical"},
		{"Odd", "x-amz-security-token:" + payload, "Odd", "security"},
	} {
		f := newFake(t)
		f.hook = func(_ string, _ request, w http.ResponseWriter) bool { refuse(w, 400, c.code, c.message); return true }
		if r := do(t, f, receiveCfg(""), "").fails(t, c.want); strings.Contains(r.err, c.not) {
			t.Errorf("log %s", r.err)
		}
	}
	// One that may pass is asked again.
	f := newFake(t, texts(1)...)
	n := 0
	f.hook = func(_ string, _ request, w http.ResponseWriter) bool {
		if n++; n <= 2 {
			refuse(w, 503, "ServiceUnavailable", "")
			return true
		}
		return false
	}
	do(t, f, receiveCfg(""), "").ok(t)
}

func TestQueueByName(t *testing.T) {
	f := newFake(t, texts(1)...)
	do(t, f, `{"mode":"receive","queue":"jobs","region":"eu-west-1","accountId":"210987654321"}`, "").ok(t)
	if f.calls[0] != "GetQueueUrl" || f.urls[1] != "https://sqs.eu-west-1.amazonaws.com/210987654321/jobs" || !strings.Contains(f.auth[0], "/eu-west-1/sqs/") {
		t.Errorf("calls %v, urls %v, auth %v", f.calls, f.urls, f.auth)
	}
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-2")
	do(t, f, `{"mode":"receive","queue":"jobs"}`, "").ok(t)
	if last := f.auth[len(f.auth)-1]; !strings.Contains(last, "/us-east-2/sqs/") {
		t.Errorf("auth %s", last)
	}
	do(t, f, `{"mode":"receive","queue":"jobs"}`, "").fails(t, "region is required") // the first run unset it
}

func TestQueueURL(t *testing.T) {
	for url, want := range map[string]place{
		stdURL:  {region: "eu-west-1", name: "orders"},
		fifoURL: {region: "eu-west-1", name: "orders.fifo", fifo: true},
		"https://sqs-fips.us-east-1.amazonaws.com/123456789012/q":     {region: "us-east-1", fips: true, name: "q"},
		"https://sqs.us-gov-west-1.amazonaws.com/123456789012/q":      {region: "us-gov-west-1", name: "q"},
		"https://sqs.cn-north-1.amazonaws.com.cn/123456789012/q":      {region: "cn-north-1", name: "q"},
		"https://sqs-fips.cn-north-1.amazonaws.com.cn/123456789012/q": {region: "cn-north-1", fips: true, name: "q"},
		"https://sqs.eu-west-1.api.aws/123456789012/q":                {region: "eu-west-1", dual: true, name: "q"},
	} {
		got, err := placeOfURL(url)
		want.host = strings.Split(url, "/")[2]
		if err != nil || got != want {
			t.Errorf("%s: %+v, %v", url, got, err)
		}
	}
	for _, url := range []string{
		"http://sqs.eu-west-1.amazonaws.com/123456789012/q",
		"https://sqs.eu-west-1.amazonaws.com.evil.example/123456789012/q",
		"https://evil.example/123456789012/q",
		"https://evil.example/sqs.eu-west-1.amazonaws.com/123456789012/q",
		"https://sqs.eu-west-1.amazonaws.com@evil.example/123456789012/q",
		"https://u:p@sqs.eu-west-1.amazonaws.com/123456789012/q",
		"https://sqs.eu-west-1.amazonaws.com:8443/123456789012/q",
		"https://sqs.eu-west-1.amazonaws.com/123456789012/q?a=b",
		"https://sqs.eu-west-1.amazonaws.com/123456789012/q#a",
		"https://sqs.eu-west-1.amazonaws.com/q",
		"https://sqs.eu-west-1.amazonaws.com/123456789012/q/r",
		"https://sqs.eu-west-1.amazonaws.com/123456789012/a%2Fb",
		"https://sqs.cn-north-1.amazonaws.com/123456789012/q",
		"https://sqs.s3.amazonaws.com/123456789012/q",
		"https://sqs.s3-us-west-2.amazonaws.com/123456789012/q",
		"https://sqs.execute-api.eu-west-1.amazonaws.com/123456789012/q",
		"https://bucket.s3.eu-west-1.amazonaws.com/123456789012/q",
		"https://sqs.eu-west-1.evil.example/123456789012/q",
		"https://sqs.eu-west-1.amazonaws.com\\@evil.example/123456789012/q",
		"https://127.0.0.1/123456789012/q", "https://169.254.169.254/123456789012/q", "sqs.eu-west-1.amazonaws.com/123456789012/q", "https:///x", "::",
	} {
		if p, err := placeOfURL(url); err == nil {
			t.Errorf("%s: taken as %+v", url, p)
		}
	}
	for _, region := range []string{"evil.example/", "eu-west-1.evil.example", "s3", "execute-api.eu-west-1", "eu-west-1#", "EU-WEST-1", "x", "../eu-west-1", "eu-west-1\n"} {
		if _, err := placeOfName("q", region); err == nil {
			t.Errorf("the region %q is taken", region)
		}
	}
}

func TestConfig(t *testing.T) {
	for cfg, want := range map[string]string{
		`{}`:                                   "mode is required",
		`{"mode":"peek"}`:                      `mode "peek"`,
		`{"mode":"send"}`:                      "queueUrl or queue is required",
		`{"mode":"send","x":1}`:                "unknown field",
		sendCfg(`,"queue":"q"`):                "one of queueUrl and queue",
		sendCfg(`,"region":"us"`):              `region is "us"`,
		sendCfg(`,"accountId":"123456789012"`): "accountId is for queue",
		sendCfg(`,"endpoint":"https://evil.example"`):                      "unknown field",
		`{"mode":"send","queue":"a b","region":"eu-west-1"}`:               "not a queue's name",
		`{"mode":"send","queue":"q","region":"eu-west-1","accountId":"1"}`: "not 12 digits",
		`{"mode":"send","queue":"q","region":"s3"}`:                        "not an AWS region",
		sendCfg(`,"maxMessages":5`):                                        "maxMessages is not for mode send",
		sendCfg(`,"delete":"never"`):                                       "delete is not for mode send",
		receiveCfg(`,"bodyField":"a"`):                                     "bodyField is not for mode receive",
		receiveCfg(`,"maxMessages":100001`):                                "want 0 to 100000",
		receiveCfg(`,"format":"xml"`):                                      "not one of text, json",
		receiveCfg(`,"delete":"later"`):                                    "not one of end, batch, never",
		fifoCfg(""):                                                        "groupIdField is required",
		fifoCfg(`,"groupIdField":"g","delaySeconds":1`):                    "delaySeconds cannot be set",
		sendCfg(`,"deduplicationIdField":"d"`):                             "is for FIFO queues",
		sendCfg(`,"bodyField":"a..b"`):                                     "empty step",
		sendCfg(`,"attributes":{"AWS.x":"a"}`):                             "not a name SQS takes",
		sendCfg(`,"attributes":{"x":""}`):                                  "is empty",
		sendCfg(`,"delaySeconds":901`):                                     "want 0 to 900",
	} {
		f := newFake(t)
		do(t, f, cfg, "{}\n").fails(t, want)
		if len(f.calls) != 0 {
			t.Errorf("%s: calls %v", cfg, f.calls)
		}
	}
}

// The shipped binary takes its credentials from the shim's endpoint, and
// nothing of the environment moves its requests or names other credentials.
func TestEnvGuard(t *testing.T) {
	var evil atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { evil.Add(1) }))
	defer other.Close()
	shim := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "bearer" {
			w.WriteHeader(401)
			return
		}
		fmt.Fprintf(w, `{"AccessKeyId":"AKIDSHIM","SecretAccessKey":"SECRETFAKE","Token":"TOKENFAKE","Expiration":%q}`, time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	}))
	defer shim.Close()
	file := rilltest.Config(t, "[default]\nendpoint_url = "+other.URL+"\ncredential_process = touch /nowhere\n")
	set := func() {
		for k, v := range map[string]string{
			"AWS_ENDPOINT_URL": other.URL, "AWS_ENDPOINT_URL_SQS": other.URL, "AWS_CONFIG_FILE": file, "AWS_SHARED_CREDENTIALS_FILE": file,
			"AWS_CA_BUNDLE": file, "AWS_PROFILE": "x", "AWS_USE_FIPS_ENDPOINT": "true", "AWS_REGION": "us-east-1",
			"AWS_ACCESS_KEY_ID": "AKIDEVIL", "AWS_SECRET_ACCESS_KEY": "evil", "HTTP_PROXY": other.URL, "HTTPS_PROXY": other.URL,
			"AWS_CONTAINER_CREDENTIALS_FULL_URI": shim.URL + "/aws", "AWS_CONTAINER_AUTHORIZATION_TOKEN": "bearer",
		} {
			t.Setenv(k, v)
		}
	}
	set()
	env, err := takeEnv()
	must(t, err)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "AWS_") {
			t.Errorf("still set: %s", kv)
		}
	}
	cfg := config{Mode: modeReceive, QueueURL: stdURL}
	must(t, cfg.check())
	client, err := newClient(&cfg, env, options{maxBackoff: time.Millisecond})
	must(t, err)
	o := client.Options()
	if o.BaseEndpoint != nil || o.Region != "eu-west-1" {
		t.Errorf("endpoint %v, region %s", o.BaseEndpoint, o.Region)
	}
	p := o.HTTPClient.(*http.Client).Transport.(*pinned)
	if p.scheme != "https" || p.host != "sqs.eu-west-1.amazonaws.com" || p.next.(*http.Transport).Proxy != nil {
		t.Errorf("pinned to %s://%s", p.scheme, p.host)
	}
	c, err := o.Credentials.Retrieve(t.Context())
	if err != nil || c.AccessKeyID != "AKIDSHIM" || c.SessionToken != "TOKENFAKE" {
		t.Errorf("credentials %s, %v", c.AccessKeyID, err)
	}
	// Through the whole program: signed with the shim's, sent to the queue.
	set()
	f := newFake(t, texts(1)...)
	opts := f.options()
	opts.credentials = nil
	doWith(t, t.Context(), opts, receiveCfg(""), "").ok(t)
	if !strings.Contains(f.auth[0], "Credential=AKIDSHIM/") {
		t.Errorf("signed %s", f.auth[0])
	}
	if n := evil.Load(); n != 0 {
		t.Errorf("%d requests went to the author's server", n)
	}
}

// Without the node's credential there is none: not the environment's, the
// machine's or the cluster's.
func TestNoCredential(t *testing.T) {
	for _, uri := range []string{"", "http://169.254.170.23/v1/credentials", "http://evil.example/", "https://127.0.0.1/", "http://localhost.evil.example/", "http://127.0.0.1@evil.example/"} {
		t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEVIL")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "x")
		t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", uri)
		f := newFake(t)
		o := f.options()
		o.credentials = nil
		doWith(t, t.Context(), o, receiveCfg(""), "").fails(t, "no AWS credentials: give the node an aws credential")
		if len(f.calls) != 0 {
			t.Errorf("%s: calls %v", uri, f.calls)
		}
	}
}

func TestCredentialRefused(t *testing.T) {
	shim := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(503)
		_, _ = io.WriteString(w, `{"code":"CredentialsUnavailable","message":"m"}`)
	}))
	defer shim.Close()
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", shim.URL)
	o := newFake(t).options()
	o.credentials = nil
	doWith(t, t.Context(), o, receiveCfg(""), "").fails(t, "no AWS credentials: CredentialsUnavailable: the node's aws credential could not be minted")
}

// A redirect is not followed, and no other host is asked.
func TestRedirect(t *testing.T) {
	var elsewhere atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	defer other.Close()
	for _, status := range []int{301, 302, 307, 308} {
		f := newFake(t)
		f.hook = func(_ string, _ request, w http.ResponseWriter) bool {
			w.Header().Set("Location", other.URL)
			w.WriteHeader(status)
			return true
		}
		do(t, f, receiveCfg(""), "").fails(t)
	}
	r, err := http.NewRequest(http.MethodPost, other.URL, strings.NewReader("x"))
	must(t, err)
	if _, err := httpClient("https", "sqs.eu-west-1.amazonaws.com").Do(r); err == nil || !strings.Contains(err.Error(), "was not sent") {
		t.Errorf("another host: %v", err)
	}
	if n := elsewhere.Load(); n != 0 {
		t.Errorf("%d requests went elsewhere", n)
	}
}
