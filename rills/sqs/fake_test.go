package main

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
)

// attr is a message attribute of the protocol.
type attr struct {
	DataType    string
	StringValue string `json:",omitempty"`
	BinaryValue []byte `json:",omitempty"`
}

// msg is a message of the fake.
type msg struct {
	ID, Body, Group, Dedup string
	Attrs                  map[string]attr
	Delay                  int
	received               int
	hidden                 bool
	visibility             int // the last timeout asked for
}

type result struct {
	Id, MessageId, MD5OfMessageBody string `json:",omitempty"`
}

type failure struct {
	Id, Code, Message string
	SenderFault       bool
}

// request is the fields of all requests.
type request struct {
	QueueUrl, QueueName, QueueOwnerAWSAccountId string
	MaxNumberOfMessages, WaitTimeSeconds        int
	VisibilityTimeout                           int
	Entries                                     []struct {
		Id, ReceiptHandle, MessageBody         string
		MessageGroupId, MessageDeduplicationId string
		DelaySeconds                           int
		VisibilityTimeout                      *int
		MessageAttributes                      map[string]attr
	}
}

// fakeSQS is an in-process server with one queue. A message that was
// received stays hidden until it is shown or deleted.
type fakeSQS struct {
	t    *testing.T
	url  string
	mu   sync.Mutex
	msgs []*msg
	// calls are the operations asked for, in order; batches the sizes of
	// the SendMessageBatch requests that were taken.
	calls   []string
	batches []int
	bytes   []int
	auth    []string
	urls    []string
	// hook, when it says true, has answered the request itself.
	hook func(op string, in request, w http.ResponseWriter) bool
	// fail gives a failure for the entry with a message body, or a
	// message's id.
	fail func(op, key string) *failure
}

func newFake(t *testing.T, msgs ...*msg) *fakeSQS {
	f := &fakeSQS{t: t}
	for i, m := range msgs {
		if m.ID == "" {
			m.ID = fmt.Sprintf("id-%d", i)
		}
		f.msgs = append(f.msgs, m)
	}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	f.url = srv.URL
	return f
}

func texts(n int) []*msg {
	var ms []*msg
	for i := range n {
		ms = append(ms, &msg{Body: fmt.Sprintf(`{"n":%d}`, i)})
	}
	return ms
}

func refuse(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"__type": "com.amazonaws.sqs#" + code, "message": message})
}

func (f *fakeSQS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	op := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "AmazonSQS.")
	var in request
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		f.t.Errorf("%s: %v", op, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, op)
	f.auth = append(f.auth, r.Header.Get("Authorization"))
	f.urls = append(f.urls, in.QueueUrl)
	if f.hook != nil && f.hook(op, in, w) {
		return
	}
	out := map[string]any{}
	var good []result
	var bad []failure
	switch op {
	case "GetQueueUrl":
		out["QueueUrl"] = "https://sqs.eu-west-1.amazonaws.com/" + or(in.QueueOwnerAWSAccountId, "123456789012") + "/" + in.QueueName
	case "ReceiveMessage":
		var ms []any
		for _, m := range f.msgs {
			if m.hidden || len(ms) == in.MaxNumberOfMessages {
				continue
			}
			m.hidden, m.visibility = true, in.VisibilityTimeout
			m.received++
			system := map[string]string{"SentTimestamp": "1767182400123", "ApproximateReceiveCount": strconv.Itoa(m.received), "SenderId": "AIDA"}
			if m.Group != "" {
				system["MessageGroupId"], system["MessageDeduplicationId"], system["SequenceNumber"] = m.Group, m.Dedup, "18849496460467696128"
			}
			ms = append(ms, map[string]any{"MessageId": m.ID, "ReceiptHandle": "rh:" + m.ID, "Body": m.Body, "MD5OfBody": sum(m.Body),
				"Attributes": system, "MessageAttributes": m.Attrs})
		}
		if ms != nil {
			out["Messages"] = ms
		}
	case "DeleteMessageBatch", "ChangeMessageVisibilityBatch":
		for _, e := range in.Entries {
			id := strings.TrimPrefix(e.ReceiptHandle, "rh:")
			if f.fail != nil {
				if no := f.fail(op, id); no != nil {
					no.Id = e.Id
					bad = append(bad, *no)
					continue
				}
			}
			at := slices.IndexFunc(f.msgs, func(m *msg) bool { return m.ID == id })
			if at < 0 {
				f.t.Errorf("%s: no message %q", op, id)
				continue
			}
			if op == "DeleteMessageBatch" {
				f.msgs = slices.Delete(f.msgs, at, at+1)
			} else if e.VisibilityTimeout == nil || *e.VisibilityTimeout != 0 {
				f.t.Errorf("a visibility timeout of %v", e.VisibilityTimeout)
			} else {
				f.msgs[at].hidden = false
			}
			good = append(good, result{Id: e.Id})
		}
	case "SendMessageBatch":
		size := 0
		for _, e := range in.Entries {
			size += len(e.MessageBody)
			if f.fail != nil {
				if no := f.fail(op, e.MessageBody); no != nil {
					no.Id = e.Id
					bad = append(bad, *no)
					continue
				}
			}
			f.msgs = append(f.msgs, &msg{Body: e.MessageBody, Group: e.MessageGroupId, Dedup: e.MessageDeduplicationId, Attrs: e.MessageAttributes, Delay: e.DelaySeconds})
			good = append(good, result{Id: e.Id, MessageId: "m", MD5OfMessageBody: sum(e.MessageBody)})
		}
		f.batches, f.bytes = append(f.batches, len(in.Entries)), append(f.bytes, size)
	default:
		f.t.Errorf("the operation %q", op)
	}
	if op != "ReceiveMessage" && op != "GetQueueUrl" {
		out["Successful"], out["Failed"] = good, bad
	}
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	_ = json.NewEncoder(w).Encode(out)
}

func or(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func sum(s string) string {
	b := md5.Sum([]byte(s))
	return hex.EncodeToString(b[:])
}

func (f *fakeSQS) count(op string) (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.calls {
		if c == op {
			n++
		}
	}
	return n
}

// left is the ids of the messages in the queue, and how many are hidden.
func (f *fakeSQS) left() (ids []string, hidden int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range f.msgs {
		ids = append(ids, m.ID)
		if m.hidden {
			hidden++
		}
	}
	return ids, hidden
}

func (f *fakeSQS) options() options {
	return options{endpoint: f.url, credentials: credentials.NewStaticCredentialsProvider("AKIDFAKE", "SECRETFAKE", "TOKENFAKE"), maxBackoff: 2 * time.Millisecond}
}
