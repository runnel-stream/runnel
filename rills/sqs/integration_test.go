//go:build sqsrill_integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// TestRealSQS runs the rill on a server that speaks the protocol of SQS,
// such as ElasticMQ or LocalStack:
//
//	RUNNEL_SQS_TEST_ENDPOINT=http://127.0.0.1:9324 \
//	  go test -tags sqsrill_integration -run TestRealSQS -count=1 -v ./rills/sqs/
//
// The keys are dummies unless RUNNEL_SQS_TEST_ACCESS_KEY_ID and
// RUNNEL_SQS_TEST_SECRET_ACCESS_KEY are set; RUNNEL_SQS_TEST_REGION is
// us-east-1 by default. It makes queues named runnel-sqstest-…, and deletes
// them at the end.
func TestRealSQS(t *testing.T) {
	endpoint := os.Getenv("RUNNEL_SQS_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("RUNNEL_SQS_TEST_ENDPOINT is not set")
	}
	region := or(os.Getenv("RUNNEL_SQS_TEST_REGION"), "us-east-1")
	o := options{endpoint: endpoint, maxBackoff: time.Second, credentials: credentials.NewStaticCredentialsProvider(
		or(os.Getenv("RUNNEL_SQS_TEST_ACCESS_KEY_ID"), "test"), or(os.Getenv("RUNNEL_SQS_TEST_SECRET_ACCESS_KEY"), "test"), "")}
	cl := sqs.New(sqs.Options{Region: region, BaseEndpoint: &endpoint, Credentials: o.credentials})
	prefix := fmt.Sprintf("runnel-sqstest-%d", time.Now().UnixNano())
	queue := func(name string, attrs map[string]string) string {
		out, err := cl.CreateQueue(t.Context(), &sqs.CreateQueueInput{QueueName: aws.String(prefix + name), Attributes: attrs})
		must(t, err)
		t.Cleanup(func() {
			_, _ = cl.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: out.QueueUrl})
		})
		return prefix + name
	}
	cfg := func(mode, queue, more string) string {
		return fmt.Sprintf(`{"mode":%q,"queue":%q,"region":%q%s}`, mode, queue, region, more)
	}
	rows := func(r ran) (ms []message) {
		for line := range strings.Lines(r.out) {
			var m message
			must(t, json.Unmarshal([]byte(line), &m))
			ms = append(ms, m)
		}
		return ms
	}

	t.Run("standard", func(t *testing.T) {
		q := queue("", nil)
		var in strings.Builder
		for i := range 25 {
			fmt.Fprintf(&in, `{"n":%d,"kind":"ü"}`+"\n", i)
		}
		doWith(t, t.Context(), o, cfg("send", q, `,"attributes":{"kind":"kind","n":"n"}`), in.String()).ok(t)
		// Not deleted, and shown again: the next one reads the same.
		if ms := rows(doWith(t, t.Context(), o, cfg("receive", q, `,"delete":"never","emptyPolls":1`), "").ok(t)); len(ms) != 25 {
			t.Errorf("%d rows with delete never", len(ms))
		}
		ms := rows(doWith(t, t.Context(), o, cfg("receive", q, `,"format":"json","emptyPolls":1`), "").ok(t))
		seen := map[string]bool{}
		for _, m := range ms {
			seen[m.MessageID] = true
			if m.Attributes["kind"] != "ü" || m.Body.(map[string]any)["kind"] != "ü" || m.SentAt == "" || m.ReceiveCount < 1 {
				t.Errorf("row %+v", m)
			}
		}
		if len(seen) != 25 {
			t.Errorf("%d messages", len(seen))
		}
		if r := doWith(t, t.Context(), o, cfg("receive", q, `,"emptyPolls":1`), "").ok(t); r.out != "" {
			t.Errorf("after the deletion: %s", r.out)
		}
	})
	t.Run("failure shows them again", func(t *testing.T) {
		q := queue("-bad", nil)
		doWith(t, t.Context(), o, cfg("send", q, ""), "{\n").ok(t)
		for range 2 {
			doWith(t, t.Context(), o, cfg("receive", q, `,"format":"json","emptyPolls":1`), "").fails(t, "not valid JSON")
		}
	})
	t.Run("fifo", func(t *testing.T) {
		q := queue(".fifo", map[string]string{"FifoQueue": "true"})
		var in strings.Builder
		for i := range 24 {
			fmt.Fprintf(&in, `{"id":%d,"g":"g%d"}`+"\n", i, i%2)
		}
		send := cfg("send", q, `,"groupIdField":"g","deduplicationIdField":"id"`)
		doWith(t, t.Context(), o, send, in.String()).ok(t)
		doWith(t, t.Context(), o, send, in.String()).ok(t) // repeats are dropped
		last := map[string]float64{"g0": -1, "g1": -1}
		ms := rows(doWith(t, t.Context(), o, cfg("receive", q, `,"format":"json","delete":"batch","emptyPolls":1`), "").ok(t))
		for _, m := range ms {
			id := m.Body.(map[string]any)["id"].(float64)
			if at, ok := last[m.GroupID]; !ok || id <= at {
				t.Errorf("group %q: %v after %v", m.GroupID, id, at)
			}
			last[m.GroupID] = id
		}
		if len(ms) != 24 {
			t.Errorf("%d rows", len(ms))
		}
	})
	t.Run("no queue", func(t *testing.T) {
		doWith(t, t.Context(), o, cfg("receive", prefix+"-none", ""), "").fails(t, "looking up the queue", "no such queue")
	})
}
