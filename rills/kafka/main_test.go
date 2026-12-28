package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const payload = "S3NT1NEL" // in messages and rows that must not be logged

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// fake is an in-process cluster with the topic "events".
type fake struct {
	t  *testing.T
	c  *kfake.Cluster
	cl *kgo.Client
}

func newFake(t *testing.T, partitions int32, opts ...kfake.Opt) *fake {
	t.Helper()
	t.Setenv(envWorkID, "")
	c, err := kfake.NewCluster(append([]kfake.Opt{kfake.NumBrokers(2), kfake.SeedTopics(partitions, "events")}, opts...)...)
	must(t, err)
	t.Cleanup(c.Close)
	return &fake{t: t, c: c}
}

// client is a plain client of the cluster, which picks partitions by hand.
func (f *fake) client(opts ...kgo.Opt) *kgo.Client {
	f.t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(f.c.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.DisableClientMetrics()}, opts...)...)
	must(f.t, err)
	f.t.Cleanup(cl.Close)
	return cl
}

// send produces values to a partition.
func (f *fake) send(partition int32, values ...string) {
	f.t.Helper()
	var recs []*kgo.Record
	for _, v := range values {
		recs = append(recs, &kgo.Record{Value: []byte(v)})
	}
	f.records(partition, recs...)
}

func (f *fake) records(partition int32, recs ...*kgo.Record) {
	f.t.Helper()
	if f.cl == nil {
		f.cl = f.client()
	}
	for _, r := range recs {
		r.Topic, r.Partition = "events", partition
	}
	must(f.t, f.cl.ProduceSync(context.Background(), recs...).FirstErr())
}

// offsets are the group's, by partition.
func (f *fake) offsets(group string) map[int32]int64 {
	f.t.Helper()
	os, err := kadm.NewClient(f.client()).FetchOffsets(context.Background(), group)
	if !errors.Is(err, kerr.GroupIDNotFound) {
		must(f.t, err)
	}
	got := map[int32]int64{}
	os.Each(func(o kadm.OffsetResponse) { got[o.Partition] = o.At })
	return got
}

func (f *fake) wantOffsets(group, want string) {
	f.t.Helper()
	if got := fmt.Sprint(f.offsets(group)); got != want {
		f.t.Errorf("offsets of %s: %s, want %s", group, got, want)
	}
}

// config is a config for the cluster: fields after mode, brokers and topic.
func (f *fake) config(mode, more string) string {
	b, _ := json.Marshal(f.c.ListenAddrs())
	return fmt.Sprintf(`{"mode":%q,"brokers":%s,"topic":"events"%s}`, mode, b, more)
}

func (f *fake) consume(more string) (int, []message, string) {
	f.t.Helper()
	return rows(f.t, f.config(modeConsume, `,"group":"g"`+more))
}

type result struct {
	code     int
	out, err string
}

func start(ctx context.Context, t *testing.T, cfg, creds string, in io.Reader, stdout io.Writer, stderr io.Writer) int {
	t.Helper()
	return run(ctx, options{configPath: rilltest.Config(t, cfg), credentialsDir: creds, stall: 2 * time.Second}, in, stdout, stderr)
}

func do(t *testing.T, cfg, in string) result { return doWith(t, cfg, "", in) }

func doWith(t *testing.T, cfg, creds, in string) result {
	t.Helper()
	var out, errb rilltest.Buffer
	code := start(context.Background(), t, cfg, creds, strings.NewReader(in), &out, &errb)
	r := result{code, out.String(), errb.String()}
	if strings.Contains(r.err, payload) {
		t.Errorf("the log has the payload: %s", r.err)
	}
	return r
}

func parse(t *testing.T, out string) []message {
	t.Helper()
	var ms []message
	for _, l := range strings.Split(strings.TrimSuffix(out, "\n"), "\n") {
		if l == "" {
			continue
		}
		var m message
		must(t, json.Unmarshal([]byte(l), &m))
		ms = append(ms, m)
	}
	return ms
}

func rows(t *testing.T, cfg string) (int, []message, string) {
	t.Helper()
	r := do(t, cfg, "")
	return r.code, parse(t, r.out), r.err
}

func (r result) fails(t *testing.T, texts ...string) {
	t.Helper()
	if r.code != 1 {
		t.Errorf("exit %d, want 1; log %s", r.code, r.err)
	}
	for _, s := range texts {
		if !strings.Contains(r.err, s) {
			t.Errorf("the log does not say %q: %s", s, r.err)
		}
	}
}

func ints(from, to int) []string {
	var vs []string
	for i := from; i < to; i++ {
		vs = append(vs, fmt.Sprint(i))
	}
	return vs
}

// hook calls f once, before the first write.
type hook struct {
	io.Writer
	once sync.Once
	f    func()
}

func (h *hook) Write(p []byte) (int, error) {
	h.once.Do(h.f)
	return h.Writer.Write(p)
}

func TestConsumeStopsAtTheEndOfTheStart(t *testing.T) {
	f := newFake(t, 3)
	f.send(0, ints(0, 2000)...)
	f.send(2, `{"a": 1}`)
	var out, errb rilltest.Buffer
	w := &hook{Writer: &out, f: func() { f.send(0, "9"); f.send(1, "9"); f.send(2, "9") }}
	cfg := f.config(modeConsume, `,"group":"g"`)
	if code := start(context.Background(), t, cfg, "", strings.NewReader(""), w, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	ms := parse(t, out.String())
	if len(ms) != 2001 {
		t.Fatalf("%d rows, want 2001", len(ms))
	}
	next := map[int32]int64{}
	for _, m := range ms {
		if m.Offset != next[m.Partition] {
			t.Fatalf("partition %d: offset %d, want %d", m.Partition, m.Offset, next[m.Partition])
		}
		next[m.Partition]++
	}
	f.wantOffsets("g", "map[0:2000 1:0 2:1]")

	// What came later is the next run's, and then there is nothing.
	if code, ms, log := f.consume(""); code != 0 || len(ms) != 3 {
		t.Errorf("second run: exit %d, %d rows, want 3: %s", code, len(ms), log)
	}
	if code, ms, log := f.consume(""); code != 0 || len(ms) != 0 {
		t.Errorf("third run: exit %d, %d rows, want 0: %s", code, len(ms), log)
	}
	f.wantOffsets("g", "map[0:2001 1:1 2:2]")
	// Another group reads all.
	if _, ms, _ := rows(t, f.config(modeConsume, `,"group":"h"`)); len(ms) != 2004 {
		t.Errorf("another group: %d rows, want 2004", len(ms))
	}
}

func TestConsumeEmptyTopic(t *testing.T) {
	f := newFake(t, 2)
	begin := time.Now()
	code, ms, log := f.consume("")
	if code != 0 || len(ms) != 0 || !strings.Contains(log, "read 0 messages") {
		t.Errorf("exit %d, %d rows, %s", code, len(ms), log)
	}
	if d := time.Since(begin); d > 5*time.Second {
		t.Errorf("it took %v", d)
	}
}

func TestConsumeRow(t *testing.T) {
	f := newFake(t, 1)
	at := time.UnixMilli(1766491200123)
	f.records(0,
		&kgo.Record{Key: []byte("k<1>"), Value: []byte("{\"n\": 12345678901234567890,\n \"s\": \"<é>\"}"), Timestamp: at, Headers: []kgo.RecordHeader{
			{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("x")}, {Key: "b", Value: []byte("y")}, {Key: "raw", Value: []byte{0xff, 0}}, {Key: "none"}}},
		&kgo.Record{Value: nil, Timestamp: at.Add(-123 * time.Millisecond)})
	r := do(t, f.config(modeConsume, `,"group":"g"`), "")
	want := `{"topic":"events","partition":0,"offset":0,"timestamp":"2025-12-23T12:00:00.123Z","key":"k<1>","value":{"n":12345678901234567890,"s":"<é>"},"headers":{"a":"1","b":["x","y"],"none":null,"raw":{"base64":"/wA="}}}
{"topic":"events","partition":0,"offset":1,"timestamp":"2025-12-23T12:00:00Z","key":null,"value":null,"headers":{}}
`
	if r.code != 0 || r.out != want {
		t.Errorf("exit %d, %s\n%swant\n%s", r.code, r.err, r.out, want)
	}
	r = do(t, f.config(modeConsume, `,"group":"h","valueFormat":"base64","keyFormat":"base64","maxMessages":1`), "")
	if !strings.Contains(r.out, `"key":"azwxPg==","value":"eyJuIjog`) {
		t.Errorf("base64: %s%s", r.out, r.err)
	}
}

func TestConsumeBadValues(t *testing.T) {
	for _, c := range []struct{ name, more, value, key, want string }{
		{"json", "", `{"` + payload, "", "the value is not valid JSON"},
		{"empty", "", ``, "", "the value is not valid JSON"},
		{"text", `,"valueFormat":"text"`, payload + "\xff", "", "the value is not UTF-8 text"},
		{"key", "", "1", payload + "\xff", "the key is not UTF-8 text"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(t, 2)
			f.send(1, "1", "2")
			f.records(1, &kgo.Record{Key: []byte(c.key), Value: []byte(c.value)})
			do(t, f.config(modeConsume, `,"group":"g"`+c.more), "").fails(t, "topic events, partition 1, offset 2: "+c.want, "no offset was committed")
			f.wantOffsets("g", "map[]")
		})
	}
}

func TestConsumeMaxMessages(t *testing.T) {
	f := newFake(t, 1)
	f.send(0, ints(0, 10)...)
	for i, want := range []string{"0 1 2 3", "4 5 6 7", "8 9", ""} {
		code, ms, log := f.consume(`,"maxMessages":4`)
		var got []string
		for _, m := range ms {
			got = append(got, fmt.Sprint(m.Value))
		}
		if code != 0 || strings.Join(got, " ") != want {
			t.Errorf("run %d: exit %d, %v, want %s: %s", i, code, got, want, log)
		}
	}
	f.wantOffsets("g", "map[0:10]")
}

func TestConsumeStartFromLatest(t *testing.T) {
	f := newFake(t, 2)
	f.send(0, "1", "2")
	if code, ms, log := f.consume(`,"startFrom":"latest"`); code != 0 || len(ms) != 0 {
		t.Fatalf("exit %d, %d rows: %s", code, len(ms), log)
	}
	// The place is kept, or nothing would ever be read.
	f.wantOffsets("g", "map[0:2 1:0]")
	f.send(0, "3")
	f.send(1, "4")
	if code, ms, log := f.consume(`,"startFrom":"latest"`); code != 0 || len(ms) != 2 {
		t.Errorf("exit %d, %d rows, want 2: %s", code, len(ms), log)
	}
}

func TestConsumeNoCommitWhenStoppedOrTheOutputFails(t *testing.T) {
	f := newFake(t, 1)
	f.send(0, ints(0, 50000)...)
	cfg := f.config(modeConsume, `,"group":"g"`)

	// Stopped while the output does not take the rows.
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	pr, pw := io.Pipe()
	defer pr.Close()
	var errb rilltest.Buffer
	done := make(chan int)
	go func() { done <- start(ctx, t, cfg, "", strings.NewReader(""), pw, &errb) }()
	_, err := io.ReadFull(pr, make([]byte, 1000))
	must(t, err)
	stop()
	select {
	case code := <-done:
		if code != 0 || errb.String() != "" {
			t.Errorf("stopped: exit %d, %s", code, errb.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("it does not stop")
	}
	f.wantOffsets("g", "map[]")

	pr, pw = io.Pipe()
	pr.Close()
	if code := start(context.Background(), t, cfg, "", strings.NewReader(""), pw, &errb); code != 1 || !strings.Contains(errb.String(), "writing: ") {
		t.Errorf("a closed output: exit %d, %s", code, errb.String())
	}
	f.wantOffsets("g", "map[]")

	// timeoutMs ends a blocked output too, and fails.
	pr, pw = io.Pipe()
	defer pr.Close()
	cfg = f.config(modeConsume, `,"group":"g","timeoutMs":700`)
	errb = rilltest.Buffer{}
	if code := start(context.Background(), t, cfg, "", strings.NewReader(""), pw, &errb); code != 1 || !strings.Contains(errb.String(), "more than 700 ms (timeoutMs): no offset was committed") {
		t.Errorf("timeoutMs: exit %d, %s", code, errb.String())
	}
	f.wantOffsets("g", "map[]")
}

func TestConsumeCommitFails(t *testing.T) {
	f := newFake(t, 1)
	f.send(0, "1")
	f.c.ControlKey(int16(kmsg.OffsetCommit), func(req kmsg.Request) (kmsg.Response, error, bool) {
		f.c.KeepControl()
		r := req.(*kmsg.OffsetCommitRequest)
		resp := r.ResponseKind().(*kmsg.OffsetCommitResponse)
		for _, t := range r.Topics {
			rt := kmsg.NewOffsetCommitResponseTopic()
			rt.Topic, rt.TopicID = t.Topic, t.TopicID
			for _, p := range t.Partitions {
				rp := kmsg.NewOffsetCommitResponseTopicPartition()
				rp.Partition, rp.ErrorCode = p.Partition, kerr.GroupAuthorizationFailed.Code
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp, nil, true
	})
	do(t, f.config(modeConsume, `,"group":"g"`), "").fails(t, "committing the offsets, after all rows were written: GROUP_AUTHORIZATION_FAILED", "ACL Read on the group")
}

// An attempt whose output was thrown away after its commit is repeated.
func TestConsumeAgainInOneWork(t *testing.T) {
	f := newFake(t, 2)
	f.send(0, "1", "2")
	f.consume("")
	f.send(0, "3", "4")
	f.send(1, "5")
	t.Setenv(envWorkID, "run-1_read")
	_, first, _ := f.consume("")
	f.send(0, "6") // not the first attempt's
	code, second, log := f.consume("")
	if code != 0 || len(first) != 3 || fmt.Sprint(first) != fmt.Sprint(second) || !strings.Contains(log, "reading them again") {
		t.Errorf("exit %d, first %v, again %v: %s", code, first, second, log)
	}
	f.wantOffsets("g", "map[0:4 1:1]")
	t.Setenv(envWorkID, "run-2_read")
	if _, ms, log := f.consume(""); len(ms) != 1 || ms[0].Offset != 4 {
		t.Errorf("the next run: %v, %s", ms, log)
	}
}

func TestConsumeBusyGroup(t *testing.T) {
	f := newFake(t, 1)
	f.send(0, "1")
	member := f.client(kgo.ConsumerGroup("g"), kgo.ConsumeTopics("events"), kgo.DisableAutoCommit())
	if fs := member.PollFetches(context.Background()); fs.Err() != nil {
		t.Fatal(fs.Err())
	}
	r := do(t, f.config(modeConsume, `,"group":"g"`), "")
	r.fails(t, `the group "g" has 1 members`)
	if r.out != "" {
		t.Errorf("rows %s", r.out)
	}
}

// An aborted transaction's messages are not read, and the end is reached
// although no message is there; an open one is for a later run.
func TestConsumeTransactions(t *testing.T) {
	f := newFake(t, 1)
	f.send(0, "1")
	tx := f.client(kgo.TransactionalID("tx"))
	send := func(v string, end kgo.TransactionEndTry) {
		t.Helper()
		must(t, tx.BeginTransaction())
		must(t, tx.ProduceSync(context.Background(), &kgo.Record{Topic: "events", Value: []byte(v)}).FirstErr())
		must(t, tx.EndTransaction(context.Background(), end))
	}
	send("2", kgo.TryCommit)
	send("3", kgo.TryAbort)
	must(t, tx.BeginTransaction())
	must(t, tx.ProduceSync(context.Background(), &kgo.Record{Topic: "events", Value: []byte("4")}).FirstErr())
	code, ms, log := f.consume("")
	if code != 0 || len(ms) != 2 || fmt.Sprint(ms[0].Value, ms[1].Value) != "1 2" {
		t.Fatalf("exit %d, %v: %s", code, ms, log)
	}
	f.wantOffsets("g", "map[0:5]")
	must(t, tx.EndTransaction(context.Background(), kgo.TryCommit))
	if _, ms, log := f.consume(""); len(ms) != 1 || fmt.Sprint(ms[0].Value) != "4" {
		t.Errorf("after the commit: %v, %s", ms, log)
	}
}

func TestConsumeOffsetsOutsideTheTopic(t *testing.T) {
	f := newFake(t, 1)
	f.send(0, ints(0, 6)...)
	adm := kadm.NewClient(f.client())
	set := func(at int64) {
		t.Helper()
		os := kadm.Offsets{}
		os.AddOffset("events", 0, at, -1)
		must(t, adm.CommitAllOffsets(context.Background(), "g", os))
	}
	set(100)
	if code, ms, log := f.consume(""); code != 0 || len(ms) != 6 || !strings.Contains(log, "WARNING") {
		t.Errorf("after the end: exit %d, %d rows: %s", code, len(ms), log)
	}
	set(1)
	del := kadm.Offsets{}
	del.AddOffset("events", 0, 4, -1)
	_, err := adm.DeleteRecords(context.Background(), del)
	must(t, err)
	if code, ms, log := f.consume(""); code != 0 || len(ms) != 2 || !strings.Contains(log, "from offset 1 to 4 were deleted") {
		t.Errorf("deleted: exit %d, %d rows: %s", code, len(ms), log)
	}
}

// emptyFetches makes the cluster answer every fetch without messages.
func emptyFetches(f *fake, end int64) {
	f.c.ControlKey(int16(kmsg.Fetch), func(req kmsg.Request) (kmsg.Response, error, bool) {
		f.c.KeepControl()
		r := req.(*kmsg.FetchRequest)
		resp := r.ResponseKind().(*kmsg.FetchResponse)
		for _, t := range r.Topics {
			rt := kmsg.NewFetchResponseTopic()
			rt.Topic, rt.TopicID = t.Topic, t.TopicID
			for _, p := range t.Partitions {
				rp := kmsg.NewFetchResponseTopicPartition()
				rp.Partition, rp.HighWatermark, rp.LastStableOffset = p.Partition, end, end
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp, nil, true
	})
}

func TestConsumeNothingBelowTheEnd(t *testing.T) {
	f := newFake(t, 1)
	f.send(0, "1", "2")
	emptyFetches(f, 2)
	code, ms, log := f.consume("")
	if code != 0 || len(ms) != 0 || !strings.Contains(log, "no message from offset 0 on, though its end is 2") {
		t.Errorf("exit %d, %d rows: %s", code, len(ms), log)
	}
	f.wantOffsets("g", "map[0:0]") // not passed over
}

func TestConsumeMaxWaitAndStall(t *testing.T) {
	f := newFake(t, 1)
	f.send(0, "1", "2")
	emptyFetches(f, 0) // a replica that is behind
	begin := time.Now()
	code, ms, log := f.consume(`,"maxWaitMs":300`)
	if code != 0 || len(ms) != 0 || !strings.Contains(log, "until maxWaitMs was over") || time.Since(begin) > 2*time.Second {
		t.Errorf("maxWaitMs: exit %d, %d rows, %v: %s", code, len(ms), time.Since(begin), log)
	}
	do(t, f.config(modeConsume, `,"group":"h"`), "").fails(t, "no message of events could be read for 2s", "no offset was committed")
	f.wantOffsets("h", "map[]")
}

func TestConsumeFollowsTheLeader(t *testing.T) {
	f := newFake(t, 1)
	f.send(0, ints(0, 20000)...)
	var out, errb rilltest.Buffer
	w := &hook{Writer: &out, f: func() { must(t, f.c.MoveTopicPartition("events", 0, 1-f.c.LeaderFor("events", 0))) }}
	if code := start(context.Background(), t, f.config(modeConsume, `,"group":"g"`), "", strings.NewReader(""), w, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	if n := len(parse(t, out.String())); n != 20000 {
		t.Errorf("%d rows", n)
	}
}

func TestConsumeBrokersGone(t *testing.T) {
	f := newFake(t, 1)
	f.send(0, ints(0, 200000)...)
	var out, errb rilltest.Buffer
	w := &hook{Writer: &out, f: f.c.Close}
	begin := time.Now()
	code := start(context.Background(), t, f.config(modeConsume, `,"group":"g","connectTimeoutMs":1000`), "", strings.NewReader(""), w, &errb)
	if code != 1 || time.Since(begin) > 20*time.Second {
		t.Errorf("exit %d after %v: %s", code, time.Since(begin), errb.String())
	}
}

func TestNoTopic(t *testing.T) {
	f := newFake(t, 1)
	for _, cfg := range []string{f.config(modeConsume, `,"group":"g"`), f.config(modeProduce, "")} {
		do(t, strings.Replace(cfg, "events", "other", 1), "1\n").fails(t, "the topic other does not exist")
	}
}

func TestProduce(t *testing.T) {
	f := newFake(t, 1)
	r := do(t, f.config(modeProduce, `,"keyField":"id","valueField":"v","headers":{"source":"runnel","a":"é"}`),
		`{"id":"k1","v":"text"}`+"\n\n"+`{"id":7,"v":{"n": 12345678901234567890}}`+"\n"+`{"id":null,"v":null}`+"\n"+`{"id":[1, 2],"v":"last"}`)
	if r.code != 0 || r.out != "" || !strings.Contains(r.err, "sent 4 messages to events") {
		t.Fatalf("exit %d, %q, %s", r.code, r.out, r.err)
	}
	r = do(t, f.config(modeProduce, `,"acks":"leader"`), `{"id": 1}`+"\r\n"+"plain\n")
	if r.code != 0 {
		t.Fatal(r.err)
	}
	var got []string
	cl := f.client(kgo.ConsumeTopics("events"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	for len(got) < 6 {
		fs := cl.PollFetches(context.Background())
		must(t, fs.Err())
		fs.EachRecord(func(r *kgo.Record) {
			s := fmt.Sprintf("%s=%s nil:%v,%v", r.Key, r.Value, r.Key == nil, r.Value == nil)
			for _, h := range r.Headers {
				s += " " + h.Key + ":" + string(h.Value)
			}
			got = append(got, s)
		})
	}
	const hs = " a:é source:runnel"
	want := []string{"k1=text nil:false,false" + hs, `7={"n":12345678901234567890} nil:false,false` + hs, "= nil:true,true" + hs,
		"[1,2]=last nil:false,false" + hs, `={"id": 1} nil:true,false`, "=plain nil:true,false"}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("messages\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestProduceMany(t *testing.T) {
	f := newFake(t, 3)
	n := 3 * maxBufferedRecords
	r := do(t, f.config(modeProduce, ""), strings.Join(ints(0, n), "\n"))
	if r.code != 0 {
		t.Fatal(r.err)
	}
	code, ms, log := f.consume("")
	seen := map[any]bool{}
	for _, m := range ms {
		seen[m.Value] = true
	}
	if code != 0 || len(ms) != n || len(seen) != n {
		t.Errorf("exit %d, %d rows, %d different, want %d: %s", code, len(ms), len(seen), n, log)
	}
}

func TestProduceBadRows(t *testing.T) {
	f := newFake(t, 1)
	for _, c := range []struct{ more, in, want string }{
		{`,"keyField":"id"`, payload, "line 2: the row is not a JSON object"},
		{`,"keyField":"id"`, `null`, "line 2: the row is not a JSON object"},
		{`,"keyField":"id"`, `{"Id":"` + payload + `"}`, `line 2: the row has no field "id" (keyField)`},
		{`,"valueField":"v"`, `{"id":"` + payload + `"}`, `line 2: the row has no field "v" (valueField)`},
		{"", payload + strings.Repeat("x", 2_000_000), "line 2: the message was not taken: MESSAGE_TOO_LARGE"},
	} {
		do(t, f.config(modeProduce, c.more), `{"id":1,"v":1}`+"\n"+c.in+"\n").fails(t, c.want, "messages were acknowledged before")
	}
}

func TestProduceNotAcknowledged(t *testing.T) {
	t.Run("refused", func(t *testing.T) {
		f := newFake(t, 1)
		f.c.ControlKey(int16(kmsg.Produce), produceError(f, kerr.TopicAuthorizationFailed))
		do(t, f.config(modeProduce, ""), payload+"\n").fails(t, "line 1: the message was not taken: TOPIC_AUTHORIZATION_FAILED", "; 0 messages were acknowledged")
	})
	t.Run("for ever", func(t *testing.T) {
		f := newFake(t, 1)
		f.c.ControlKey(int16(kmsg.Produce), produceError(f, kerr.NotEnoughReplicas))
		do(t, f.config(modeProduce, ""), payload+"\n").fails(t, "acknowledged no message for 2s")
	})
}

func produceError(f *fake, ke *kerr.Error) func(kmsg.Request) (kmsg.Response, error, bool) {
	return func(req kmsg.Request) (kmsg.Response, error, bool) {
		f.c.KeepControl()
		r := req.(*kmsg.ProduceRequest)
		resp := r.ResponseKind().(*kmsg.ProduceResponse)
		for _, t := range r.Topics {
			rt := kmsg.NewProduceResponseTopic()
			rt.Topic, rt.TopicID = t.Topic, t.TopicID
			for _, p := range t.Partitions {
				rp := kmsg.NewProduceResponseTopicPartition()
				rp.Partition, rp.ErrorCode, rp.ErrorMessage = p.Partition, ke.Code, kmsg.StringPtr(payload)
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp, nil, true
	}
}

// A stop and timeoutMs end a node whose input pauses.
func TestProduceWaitingForInput(t *testing.T) {
	f := newFake(t, 1)
	pr, pw := io.Pipe()
	defer pw.Close()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() {
		_, _ = io.WriteString(pw, "1\n")
		_, _ = io.WriteString(pw, "2\n")
		time.Sleep(300 * time.Millisecond)
		stop()
	}()
	var out, errb rilltest.Buffer
	if code := start(ctx, t, f.config(modeProduce, ""), "", pr, &out, &errb); code != 0 || !strings.Contains(errb.String(), "stopped: 2 messages were acknowledged") {
		t.Errorf("stopped: exit %d, %s", code, errb.String())
	}
	pr2, pw2 := io.Pipe()
	defer pw2.Close()
	errb = rilltest.Buffer{}
	// Longer than the stall: an input that pauses is no fault.
	if code := start(context.Background(), t, f.config(modeProduce, `,"timeoutMs":2500`), "", pr2, &out, &errb); code != 1 || !strings.Contains(errb.String(), "more than 2500 ms (timeoutMs); 0 messages") {
		t.Errorf("timeoutMs: exit %d, %s", code, errb.String())
	}
}

func TestUnreachable(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	closed := l.Addr().String()
	l.Close()
	silent := rilltest.Silent(t)
	for _, c := range []struct{ name, brokers, want string }{
		{"refused", `["` + closed + `"]`, "connecting to " + closed},
		{"silent", `["` + silent + `","` + silent + `"]`, "answered within 1s (connectTimeoutMs)"},
	} {
		for _, mode := range []string{`"mode":"consume","group":"g"`, `"mode":"produce"`} {
			begin := time.Now()
			do(t, `{`+mode+`,"brokers":`+c.brokers+`,"topic":"events","connectTimeoutMs":1000}`, "1\n").fails(t, c.want)
			if d := time.Since(begin); d > 3*time.Second {
				t.Errorf("%s: it took %v", c.name, d)
			}
		}
	}
	// One broker that does not answer leaves time for the next.
	f := newFake(t, 1)
	cfg := strings.Replace(f.config(modeProduce, `,"connectTimeoutMs":4000`), `"brokers":[`, `"brokers":["`+closed+`",`, 1)
	if r := do(t, cfg, "1\n"); r.code != 0 {
		t.Errorf("a second broker: %s", r.err)
	}
}

// creds writes the static credential "box".
func creds(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	must(t, os.Mkdir(filepath.Join(dir, "box"), 0o700))
	for k, v := range files {
		must(t, os.WriteFile(filepath.Join(dir, "box", k), []byte(v), 0o600))
	}
	return dir
}

func TestSASL(t *testing.T) {
	const user, pass = "Us3rN4me", "P4ssw0rd<&>"
	for mech, name := range map[string]string{saslPlain: "PLAIN", saslScram256: "SCRAM-SHA-256", saslScram512: "SCRAM-SHA-512"} {
		t.Run(mech, func(t *testing.T) {
			f := newFake(t, 1, kfake.EnableSASL(), kfake.Superuser(name, user, pass))
			with := `,"credential":"box","sasl":"` + mech + `"`
			good := creds(t, map[string]string{"username": user + "\n", "password": pass + "\n", "brokers": strings.Join(f.c.ListenAddrs(), ","), "allowPlaintext": "true"})
			doWith(t, f.config(modeProduce, with), good, "1\n").fails(t, "without tls", "allowPlaintextSasl")
			with += `,"allowPlaintextSasl":true`
			if r := doWith(t, f.config(modeProduce, with), good, "1\n"); r.code != 0 {
				t.Fatal(r.err)
			}
			if r := doWith(t, f.config(modeConsume, with+`,"group":"g"`), good, ""); r.code != 0 || len(parse(t, r.out)) != 1 {
				t.Errorf("exit %d, %s%s", r.code, r.out, r.err)
			}
			r := doWith(t, f.config(modeProduce, with), creds(t, map[string]string{"username": user, "password": "Wr0ngWord", "brokers": "*", "allowPlaintext": "true"}), "1\n")
			r.fails(t, "connecting to")
			if strings.Contains(r.err, user) || strings.Contains(r.err, "Wr0ngWord") {
				t.Errorf("the log has the login: %s", r.err)
			}
			doWith(t, f.config(modeProduce, with), creds(t, map[string]string{"username": user}), "").fails(t, "has no key password")
			do(t, f.config(modeProduce, ""), "").fails(t, "connecting to")
		})
	}
}

type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  string
}

func newAuthority(t *testing.T) *authority {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	must(t, err)
	cert, err := x509.ParseCertificate(der)
	must(t, err)
	return &authority{cert, key, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))}
}

// leaf is a certificate for ip, and its key, in PEM.
func (a *authority) leaf(t *testing.T, ip string) (cert, key string) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "leaf"}, IPAddresses: []net.IP{net.ParseIP(ip)},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.cert, &k.PublicKey, a.key)
	must(t, err)
	kder, err := x509.MarshalPKCS8PrivateKey(k)
	must(t, err)
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kder}))
}

func TestTLS(t *testing.T) {
	a := newAuthority(t)
	serve := func(ip string, clients bool) *fake {
		cert, key := a.leaf(t, ip)
		pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
		must(t, err)
		tc := &tls.Config{Certificates: []tls.Certificate{pair}}
		if clients {
			tc.ClientAuth, tc.ClientCAs = tls.RequireAndVerifyClientCert, x509.NewCertPool()
			tc.ClientCAs.AddCert(a.cert)
		}
		return newFake(t, 1, kfake.TLS(tc))
	}
	ca := creds(t, map[string]string{"ca": a.pem})
	const with = `,"tls":true,"credential":"box"`

	f := serve("127.0.0.1", false)
	if r := doWith(t, f.config(modeProduce, with), ca, "1\n"); r.code != 0 {
		t.Error(r.err)
	}
	do(t, f.config(modeProduce, `,"tls":true`), "1\n").fails(t, "certificate is not trusted")
	doWith(t, serve("127.0.0.9", false).config(modeProduce, with), ca, "1\n").fails(t, "certificate is not for its address")
	do(t, f.config(modeProduce, ""), "1\n").fails(t, "connecting to")
	do(t, newFake(t, 1).config(modeProduce, `,"tls":true,"connectTimeoutMs":2000`), "1\n").fails(t)

	f = serve("127.0.0.1", true)
	cert, key := a.leaf(t, "127.0.0.1")
	if r := doWith(t, f.config(modeProduce, with), creds(t, map[string]string{"ca": a.pem, "clientCert": cert, "clientKey": key, "brokers": strings.Join(f.c.ListenAddrs(), ",")}), "1\n"); r.code != 0 {
		t.Error(r.err)
	}
	doWith(t, f.config(modeProduce, with), ca, "1\n").fails(t, "connecting to")

	other, _ := a.leaf(t, "127.0.0.1")
	for want, files := range map[string]map[string]string{
		"only one of the keys clientCert and clientKey": {"clientCert": cert},
		"are not a certificate and its":                 {"clientCert": other, "clientKey": key},
		"box/ca is not one or more certificates":        {"ca": "nonsense"},
		"none of the keys ca":                           {"username": "u"},
	} {
		r := doWith(t, f.config(modeProduce, with), creds(t, files), "")
		r.fails(t, want)
		if strings.Contains(r.err, strings.Split(key, "\n")[1]) {
			t.Error("the log has the private key")
		}
	}
}

func TestConfigRefused(t *testing.T) {
	const base = `"brokers":["h:9092"],"topic":"t"`
	for cfg, want := range map[string]string{
		`{` + base + `}`: "mode is required", `{"mode":"copy",` + base + `}`: "is not consume or produce",
		`{"mode":"produce","topic":"t"}`:                                               "brokers is required",
		`{"mode":"produce","brokers":["kafka://u:` + payload + `@h:1"]}`:               "brokers[0] is not host:port",
		`{"mode":"produce","brokers":["h"],"topic":"t"}`:                               "brokers[0] is not host:port",
		`{"mode":"produce","brokers":["h:9092"]}`:                                      "topic is required",
		`{"mode":"produce","brokers":["h:9092"],"topic":"a b"}`:                        "is not a topic's name",
		`{"mode":"consume",` + base + `}`:                                              "group is required",
		`{"mode":"produce","group":"g",` + base + `}`:                                  "group is not for mode produce",
		`{"mode":"consume","group":"g","acks":"leader",` + base + `}`:                  "acks is not for mode consume",
		`{"mode":"consume","group":"g","maxMessages":-1,` + base + `}`:                 "maxMessages is -1",
		`{"mode":"produce","acks":"none",` + base + `}`:                                "acks \"none\" is not one of",
		`{"mode":"produce","sasl":"plain","tls":true,` + base + `}`:                    "credential is required",
		`{"mode":"produce","credential":"box",` + base + `}`:                           "would not be used",
		`{"mode":"produce","credential":"../x","tls":true,` + base + `}`:               "is not a credential name",
		`{"mode":"produce","insecureSkipVerify":true,` + base + `}`:                    "unknown field",
		`{"mode":"produce","sasl":"plain","tls":true,"credential":"box",` + base + `}`: "has no key username",
	} {
		do(t, cfg, "").fails(t, want)
	}
	// What a form writes for the other mode, at its default, is no fault.
	c := config{Mode: modeProduce, Brokers: []string{"[::1]:9092"}, Topic: "t", StartFrom: fromEarliest, ValueFormat: formatJSON, KeyFormat: formatText}
	must(t, c.check())
}

// A stop does not wait for a broker that is silent.
func TestStopWhileConnecting(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	time.AfterFunc(200*time.Millisecond, stop)
	var out, errb rilltest.Buffer
	begin := time.Now()
	code := start(ctx, t, `{"mode":"produce","brokers":["`+rilltest.Silent(t)+`"],"topic":"events"}`, "", strings.NewReader("1\n"), &out, &errb)
	if d := time.Since(begin); code != 0 || errb.String() != "" || d > 3*time.Second {
		t.Errorf("exit %d after %v: %s", code, d, errb.String())
	}
}

// The environment, which the author of a Pipeline sets, cannot name an
// authority to trust. (macOS does not read these variables, so the test looks
// at them and not at a connection.)
func TestEnvironmentCannotChooseAuthorities(t *testing.T) {
	t.Setenv("SSL_CERT_FILE", "/x")
	t.Setenv("SSL_CERT_DIR", "/x")
	do(t, `{}`, "")
	for _, name := range []string{"SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if v, ok := os.LookupEnv(name); ok {
			t.Errorf("%s is still %q", name, v)
		}
	}
}
