package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"runnel.stream/runnel/rills/internal/rilltest"
)

// A cluster that has just started: every step meets errors that pass.
func TestFreshBroker(t *testing.T) {
	for _, c := range []struct {
		key kmsg.Key
		err *kerr.Error
	}{
		{kmsg.DescribeGroups, kerr.CoordinatorNotAvailable},
		{kmsg.OffsetFetch, kerr.CoordinatorNotAvailable},
		{kmsg.OffsetFetch, kerr.CoordinatorLoadInProgress},
		{kmsg.ListOffsets, kerr.LeaderNotAvailable},
		{kmsg.OffsetCommit, kerr.NotCoordinator},
		{kmsg.OffsetCommit, kerr.CoordinatorLoadInProgress},
		{kmsg.Metadata, kerr.LeaderNotAvailable},
		{kmsg.FindCoordinator, kerr.CoordinatorNotAvailable},
	} {
		t.Run(fmt.Sprintf("%v %s", c.key, c.err.Message), func(t *testing.T) {
			f := newFake(t, 1)
			f.send(0, "1")
			h := f.c.Fault(kfake.Fault{Keys: []kmsg.Key{c.key}, Err: c.err, Count: 3})
			defer h.Remove()
			if code, ms, log := f.consume(""); code != 0 || len(ms) != 1 {
				t.Errorf("exit %d, %d rows: %s", code, len(ms), log)
			}
		})
	}
	t.Run("for ever", func(t *testing.T) {
		f := newFake(t, 1)
		f.c.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetFetch}, Err: kerr.CoordinatorNotAvailable, Count: -1})
		begin := time.Now()
		do(t, f.config(modeConsume, `,"group":"g","connectTimeoutMs":1500`), "").fails(t, "reading the offsets", "connectTimeoutMs")
		if d := time.Since(begin); d > 4*time.Second {
			t.Errorf("it took %v", d)
		}
	})
}

func pack(t *testing.T, codec kgo.CompressionCodecType, b []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	var w io.WriteCloser
	switch codec {
	case kgo.CodecNone:
		return b
	case kgo.CodecSnappy:
		return s2.EncodeSnappy(nil, b)
	case kgo.CodecGzip:
		w = gzip.NewWriter(&out)
	case kgo.CodecLz4:
		w = lz4.NewWriter(&out)
	case kgo.CodecZstd:
		z, err := zstd.NewWriter(&out)
		must(t, err)
		w = z
	}
	_, err := w.Write(b)
	must(t, err)
	must(t, w.Close())
	return out.Bytes()
}

func TestUnpackLimits(t *testing.T) {
	const limit = 16 << 20 // zstd packs with windows of up to 8 MiB
	u, err := newUnpacker(limit)
	must(t, err)
	fits, over := bytes.Repeat([]byte("abcd"), limit/4), make([]byte, limit+1)
	for _, codec := range []kgo.CompressionCodecType{kgo.CodecGzip, kgo.CodecSnappy, kgo.CodecLz4, kgo.CodecZstd} {
		if out, err := u.Decompress(pack(t, codec, fits), codec); err != nil || !bytes.Equal(out, fits) {
			t.Errorf("codec %d: %d bytes, %v", codec, len(out), err)
		}
		if _, err := u.Decompress(pack(t, codec, over), codec); !errors.Is(err, errUnpacked) || u.refused != errUnpacked {
			t.Errorf("codec %d, a byte too many: %v", codec, err)
		}
		u.refused = nil
		if _, err := u.Decompress([]byte("no such format, at all"), codec); err == nil || u.refused != nil {
			t.Errorf("codec %d: nonsense: %v, %v", codec, err, u.refused)
		}
	}
	framed := func(blocks ...[]byte) []byte {
		out := append(bytes.Clone(xerial), 0, 0, 0, 1, 0, 0, 0, 1)
		for _, b := range blocks {
			b = s2.EncodeSnappy(nil, b)
			out = append(binary.BigEndian.AppendUint32(out, uint32(len(b))), b...)
		}
		return out
	}
	if out, err := u.Decompress(framed([]byte("ab"), []byte("cd")), kgo.CodecSnappy); err != nil || string(out) != "abcd" {
		t.Errorf("framed: %q, %v", out, err)
	}
	if _, err := u.Decompress(framed(fits, []byte("x")), kgo.CodecSnappy); !errors.Is(err, errUnpacked) {
		t.Errorf("framed, too large: %v", err)
	}
	if _, err := u.Decompress(append(framed([]byte("ab")), 9), kgo.CodecSnappy); !errors.Is(err, errXerial) {
		t.Errorf("framed, cut: %v", err)
	}
}

// bigSend sends each value as a batch of its own, packed with codec.
func (f *fake) bigSend(codec kgo.CompressionCodec, values ...[]byte) {
	f.t.Helper()
	cl := f.client(kgo.ProducerBatchCompression(codec), kgo.ProducerBatchMaxBytes(100<<20), kgo.BrokerMaxWriteBytes(200<<20), kgo.MaxBufferedBytes(200<<20))
	for _, v := range values {
		must(f.t, cl.ProduceSync(context.Background(), &kgo.Record{Topic: "events", Value: v}).FirstErr())
	}
}

func TestConsumeBatchTooLarge(t *testing.T) {
	big := []byte(payload + strings.Repeat("0", maxUnpacked))
	for name, codec := range map[string]kgo.CompressionCodec{"gzip": kgo.GzipCompression(), "snappy": kgo.SnappyCompression(), "lz4": kgo.Lz4Compression(), "zstd": kgo.ZstdCompression()} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t, 1, kfake.BrokerConfigs(map[string]string{"message.max.bytes": "100000000"}))
			f.send(0, "1", "2")
			f.bigSend(codec, big)
			do(t, f.config(modeConsume, `,"group":"g"`), "").fails(t, "topic events, partition 0: the batch of messages at offset 2 cannot be read: it unpacks to more than 64 MiB", "no offset was committed")
			f.wantOffsets("g", "map[]")
			// What comes before it can be read.
			if code, ms, log := f.consume(`,"maxMessages":2`); code != 0 || len(ms) != 2 {
				t.Errorf("exit %d, %d rows: %s", code, len(ms), log)
			}
		})
	}
}

// heapGrowth is how far the heap grows, garbage included, while do runs.
func heapGrowth(do func()) int64 {
	for range 2 { // the second frees what pools kept
		runtime.GC()
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	before := m.HeapAlloc
	ctx, stop := context.WithCancel(context.Background())
	peak := make(chan uint64)
	go func() {
		var top uint64
		for pause(ctx, time.Millisecond) {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			top = max(top, m.HeapAlloc)
		}
		peak <- top
	}()
	do()
	stop()
	return int64(<-peak) - int64(before)
}

// Batches that are each within the limit are not all unpacked at once.
func TestConsumeOneBatchAtATime(t *testing.T) {
	f := newFake(t, 1)
	v := []byte(`"` + strings.Repeat("0", maxMessage-2) + `"`)
	f.bigSend(kgo.ZstdCompression(), v, v, v, v, v, v, v, v, v, v, v, v)
	used := heapGrowth(func() {
		do(t, f.config(modeConsume, `,"group":"g","maxMessages":1`), "")
	})
	if used > 300<<20 {
		t.Errorf("the heap grew by %d MiB", used>>20)
	}
	f.wantOffsets("g", "map[0:1]")
}

// Batch by batch, what a producer sent after an aborted transaction is still
// read.
func TestConsumeAfterAbortedTransactions(t *testing.T) {
	f := newFake(t, 1)
	a, b := f.client(kgo.TransactionalID("a")), f.client(kgo.TransactionalID("b"))
	want := 0
	for i := range 60 {
		for j, cl := range []*kgo.Client{a, b} {
			must(t, cl.BeginTransaction())
			v := fmt.Sprintf(`"%d-%d"`, i, j)
			must(t, cl.ProduceSync(context.Background(), &kgo.Record{Topic: "events", Value: []byte(v)}, &kgo.Record{Topic: "events", Value: []byte(v)}).FirstErr())
		}
		for j, cl := range []*kgo.Client{a, b} {
			end := kgo.TryAbort
			if (i+j)%3 != 0 {
				end = kgo.TryCommit
				want += 2
			}
			must(t, cl.EndTransaction(context.Background(), end))
		}
	}
	code, ms, log := f.consume("")
	if code != 0 || len(ms) != want {
		t.Fatalf("exit %d, %d rows, want %d: %s", code, len(ms), want, log)
	}
	for _, m := range ms {
		var i, j int
		_, err := fmt.Sscanf(m.Value.(string), "%d-%d", &i, &j)
		must(t, err)
		if (i+j)%3 == 0 {
			t.Errorf("%v was aborted", m.Value)
		}
	}
}

func TestProduceSmallBatchLimit(t *testing.T) {
	rows := strings.Repeat(`{"text":"`+strings.Repeat("x", 300)+`"}`+"\n", 5000)
	limited := func(t *testing.T, more ...kfake.Opt) *fake {
		f := newFake(t, 1, more...)
		_, err := kadm.NewClient(f.client()).AlterTopicConfigs(context.Background(), []kadm.AlterConfig{{Op: kadm.SetConfig, Name: "max.message.bytes", Value: kadm.StringPtr("10000")}}, "events")
		must(t, err)
		return f
	}
	t.Run("read", func(t *testing.T) {
		f := limited(t)
		if r := do(t, f.config(modeProduce, ""), rows); r.code != 0 {
			t.Fatal(r.err)
		}
		if _, ms, log := f.consume(""); len(ms) != 5000 {
			t.Errorf("%d rows: %s", len(ms), log)
		}
		do(t, f.config(modeProduce, ""), "1\n"+strings.Repeat("y", 20000)).fails(t, "line 2: the message was not taken: MESSAGE_TOO_LARGE", "may have about 10000 bytes")
	})
	t.Run("not permitted", func(t *testing.T) {
		f := limited(t)
		f.c.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.DescribeConfigs}, Err: kerr.TopicAuthorizationFailed, Count: -1})
		if r := do(t, f.config(modeProduce, ""), "1\n"); r.code != 0 {
			t.Errorf("a small batch: %s", r.err)
		}
		// Not compressible, so that the batch stays large.
		var noise strings.Builder
		rnd := rand.New(rand.NewPCG(1, 2))
		for range 5000 {
			fmt.Fprintf(&noise, "%x%x%x%x\n", rnd.Uint64(), rnd.Uint64(), rnd.Uint64(), rnd.Uint64())
		}
		do(t, f.config(modeProduce, ""), noise.String()).fails(t, "MESSAGE_TOO_LARGE", "or the batch of messages it was sent in", "DescribeConfigs")
	})
}

func TestConsumeMaxMessagesIsFair(t *testing.T) {
	f := newFake(t, 3)
	f.send(0, ints(0, 1000)...)
	f.send(1, ints(0, 1000)...)
	f.send(2, "1", "2")
	last := map[int32]int64{}
	for run := range 3 {
		if code, ms, log := f.consume(`,"maxMessages":90`); code != 0 || len(ms) != 90 {
			t.Fatalf("run %d: exit %d, %d rows, want 90: %s", run, code, len(ms), log)
		}
		now := f.offsets("g")
		for p, end := range []int64{1000, 1000, 2} {
			if now[int32(p)] == last[int32(p)] && last[int32(p)] < end {
				t.Errorf("run %d: partition %d stays at %d", run, p, now[int32(p)])
			}
		}
		last = now
	}
	// Fewer messages than partitions: each comes first at times.
	for range 60 {
		if code, _, log := rows(t, f.config(modeConsume, `,"group":"h","maxMessages":1`)); code != 0 {
			t.Fatal(log)
		}
	}
	if got := f.offsets("h"); got[0] == 0 || got[1] == 0 || got[2] != 2 {
		t.Errorf("one message at a time: %v", got)
	}
}

func TestConsumeSilentLeaders(t *testing.T) {
	f := newFake(t, 2)
	f.send(0, "1")
	f.send(1, "2")
	must(t, f.c.MoveTopicPartition("events", 0, 0))
	must(t, f.c.MoveTopicPartition("events", 1, 1))
	f.c.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		f.c.KeepControl()
		f.c.SleepControl(func() { time.Sleep(8 * time.Second) })
		return nil, nil, false
	})
	begin := time.Now()
	do(t, f.config(modeConsume, `,"group":"g"`), "").fails(t, "no message of events could be read for 2s", "no answer in time")
	if d := time.Since(begin); d > 5*time.Second {
		t.Errorf("it took %v", d)
	}
}

// slowCommit makes the cluster answer a commit, which it takes, late.
func slowCommit(f *fake, d time.Duration, begun func()) {
	f.c.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
		begun()
		f.c.SleepControl(func() { time.Sleep(d) })
		return nil, nil, false
	})
}

func TestStopDuringTheCommit(t *testing.T) {
	f := newFake(t, 1)
	f.send(0, "1", "2")
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	slowCommit(f, 700*time.Millisecond, stop)
	var out, errb rilltest.Buffer
	code := start(ctx, t, f.config(modeConsume, `,"group":"g"`), "", strings.NewReader(""), &out, &errb)
	if code != 0 || !strings.Contains(errb.String(), "offsets committed") {
		t.Errorf("stopped: exit %d, %s", code, errb.String())
	}
	f.wantOffsets("g", "map[0:2]")

	f.send(0, "3")
	slowCommit(f, 1200*time.Millisecond, func() {})
	r := do(t, f.config(modeConsume, `,"group":"g","timeoutMs":600`), "")
	if r.code != 0 || !strings.Contains(r.err, "offsets committed") {
		t.Errorf("timeoutMs: exit %d, %s", r.code, r.err)
	}
	f.wantOffsets("g", "map[0:3]")
}

func TestCommitWithoutAnAnswer(t *testing.T) {
	f := newFake(t, 2)
	f.send(0, "1", "2")
	f.consume("")
	f.send(0, "3")
	f.send(1, "4")
	slowCommit(f, 4*time.Second, func() {})
	do(t, f.config(modeConsume, `,"group":"g","connectTimeoutMs":1000`), "").fails(t, "committing the offsets", "the offsets may have moved",
		`WARNING: it is not known whether the offsets of the group "g" were committed`, "(partition:offset) 0:2 1:0")
}

func TestConsumeNoteBeyondTheEnd(t *testing.T) {
	f := newFake(t, 1)
	f.send(0, "1", "2", "3")
	os := kadm.Offsets{}
	os.Add(kadm.Offset{Topic: "events", Partition: 0, At: 10, LeaderEpoch: -1, Metadata: `{"runnelWork":"run-1_read","from":1}`})
	must(t, kadm.NewClient(f.client()).CommitAllOffsets(context.Background(), "g", os))
	t.Setenv(envWorkID, "run-1_read")
	if code, ms, log := f.consume(""); code != 0 || len(ms) != 2 || !strings.Contains(log, "WARNING: partition 0: the topic now ends at 3") {
		t.Errorf("exit %d, %d rows: %s", code, len(ms), log)
	}
	f.wantOffsets("g", "map[0:3]")
}

func TestProduceInvalidText(t *testing.T) {
	f := newFake(t, 1)
	const good = `{"id":"\ud83d\ude00 \\ud800 \u00e9","v":{"a":"\ud800"}}` + "\n"
	for in, want := range map[string]string{
		"{\"id\":\"" + payload + "\xff\",\"v\":1}":        "line 2: the row is not valid UTF-8",
		`{"id":"` + payload + `\ud800","v":1}`:            `line 2: the field "id" (keyField) has a \u escape that is half a character`,
		`{"id":"\udc00` + payload + `","v":1}`:            `line 2: the field "id" (keyField)`,
		`{"id":"\ud800\ud800\udc00","v":1}`:               `line 2: the field "id" (keyField)`,
		`{"id":"a","v":"\\\ud800x` + payload + `\ude00"}`: `line 2: the field "v" (valueField)`,
	} {
		do(t, f.config(modeProduce, `,"keyField":"id","valueField":"v"`), good+in).fails(t, want)
	}
	if r := do(t, f.config(modeProduce, `,"keyField":"id"`), good); r.code != 0 {
		t.Error(r.err)
	}
}

func TestWrongPasswordIsClear(t *testing.T) {
	f := newFake(t, 1, kfake.EnableSASL(), kfake.Superuser("PLAIN", "Us3rN4me", "P4ssw0rd"))
	r := doWith(t, f.config(modeProduce, `,"credential":"box","sasl":"plain","allowPlaintextSasl":true`), creds(t, map[string]string{"username": "Us3rN4me", "password": "Wr0ngWord", "brokers": "*", "allowPlaintext": "true"}), "1\n")
	r.fails(t, "the broker closed the connection", "the username or password may be wrong", "tls is on for a port without TLS")
	if strings.Contains(r.err, "Us3rN4me") || strings.Contains(r.err, "Wr0ngWord") {
		t.Errorf("the log has the login: %s", r.err)
	}
}

func TestPinnedBrokers(t *testing.T) {
	f := newFake(t, 1, kfake.EnableSASL(), kfake.Superuser("PLAIN", "Us3rN4me", "P4ssw0rd"))
	addrs := f.c.ListenAddrs()
	with := func(brokers string) string {
		return creds(t, map[string]string{"username": "Us3rN4me", "password": "P4ssw0rd", "brokers": brokers, "allowPlaintext": "true"})
	}
	cfg := f.config(modeProduce, `,"credential":"box","sasl":"plain","allowPlaintextSasl":true`)
	for _, list := range []string{strings.Join(addrs, ","), strings.Join(addrs, "\r\n") + "\n", " other:1 , " + strings.Join(addrs, " ,\n") + ",\n"} {
		if r := doWith(t, cfg, with(list), "1\n"); r.code != 0 {
			t.Errorf("%q: %s", list, r.err)
		}
	}
	for _, star := range []string{"*", " *\n"} {
		if r := doWith(t, cfg, with(star), "1\n"); r.code != 0 || strings.Count(r.err, "WARNING") != 1 || !strings.Contains(r.err, "the key brokers of the credential box is *") {
			t.Errorf("%q: exit %d, %s", star, r.code, r.err)
		}
	}
	var asked atomic.Int64
	f.c.Control(func(kmsg.Request) (kmsg.Response, error, bool) {
		f.c.KeepControl()
		asked.Add(1)
		return nil, nil, false
	})
	for list, want := range map[string]string{
		addrs[0]:                "config: brokers[1] is not one of those the credential box is for",
		"other:9092":            "config: brokers[0] is not one of those",
		" \n":                   "box/brokers is empty",
		"http://x:1/" + payload: "box/brokers is not a list of host:port",
		addrs[0] + ",*":         "box/brokers is not a list of host:port",
	} {
		doWith(t, cfg, with(list), "1\n").fails(t, want)
	}
	r := doWith(t, cfg, creds(t, map[string]string{"username": "Us3rN4me", "password": "P4ssw0rd", "allowPlaintext": "true"}), "1\n")
	r.fails(t, "the credential box has a login but no key brokers", "Add the key to the credential", "or * for any broker")
	if strings.Contains(r.err, "Us3rN4me") || strings.Contains(r.err, "P4ssw0rd") {
		t.Errorf("the log has the login: %s", r.err)
	}
	if n := asked.Load(); n != 0 {
		t.Errorf("%d requests were sent", n)
	}
	c := config{Credential: "box", Brokers: []string{"Kafka.Example.com:09092"}}
	_, err := c.checkPins("kafka.example.COM:9092")
	must(t, err)
}

// The config alone cannot have the login sent in plain text: the credential
// must allow it too.
func TestPlaintextLoginNeedsTheCredential(t *testing.T) {
	const user, pass = "Us3rN4me", "P4ssw0rd"
	for mech, name := range map[string]string{saslPlain: "PLAIN", saslScram256: "SCRAM-SHA-256"} {
		f := newFake(t, 1, kfake.EnableSASL(), kfake.Superuser(name, user, pass))
		var asked atomic.Int64
		f.c.Control(func(kmsg.Request) (kmsg.Response, error, bool) {
			f.c.KeepControl()
			asked.Add(1)
			return nil, nil, false
		})
		cfg := f.config(modeProduce, `,"credential":"box","sasl":"`+mech+`","allowPlaintextSasl":true`)
		with := func(more map[string]string) string {
			files := map[string]string{"username": user, "password": pass, "brokers": strings.Join(f.c.ListenAddrs(), ",")}
			for k, v := range more {
				files[k] = v
			}
			return creds(t, files)
		}
		for _, more := range []map[string]string{nil, {"allowPlaintext": "yes"}, {"allowPlaintext": "false"}, {"allowPlaintext": ""}} {
			r := doWith(t, cfg, with(more), "1\n")
			r.fails(t, "the credential box does not allow that", "nothing was sent to any broker", "the key allowPlaintext with the text true")
			if strings.Contains(r.err, user) || strings.Contains(r.err, pass) {
				t.Errorf("%s, %v: the log has the login: %s", mech, more, r.err)
			}
			if n := asked.Load(); n != 0 {
				t.Fatalf("%s, %v: %d requests were sent", mech, more, n)
			}
		}
		for _, v := range []string{"true", "true\n"} {
			asked.Store(0)
			if r := doWith(t, cfg, with(map[string]string{"allowPlaintext": v}), "1\n"); r.code != 0 || asked.Load() == 0 {
				t.Errorf("%s, %q: exit %d, %d requests, %s", mech, v, r.code, asked.Load(), r.err)
			}
		}
	}
}
