package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/rilltest"
)

// addRecord adds a message as a batch has it. claimed is the number of
// headers it says it has.
func addRecord(b []byte, delta int, value, headers []byte, claimed int) []byte {
	r := kbin.AppendVarint([]byte{0, 0}, int32(delta)) // attributes, time
	r = kbin.AppendVarintBytes(r, nil)
	r = kbin.AppendVarintBytes(r, value)
	r = kbin.AppendVarint(r, int32(claimed))
	b = kbin.AppendVarint(b, int32(len(r)+len(headers)))
	return append(append(b, r...), headers...)
}

// dense is n messages with so many headers each, of the fewest bytes.
func dense(n, headers int) []byte {
	var b []byte
	h := bytes.Repeat([]byte{0, 1}, headers) // no key, no value
	for i := range n {
		b = addRecord(b, i, nil, h, headers)
	}
	return b
}

// rawBatch is a batch at offset 0 that says it has count messages.
func rawBatch(t *testing.T, codec kgo.CompressionCodecType, count int, records []byte) []byte {
	t.Helper()
	now := time.Now().UnixMilli()
	records = pack(t, codec, records)
	b := (&kmsg.RecordBatch{Length: int32(headerSize - 12 + len(records)), PartitionLeaderEpoch: -1, Magic: 2,
		Attributes: int16(codec), LastOffsetDelta: int32(count - 1), FirstTimestamp: now, MaxTimestamp: now,
		ProducerID: -1, ProducerEpoch: -1, FirstSequence: -1, NumRecords: int32(count), Records: records}).AppendTo(nil)
	binary.BigEndian.PutUint32(b[17:], crc32.Checksum(b[21:], crc32.MakeTable(crc32.Castagnoli)))
	return b
}

// produceRaw has the cluster store a batch as it is.
func (f *fake) produceRaw(raw []byte) {
	f.t.Helper()
	req := kmsg.NewPtrProduceRequest()
	req.Acks, req.TimeoutMillis = -1, 10000
	rt, rp := kmsg.NewProduceRequestTopic(), kmsg.NewProduceRequestTopicPartition()
	rt.Topic, rt.TopicID, rp.Records = "events", f.c.TopicInfo("events").TopicID, raw
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	cl := f.client(kgo.BrokerMaxWriteBytes(200 << 20))
	resp, err := cl.Broker(int(f.c.LeaderFor("events", 0))).Request(context.Background(), req)
	must(f.t, err)
	must(f.t, kerr.ErrorForCode(resp.(*kmsg.ProduceResponse).Topics[0].Partitions[0].ErrorCode))
}

// fetches answers every fetch with raw, in a topic that ends at end.
func fetches(f *fake, end int64, raw []byte) {
	f.c.ControlKey(int16(kmsg.Fetch), func(req kmsg.Request) (kmsg.Response, error, bool) {
		f.c.KeepControl()
		r := req.(*kmsg.FetchRequest)
		resp := r.ResponseKind().(*kmsg.FetchResponse)
		rt, rp := kmsg.NewFetchResponseTopic(), kmsg.NewFetchResponseTopicPartition()
		rt.Topic, rt.TopicID = r.Topics[0].Topic, r.Topics[0].TopicID
		rp.HighWatermark, rp.LastStableOffset, rp.RecordBatches = end, end, raw
		rt.Partitions = append(rt.Partitions, rp)
		resp.Topics = append(resp.Topics, rt)
		return resp, nil, true
	})
}

const refusedDense = "topic events, partition 0: the batch of messages at offset 0 cannot be read: it holds more than 250000 messages and headers"

// Many messages and headers of a few bytes are refused before the client
// makes room for them, compressed or not.
func TestConsumeDenseBatch(t *testing.T) {
	huge := maxUnpacked - 100
	for name, c := range map[string]struct {
		count   int
		records []byte
	}{
		"messages":              {maxInBatch + 1, dense(maxInBatch+1, 0)},
		"headers":               {1, dense(1, maxInBatch)},
		"both":                  {maxInBatch/4 + 1, dense(maxInBatch/4+1, 3)},
		"claimed headers":       {1, addRecord(nil, 0, nil, make([]byte, huge), huge)},
		"claimed messages":      {1 << 30, dense(1, 0)},
		"a full batch of these": {1 << 20, dense(1<<20, 25)},
	} {
		for _, codec := range []kgo.CompressionCodecType{kgo.CodecNone, kgo.CodecZstd} {
			t.Run(fmt.Sprintf("%s, codec %d", name, codec), func(t *testing.T) {
				f := newFake(t, 1)
				f.send(0, "1")
				fetches(f, 1, rawBatch(t, codec, c.count, c.records))
				used := heapGrowth(func() {
					do(t, f.config(modeConsume, `,"group":"g"`), "").fails(t, refusedDense, "no offset was committed")
				})
				t.Logf("%d MiB of records: the heap grew by %d MiB", len(c.records)>>20, used>>20)
				if used > 300<<20 {
					t.Errorf("the heap grew by %d MiB", used>>20)
				}
				f.wantOffsets("g", "map[]")
			})
		}
	}
}

// What a batch at the bounds costs, from the fetch to the last row.
func TestConsumeDenseBatchThatFits(t *testing.T) {
	// distinct headers, whose values are not text: the rows cost the most.
	var odd []byte
	for i := range maxInBatch - 1 {
		odd = kbin.AppendVarintString(odd, strconv.Itoa(i))
		odd = kbin.AppendVarintBytes(odd, []byte{0xff})
	}
	half := maxInBatch / 2
	filled := func(n, headers int) []byte { // up to 64 MiB in all
		var b []byte
		h := bytes.Repeat([]byte{0, 1}, headers)
		v := bytes.Repeat([]byte("7"), maxUnpacked/n-20-len(h))
		for i := range n {
			b = addRecord(b, i, v, h, headers)
		}
		return b
	}
	for name, c := range map[string]struct {
		count   int
		records []byte
	}{
		"messages":              {maxInBatch, dense(maxInBatch, 0)},
		"messages, 64 MiB":      {maxInBatch, filled(maxInBatch, 0)},
		"a header each":         {half, dense(half, 1)},
		"a header each, 64 MiB": {half, filled(half, 1)},
		"headers of one":        {1, dense(1, maxInBatch-1)},
		"odd headers of one":    {1, addRecord(nil, 0, nil, odd, maxInBatch-1)},
	} {
		for _, codec := range []kgo.CompressionCodecType{kgo.CodecNone, kgo.CodecGzip} {
			t.Run(fmt.Sprintf("%s, codec %d", name, codec), func(t *testing.T) {
				f := newFake(t, 1, kfake.BrokerConfigs(map[string]string{"message.max.bytes": "100000000"}))
				f.produceRaw(rawBatch(t, codec, c.count, c.records))
				var lines lineCount
				used := heapGrowth(func() {
					var errb rilltest.Buffer
					if code := start(context.Background(), t, f.config(modeConsume, `,"group":"g"`), "", strings.NewReader(""), &lines, &errb); code != 0 {
						t.Error(errb.String())
					}
				})
				t.Logf("%d MiB of records: the heap grew by %d MiB", len(c.records)>>20, used>>20)
				if int(lines) != c.count {
					t.Errorf("%d rows, want %d", lines, c.count)
				}
				// About 350 MiB, and 460 with -race. The cluster is in it.
				if used > 600<<20 {
					t.Errorf("the heap grew by %d MiB", used>>20)
				}
			})
		}
	}
}

type lineCount int

func (n *lineCount) Write(p []byte) (int, error) {
	*n += lineCount(bytes.Count(p, []byte("\n")))
	return len(p), nil
}

// oldMessage is a message as before Kafka 0.11, with magic 0 or 1. A set of
// them, compressed, is the value of another.
func oldMessage(magic int8, codec kgo.CompressionCodecType, offset int64, value []byte) []byte {
	var b []byte
	if magic == 0 {
		b = (&kmsg.MessageV0{Offset: offset, Attributes: int8(codec), Value: value}).AppendTo(nil)
	} else {
		b = (&kmsg.MessageV1{Offset: offset, Magic: 1, Attributes: int8(codec), Timestamp: 1, Value: value}).AppendTo(nil)
	}
	binary.BigEndian.PutUint32(b[8:], uint32(len(b)-12))
	binary.BigEndian.PutUint32(b[12:], crc32.ChecksumIEEE(b[16:]))
	return b
}

func TestConsumeOldFormats(t *testing.T) {
	for magic := range int8(2) {
		for _, codec := range []kgo.CompressionCodecType{kgo.CodecNone, kgo.CodecGzip, kgo.CodecSnappy, kgo.CodecLz4} {
			t.Run(fmt.Sprintf("magic %d, codec %d", magic, codec), func(t *testing.T) {
				f := newFake(t, 1)
				f.send(0, "1", "2", "3")
				var set []byte
				for i := range 3 {
					set = append(set, oldMessage(magic, 0, int64(i), []byte(strconv.Itoa(i+7)))...)
				}
				if codec != kgo.CodecNone {
					set = oldMessage(magic, codec, 2, pack(t, codec, set))
				}
				fetches(f, 3, set)
				code, ms, log := f.consume(`,"group":"g"`)
				if code != 0 || len(ms) != 3 || fmt.Sprint(ms[0].Value, ms[1].Value, ms[2].Value) != "7 8 9" {
					t.Errorf("exit %d, %v: %s", code, ms, log)
				}
				f.wantOffsets("g", "map[0:3]")
			})
		}
		t.Run(fmt.Sprintf("magic %d, too many", magic), func(t *testing.T) {
			f := newFake(t, 1)
			f.send(0, "1")
			one := oldMessage(magic, 0, 0, nil)
			full := bytes.Repeat(one, maxUnpacked/len(one))
			fetches(f, 1, oldMessage(magic, kgo.CodecGzip, 0, pack(t, kgo.CodecGzip, full)))
			used := heapGrowth(func() {
				do(t, f.config(modeConsume, `,"group":"g"`), "").fails(t, refusedDense, "no offset was committed")
			})
			t.Logf("%d messages: the heap grew by %d MiB", maxUnpacked/len(one), used>>20)
			if used > 300<<20 {
				t.Errorf("the heap grew by %d MiB", used>>20)
			}
			f.wantOffsets("g", "map[]")

			// The most that is let through.
			u, err := newUnpacker(maxUnpacked)
			must(t, err)
			for n, want := range map[int]error{maxInBatch: nil, maxInBatch + 1: errInBatch} {
				raw := oldMessage(magic, kgo.CodecGzip, int64(n), pack(t, kgo.CodecGzip, full[:n*len(one)]))
				must(t, u.begin(raw))
				used := heapGrowth(func() {
					rp := kmsg.NewFetchResponseTopicPartition()
					rp.RecordBatches = raw
					fp, _ := kgo.ProcessFetchPartition(kgo.ProcessFetchPartitionOpts{Topic: "events"}, &rp, u, nil)
					if !errors.Is(u.refused, want) || (fp.Err == nil) != (want == nil) {
						t.Errorf("%d messages: %v, %v", n, u.refused, fp.Err)
					}
				})
				t.Logf("%d messages: the heap grew by %d MiB", n, used>>20)
			}
		})
	}
}

// Every byte of these takes six in the row.
func TestConsumeLargeMessages(t *testing.T) {
	control := func(n int) []byte { return bytes.Repeat([]byte{1}, n) }
	header := func(n int) []byte {
		return kbin.AppendVarintBytes(kbin.AppendVarintString(nil, "h"), control(n))
	}
	const inOne = 3 // and all of them in one batch
	for name, one := range map[string]func(b []byte, i int) []byte{
		"value":  func(b []byte, i int) []byte { return addRecord(b, i, control(maxMessage), nil, 0) },
		"header": func(b []byte, i int) []byte { return addRecord(b, i, nil, header(maxMessage-1), 1) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t, 1)
			var b []byte
			for i := range inOne {
				b = one(b, i)
			}
			f.produceRaw(rawBatch(t, kgo.CodecGzip, inOne, b))
			var lines lineCount
			var errb rilltest.Buffer
			used := heapGrowth(func() {
				if code := start(context.Background(), t, f.config(modeConsume, `,"group":"g","valueFormat":"text"`), "", strings.NewReader(""), &lines, &errb); code != 0 {
					t.Error(errb.String())
				}
			})
			t.Logf("the heap grew by %d MiB", used>>20)
			if lines != inOne {
				t.Errorf("%d rows, want %d", lines, inOne)
			}
			if used > 400<<20 {
				t.Errorf("the heap grew by %d MiB", used>>20)
			}
		})
	}
	for name, last := range map[string][]byte{
		"value over":  addRecord(nil, 1, append([]byte(payload), control(maxMessage+1-len(payload))...), nil, 0),
		"header over": addRecord(nil, 1, []byte(payload), header(maxMessage-len(payload)), 1),
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t, 1)
			f.produceRaw(rawBatch(t, kgo.CodecGzip, 2, append(addRecord(nil, 0, []byte("1"), nil, 0), last...)))
			do(t, f.config(modeConsume, `,"group":"g","valueFormat":"text"`), "").fails(t,
				"topic events, partition 0, offset 1: the message has more than 16 MiB of key, value and headers", "no offset was committed")
			f.wantOffsets("g", "map[]")
		})
	}
}

// The rows written in pieces are those encoding/json makes.
func TestWriteRow(t *testing.T) {
	long := strings.Repeat("é€😀<&>\"\\\n\u2028\x01", pieceSize/8)
	for _, v := range []any{nil, "", "x", long, long[2:], "a" + long, json.RawMessage("{\"a\" : [1,\n 2.50, \"<\u2028>\"]}")} {
		for _, hs := range []map[string]any{{}, {"b": "1", "a": nil, long: "é", "c": []any{"1", nil, notText{"/w=="}}, "d": notText{"/w=="}}} {
			m := &message{Topic: "events", Partition: 3, Offset: 1 << 60, Timestamp: "2026-12-26T12:00:00Z", Key: v, Value: v, Headers: hs}
			want, err := rill.Marshal(m)
			must(t, err)
			var b bytes.Buffer
			w := bufio.NewWriter(&b)
			must(t, m.write(w))
			must(t, w.Flush())
			if got := strings.TrimSuffix(b.String(), "\n"); got != string(want) || b.Len() != len(want)+1 {
				t.Errorf("%.40q with %d headers: %d bytes differ from the %d wanted", v, len(hs), b.Len(), len(want))
			}
		}
	}
}
