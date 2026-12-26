package wire

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/history/rec"
)

func TestEveryMessageRoundTrips(t *testing.T) {
	msgs := []struct {
		typ Type
		msg any
	}{
		{THello, &Hello{
			Token:         "tok",
			InputReceived: 42,
			Sent:          map[string]uint64{"out": 7, "err": 0},
			Reconnect:     true,
		}},
		{THelloAck, &HelloAck{
			Mode:       "checkpoint",
			Epoch:      3,
			HasInput:   true,
			InputStart: 100,
			Outputs: []PortState{{
				Name: "out", ID: 1, Released: 10, Durable: 20,
				Segments: []SegmentRef{{Start: 0, Len: 10, CRC: 0xdeadbeef}},
			}},
			State:             json.RawMessage(`{"k":1}`),
			NextCheckpointSeq: 7,
		}},
		{TData, &Data{Port: 2, Offset: 1 << 40, Bytes: []byte("payload")}},
		{TWindow, &Window{Port: 1, Limit: 1<<63 + 5}},
		{TAck, &Ack{Port: 3, Durable: 99}},
		{TEOS, &EOS{Port: InputPort, Bytes: 12345}},
		{TError, &ErrorMsg{Kind: KindExit, Message: "boom", ExitCode: 2}},
		{TRedirect, &Redirect{Addr: "10.0.0.1:7000"}},
		{TPing, &Ping{}},
		{TCheckpoint, &Checkpoint{
			Seq: 4, In: 50, Out: map[string]uint64{"out": 30},
			State: json.RawMessage(`[1,2]`),
		}},
		{THelloAck, &HelloAck{Mode: "", Epoch: 1, HasInput: true,
			Outputs:  []PortState{{Name: "output", ID: 1}},
			Parallel: &ParallelAck{Process: "worker"}}},
		{TReady, &Ready{Seq: 3}},
		{TReady, &Ready{Seq: 5, Held: &Held{
			Start: 100, End: 200, Seq: 4, InputReceived: 150,
			Sent: map[string]uint64{"output": 77, "error": 0},
		}}},
		{TBatch, &Batch{Start: 1 << 33, End: 1<<33 + 4096, Seq: 9, InputFrom: 1<<33 - 10,
			Durable: map[string]uint64{"output": 12}}},
		{TBatch, &Batch{Start: 0, End: 1 << 20, Seq: 1}},
		{TInputDone, &InputDone{At: 4097}},
		{TCommit, &Commit{Seq: 9, Ports: map[string]uint64{"output": 500, "error": 0}}},
		{TCommitted, &Committed{Seq: 9, Won: true}},
		{TCommitted, &Committed{Seq: 10}},
		{TBatchFailed, &BatchFailed{Seq: 9, ExitCode: 3, Message: "boom"}},
		{TDrop, &Drop{Seq: 9}},
		{TFinish, &Finish{}},
		{THello, &Hello{Token: "t", Features: []string{"stats", "other"}}},
		{THelloAck, &HelloAck{Mode: "replay", Epoch: 1, Features: []string{"stats"}}},
		{TStats, &Stats{Replayed: 1 << 40, Metrics: []ExtMetric{
			{Name: "rows", Kind: "counter", Value: 300},
			{Name: "depth", Kind: "gauge", Value: -2.5},
		}}},
		{TStats, &Stats{Replayed: 7}},
		{TBatchFailedAck, &BatchFailedAck{Seq: 9}},
		{TBatchFailedAck, &BatchFailedAck{}},
	}
	for _, tc := range msgs {
		f, err := Encode(tc.msg)
		require.NoError(t, err, "%T", tc.msg)
		require.Equal(t, tc.typ, f.Type, "%T", tc.msg)
		got, err := Decode(f)
		require.NoError(t, err, "%T", tc.msg)
		require.Equal(t, tc.msg, got)
	}
}

func TestEncodeAcceptsValues(t *testing.T) {
	f, err := Encode(Ack{Port: 1, Durable: 2})
	require.NoError(t, err)
	got, err := Decode(f)
	require.NoError(t, err)
	require.Equal(t, &Ack{Port: 1, Durable: 2}, got)
}

func TestDataBinaryLayout(t *testing.T) {
	f, err := Encode(&Data{Port: 2, Offset: 258, Bytes: []byte("ab")})
	require.NoError(t, err)
	require.Equal(t, []byte{2, 0, 0, 0, 0, 0, 0, 1, 2, 'a', 'b'}, f.Payload)
}

func TestFixedBinaryLayout(t *testing.T) {
	f, err := Encode(&Window{Port: 1, Limit: 0x0102030405060708})
	require.NoError(t, err)
	require.Equal(t, []byte{1, 1, 2, 3, 4, 5, 6, 7, 8}, f.Payload)
}

func TestJSONFieldNames(t *testing.T) {
	f, err := Encode(&HelloAck{HasInput: true, InputStart: 5})
	require.NoError(t, err)
	var m map[string]any
	require.NoError(t, json.Unmarshal(f.Payload, &m))
	require.Contains(t, m, "hasInput")
	require.Contains(t, m, "inputStart")
	require.NotContains(t, m, "state")
	require.Contains(t, m, "nextCheckpointSeq")

	f, err = Encode(&Hello{InputReceived: 1})
	require.NoError(t, err)
	require.Contains(t, string(f.Payload), `"inputReceived":1`)

	f, err = Encode(&ErrorMsg{Kind: KindExit, ExitCode: 3})
	require.NoError(t, err)
	require.Contains(t, string(f.Payload), `"exitCode":3`)

	// The batch messages, in lowerCamel.
	for _, c := range []struct {
		msg  any
		keys []string
	}{
		{&Ready{Seq: 1, Held: &Held{Start: 1, End: 2, Seq: 3, InputReceived: 4, Sent: map[string]uint64{"o": 1}}},
			[]string{"seq", "held"}},
		{&Batch{Start: 1, End: 2, Seq: 3, InputFrom: 4, Durable: map[string]uint64{"o": 1}},
			[]string{"start", "end", "seq", "inputFrom", "durable"}},
		{&InputDone{At: 1}, []string{"at"}},
		{&Commit{Seq: 1, Ports: map[string]uint64{"o": 1}}, []string{"seq", "ports"}},
		{&Committed{Seq: 1, Won: true}, []string{"seq", "won"}},
		{&BatchFailed{Seq: 1, ExitCode: 2, Message: "m"}, []string{"seq", "exitCode", "message"}},
		{&Drop{Seq: 1}, []string{"seq"}},
	} {
		f, err := Encode(c.msg)
		require.NoError(t, err, "%T", c.msg)
		var m map[string]any
		require.NoError(t, json.Unmarshal(f.Payload, &m), "%T", c.msg)
		for _, k := range c.keys {
			require.Contains(t, m, k, "%T", c.msg)
		}
		require.Len(t, m, len(c.keys), "%T: %s", c.msg, f.Payload)
	}
	f, err = Encode(&Ready{Seq: 1, Held: &Held{Start: 1, End: 2, Seq: 3, InputReceived: 4, Sent: map[string]uint64{"o": 1}}})
	require.NoError(t, err)
	require.Contains(t, string(f.Payload), `"held":{"start":1,"end":2,"seq":3,"inputReceived":4,"sent":{"o":1}}`)
	f, err = Encode(&HelloAck{Parallel: &ParallelAck{Process: "batch"}})
	require.NoError(t, err)
	require.Contains(t, string(f.Payload), `"parallel":{"process":"batch"}`)

	// Optional parts are omitted when empty; a HELLO_ACK of a node that is
	// not parallel is unchanged.
	f, err = Encode(&Ready{Seq: 1})
	require.NoError(t, err)
	require.JSONEq(t, `{"seq":1}`, string(f.Payload))
	f, err = Encode(&HelloAck{Mode: "replay"})
	require.NoError(t, err)
	require.NotContains(t, string(f.Payload), "parallel")
	f, err = Encode(&Finish{})
	require.NoError(t, err)
	require.Equal(t, TFinish, f.Type)
	require.JSONEq(t, `{}`, string(f.Payload))
}

func TestPingIsEmpty(t *testing.T) {
	f, err := Encode(&Ping{})
	require.NoError(t, err)
	require.Equal(t, TPing, f.Type)
	require.Empty(t, f.Payload)
}

func TestDecodeRejectsShortBinary(t *testing.T) {
	_, err := Decode(Frame{Type: TWindow, Payload: []byte{1, 2, 3}})
	require.ErrorIs(t, err, ErrProtocol)
	require.ErrorContains(t, err, "protocol")
}

func TestDecodeRejectsMalformed(t *testing.T) {
	bad := []Frame{
		{Type: TAck, Payload: make([]byte, 10)},
		{Type: TEOS, Payload: nil},
		{Type: TData, Payload: make([]byte, 8)},
		{Type: TPing, Payload: []byte{0}},
		{Type: THello, Payload: []byte("{not json")},
		{Type: TCheckpoint, Payload: nil},
		{Type: TReady, Payload: []byte(`{"seq":"x"}`)},
		{Type: TBatch, Payload: []byte(`{"start":-1}`)},
		{Type: TInputDone, Payload: nil},
		{Type: TCommit, Payload: []byte(`{"ports":{"o":"1"}}`)},
		{Type: TCommitted, Payload: []byte(`{"won":1}`)},
		{Type: TBatchFailed, Payload: []byte(`[`)},
		{Type: TDrop, Payload: []byte(`{"seq":1.5}`)},
		{Type: TFinish, Payload: nil},
		{Type: TStats, Payload: nil},
		{Type: TStats, Payload: []byte(`{"replayed":-1}`)},
		{Type: TStats, Payload: []byte(`{"metrics":[{"value":"1"}]}`)},
		{Type: TBatchFailedAck, Payload: nil},
		{Type: TBatchFailedAck, Payload: []byte(`{"seq":-1}`)},
	}
	for _, f := range bad {
		_, err := Decode(f)
		require.ErrorIs(t, err, ErrProtocol, "type %d", f.Type)
	}
}

func TestDecodeUnknownType(t *testing.T) {
	_, err := Decode(Frame{Type: Type(200)})
	require.ErrorIs(t, err, ErrProtocol)
}

func TestEncodeUnknownType(t *testing.T) {
	_, err := Encode(42)
	require.Error(t, err)
	_, err = Encode((*Data)(nil))
	require.Error(t, err)
}

func TestEncodeTooLarge(t *testing.T) {
	_, err := Encode(&Data{Bytes: make([]byte, MaxPayload)})
	require.True(t, errors.Is(err, ErrTooLarge))
}

func TestKindSuperseded(t *testing.T) {
	require.Equal(t, "superseded", KindSuperseded)
}

// F1: a HELLO_ACK for a complete node and a sealed port state round-trip
// under their JSON names.
func TestCompleteAndSealedRoundTrip(t *testing.T) {
	ack := &HelloAck{Mode: "replay", Epoch: 4, Complete: true,
		Outputs: []PortState{{Name: "out", ID: 1, Released: 9, Durable: 9, Sealed: true}}}
	f, err := Encode(ack)
	require.NoError(t, err)
	require.Contains(t, string(f.Payload), `"complete":true`)
	require.Contains(t, string(f.Payload), `"sealed":true`)
	got, err := Decode(f)
	require.NoError(t, err)
	require.Equal(t, ack, got)
}

func TestBatchFailedAckFrame(t *testing.T) {
	require.Equal(t, Type(20), TBatchFailedAck)
	f, err := Encode(BatchFailedAck{Seq: 4})
	require.NoError(t, err)
	require.Equal(t, TBatchFailedAck, f.Type)
	require.JSONEq(t, `{"seq":4}`, string(f.Payload))
}

func TestStatsFrameType(t *testing.T) {
	require.Equal(t, Type(19), TStats)
	f, err := Encode(Stats{Metrics: []ExtMetric{{Name: "a", Kind: "counter", Value: 1}}})
	require.NoError(t, err)
	require.Equal(t, TStats, f.Type)
	require.JSONEq(t, `{"metrics":[{"name":"a","kind":"counter","value":1}]}`, string(f.Payload))
	f, err = Encode(&Stats{})
	require.NoError(t, err)
	require.JSONEq(t, `{}`, string(f.Payload))
}

// The feature lists are omitted when empty: an old peer sees the HELLO and
// HELLO_ACK it knew.
func TestFeaturesOmittedWhenEmpty(t *testing.T) {
	f, err := Encode(&Hello{Token: "t"})
	require.NoError(t, err)
	require.NotContains(t, string(f.Payload), "features")
	f, err = Encode(&HelloAck{Mode: "replay"})
	require.NoError(t, err)
	require.NotContains(t, string(f.Payload), "features")
	f, err = Encode(&HelloAck{Mode: "replay", Features: []string{"stats"}})
	require.NoError(t, err)
	require.Contains(t, string(f.Payload), `"features":["stats"]`)
	require.True(t, HasFeature([]string{"x", "stats"}, "stats"))
	require.False(t, HasFeature(nil, "stats"))
}

func TestExtName(t *testing.T) {
	for in, want := range map[string]string{
		"rows":           "rows",
		"Rows.Out-Bytes": "rows_out_bytes",
		"a-b":            "a_b",
		"a.b":            "a_b",
		"ünï":            "__n__",
		"":               "",
	} {
		require.Equal(t, want, ExtName(in), "%q", in)
	}
	long := strings.Repeat("A", 10<<10)
	require.Equal(t, strings.Repeat("a", 64), ExtName(long))
}

func TestGiveBackFrame(t *testing.T) {
	require.Equal(t, Type(21), TGiveBack)
	f, err := Encode(GiveBack{Seq: 7})
	require.NoError(t, err)
	require.Equal(t, TGiveBack, f.Type)
	require.JSONEq(t, `{"seq":7}`, string(f.Payload))
	got, err := Decode(f)
	require.NoError(t, err)
	require.Equal(t, &GiveBack{Seq: 7}, got)
	f, err = Encode(&GiveBack{Seq: 8})
	require.NoError(t, err)
	require.Equal(t, TGiveBack, f.Type)
	for _, p := range [][]byte{nil, []byte(`{"seq":-1}`)} {
		_, err := Decode(Frame{Type: TGiveBack, Payload: p})
		require.ErrorIs(t, err, ErrProtocol)
	}
}

func TestLogAndSampleFrames(t *testing.T) {
	require.Equal(t, Type(22), TLog)
	require.Equal(t, Type(23), TSample)
	ts := time.Date(2026, 12, 10, 8, 0, 0, 123, time.UTC)
	logs := &LogBatch{Attempt: 2, Slot: "3", Lines: []rec.LogLine{
		{Seq: 1, TS: ts, Level: "info", Msg: "hello"},
		{Seq: 2, TS: ts.Add(time.Second), Level: "warn", Msg: "slow �"},
	}}
	samples := &SampleBatch{Attempt: 2, Slot: "3", Samples: []rec.Sample{
		{Seq: 1, TS: ts, MemCurrent: 10, MemPeak: 20, MemLimit: 30, CPUSeconds: 1.5},
		{Seq: 2, TS: ts.Add(30 * time.Second), MemCurrent: 11, MemPeak: 21, CPUSeconds: 2, OOM: true},
	}}
	for typ, msg := range map[Type]any{TLog: logs, TSample: samples} {
		f, err := Encode(msg)
		require.NoError(t, err)
		require.Equal(t, typ, f.Type)
		got, err := Decode(f)
		require.NoError(t, err)
		require.Equal(t, msg, got)
		// By value too.
		v := reflect.ValueOf(msg).Elem().Interface()
		f2, err := Encode(v)
		require.NoError(t, err)
		require.Equal(t, f, f2)
		_, err = Decode(Frame{Type: typ, Payload: []byte(`{"attempt":"x"}`)})
		require.ErrorIs(t, err, ErrProtocol)
	}
	f, err := Encode(logs)
	require.NoError(t, err)
	require.JSONEq(t, `{"attempt":2,"slot":"3","lines":[`+
		`{"seq":1,"ts":"2026-12-10T08:00:00.000000123Z","node":"","attempt":0,"slot":"","level":"info","msg":"hello"},`+
		`{"seq":2,"ts":"2026-12-10T08:00:01.000000123Z","node":"","attempt":0,"slot":"","level":"warn","msg":"slow �"}]}`,
		string(f.Payload))
	f, err = Encode(&SampleBatch{Samples: samples.Samples[:1]})
	require.NoError(t, err)
	require.JSONEq(t, `{"samples":[{"seq":1,"ts":"2026-12-10T08:00:00.000000123Z","memCurrent":10,"memPeak":20,"memLimit":30,"cpuSeconds":1.5}]}`,
		string(f.Payload))
}

// A SAMPLE with GPU readings is read by a coordinator that predates them
// (it ignores the member), and one without them, of an older shim, by a
// newer coordinator; a sample without GPUs is encoded as it always was.
func TestSampleFrameGPUCompatibility(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	ts := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
	batch := &SampleBatch{Samples: []rec.Sample{{Seq: 1, TS: ts, MemCurrent: 10, GPUs: []rec.GPU{
		{Index: 0, UtilPercent: n(0), MemUsed: n(5), MemTotal: n(9)}, {Index: 1, MemUsed: n(0)}}}}}
	f, err := Encode(batch)
	require.NoError(t, err)
	require.JSONEq(t, `{"samples":[{"seq":1,"ts":"2026-12-10T08:00:00Z","memCurrent":10,"memPeak":0,"memLimit":0,"cpuSeconds":0,`+
		`"gpus":[{"index":0,"utilPercent":0,"memUsed":5,"memTotal":9},{"index":1,"memUsed":0}]}]}`, string(f.Payload))
	got, err := Decode(f)
	require.NoError(t, err)
	require.Equal(t, batch, got)

	// The sample as versions before GPU readings declare it, read as they
	// read it (decodeJSON).
	type oldSample struct {
		Seq        int64     `json:"seq"`
		TS         time.Time `json:"ts"`
		MemCurrent int64     `json:"memCurrent"`
		MemPeak    int64     `json:"memPeak"`
		MemLimit   int64     `json:"memLimit"`
		CPUSeconds float64   `json:"cpuSeconds"`
		OOM        bool      `json:"oom,omitempty"`
	}
	type oldBatch struct {
		Samples []oldSample `json:"samples"`
	}
	old, err := decodeJSON[oldBatch](f)
	require.NoError(t, err)
	require.Equal(t, []oldSample{{Seq: 1, TS: ts, MemCurrent: 10}}, old.Samples)

	payload, err := json.Marshal(old)
	require.NoError(t, err)
	got, err = Decode(Frame{Type: TSample, Payload: payload})
	require.NoError(t, err)
	require.Equal(t, &SampleBatch{Samples: []rec.Sample{{Seq: 1, TS: ts, MemCurrent: 10}}}, got)
	again, err := Encode(got)
	require.NoError(t, err)
	require.Equal(t, string(payload), string(again.Payload))
}
