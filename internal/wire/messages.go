package wire

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"runnel.stream/runnel/internal/history/rec"
	"runnel.stream/runnel/internal/names"
)

// InputPort is the port ID of a process's input stream. Output ports are
// numbered 1..n in declared order.
const InputPort uint8 = 0

// ErrProtocol reports a frame whose payload does not match its type, or a
// frame of unknown type.
var ErrProtocol = errors.New("wire: protocol violation")

// Error kinds carried in ErrorMsg.Kind.
const (
	KindExit              = "exit"
	KindNonDeterministic  = "nondeterministic"
	KindUnclaimedOverflow = "unclaimed_overflow"
	KindBadControl        = "bad_control"
	KindAuth              = "auth"
	KindProtocol          = "protocol"
	KindNotOwner          = "not_owner"
	KindStore             = "store"
	// KindSuperseded: a newer attempt of the node exists; this one must
	// stop for good.
	KindSuperseded = "superseded"
	// KindLost: data the node needs is gone from the object store; no
	// retry brings it back, so the attempt stops for good. Sent only to a
	// shim that lists names.FeatureLost; any other gets KindProtocol with
	// the same message.
	KindLost = "lost"
	// KindNoRoom: the coordinator has no memory to load the run now. The
	// shim tries again for as long as it takes, as for any kind it does not
	// know: a shim from before this kind does the same.
	KindNoRoom = "no_room"
)

// SegmentRef describes one released segment of an output stream.
type SegmentRef struct {
	Start uint64 `json:"start"`
	Len   uint64 `json:"len"`
	CRC   uint32 `json:"crc"`
}

// PortState is the coordinator's view of one output port.
type PortState struct {
	Name     string       `json:"name"`
	ID       uint8        `json:"id"`
	Released uint64       `json:"released"`           // bytes already released downstream
	Durable  uint64       `json:"durable"`            // bytes durable for the current epoch's resume
	Segments []SegmentRef `json:"segments,omitempty"` // released segments, for replay verification
	// Sealed: the stream was sealed by an earlier attempt. Released and
	// Durable are its length; the attempt sends nothing on the port and
	// discards (replay mode: verifies) whatever the process routes to it.
	Sealed bool `json:"sealed,omitempty"`
}

// Hello is the first frame a shim sends on a connection. JSON payload.
type Hello struct {
	Token string `json:"token"`
	// InputReceived is the number of input bytes already handed to the
	// process (reconnect).
	InputReceived uint64 `json:"inputReceived"`
	// Sent maps each output port name to the next offset the shim would send
	// (reconnect).
	Sent map[string]uint64 `json:"sent,omitempty"`
	// Reconnect is false on the first connection of an attempt.
	Reconnect bool `json:"reconnect,omitempty"`
	// Features lists what the shim understands (names.Feature*).
	Features []string `json:"features,omitempty"`
}

// HelloAck is the coordinator's reply to Hello. JSON payload.
type HelloAck struct {
	Mode       string      `json:"mode"` // replay|checkpoint|atomic
	Epoch      int         `json:"epoch"`
	HasInput   bool        `json:"hasInput"`
	InputStart uint64      `json:"inputStart"` // offset the coordinator will deliver from
	Outputs    []PortState `json:"outputs,omitempty"`
	// State is the checkpoint state to resume from; nil (omitted) or JSON
	// null when there is none.
	State json.RawMessage `json:"state,omitempty"`
	// NextCheckpointSeq is the sequence number the coordinator expects on the
	// next Checkpoint frame.
	NextCheckpointSeq uint64 `json:"nextCheckpointSeq"`
	// Complete: every output of the node is sealed (a node without outputs:
	// its input end was recorded). Nothing is started; the shim exits 0
	// without running its process.
	Complete bool `json:"complete,omitempty"`
	// Parallel is set for a replica of a parallel node; Mode is then empty.
	Parallel *ParallelAck `json:"parallel,omitempty"`
	// Features lists what the coordinator understands (names.Feature*).
	Features []string `json:"features,omitempty"`
}

// HasFeature reports whether features lists f.
func HasFeature(features []string, f string) bool {
	return slices.Contains(features, f)
}

// ParallelAck tells a replica's shim that its node is parallel.
type ParallelAck struct {
	Process string `json:"process"` // batch|worker
}

// Data carries stream bytes for a port starting at an absolute offset.
// Binary payload: 1 byte port | 8 bytes offset | bytes.
//
// Bytes returned by Decode aliases the frame payload; copy it before the
// payload buffer is reused.
type Data struct {
	Port   uint8
	Offset uint64
	Bytes  []byte
}

// Window grants permission to send on a port up to an absolute offset.
// Binary payload: 1 byte port | 8 bytes limit.
type Window struct {
	Port  uint8
	Limit uint64
}

// Ack reports the absolute offset up to which a port's bytes are durable.
// Binary payload: 1 byte port | 8 bytes durable.
type Ack struct {
	Port    uint8
	Durable uint64
}

// EOS marks the end of a port's stream at a total byte count.
// Binary payload: 1 byte port | 8 bytes count.
type EOS struct {
	Port  uint8
	Bytes uint64
}

// Checkpoint carries a process checkpoint from shim to coordinator. JSON
// payload.
type Checkpoint struct {
	Seq   uint64            `json:"seq"`
	In    uint64            `json:"in"`
	Out   map[string]uint64 `json:"out,omitempty"`
	State json.RawMessage   `json:"state,omitempty"`
}

// ErrorMsg reports a terminal error. JSON payload.
type ErrorMsg struct {
	Kind     string `json:"kind"`
	Message  string `json:"message,omitempty"`
	ExitCode int    `json:"exitCode,omitempty"`
}

// Redirect tells a shim to reconnect to another coordinator. JSON payload.
type Redirect struct {
	Addr string `json:"addr"`
}

// Ping is a keepalive. Empty payload.
type Ping struct{}

// Held is the batch a reconnecting replica's shim still holds.
type Held struct {
	Start uint64 `json:"start"`
	End   uint64 `json:"end"`
	Seq   uint64 `json:"seq"`
	// InputReceived is the next input offset the shim needs.
	InputReceived uint64 `json:"inputReceived"`
	// Sent maps each output port name to the output bytes the execution has
	// produced so far.
	Sent map[string]uint64 `json:"sent,omitempty"`
}

// Ready tells the coordinator that a replica can take a batch. JSON payload.
type Ready struct {
	// Seq is the execution number the shim will use next.
	Seq uint64 `json:"seq"`
	// Held is the batch the shim still holds after a reconnect; nil when it
	// holds none.
	Held *Held `json:"held,omitempty"`
}

// Batch leases the input range [Start, End) to a replica as execution Seq.
// Input DATA follows from InputFrom. JSON payload.
type Batch struct {
	Start uint64 `json:"start"`
	End   uint64 `json:"end"`
	Seq   uint64 `json:"seq"`
	// InputFrom is the first input offset that follows.
	InputFrom uint64 `json:"inputFrom"`
	// Durable maps each output port name to the output of this execution
	// that is already durable.
	Durable map[string]uint64 `json:"durable,omitempty"`
}

// InputDone tells the coordinator that the shim has the last record of its
// batch, ending at input offset At; no more input is needed. JSON payload.
type InputDone struct {
	At uint64 `json:"at"`
}

// Commit reports execution Seq done with Ports, the total output bytes per
// port. JSON payload.
type Commit struct {
	Seq   uint64            `json:"seq"`
	Ports map[string]uint64 `json:"ports,omitempty"`
}

// Committed answers Commit: Won is false when another execution of the
// batch committed first. JSON payload.
type Committed struct {
	Seq uint64 `json:"seq"`
	Won bool   `json:"won"`
}

// BatchFailed reports a counted failure of execution Seq. JSON payload.
type BatchFailed struct {
	Seq      uint64 `json:"seq"`
	ExitCode int    `json:"exitCode"`
	Message  string `json:"message"`
}

// BatchFailedAck tells a replica that the failure of execution Seq is
// stored. JSON payload.
type BatchFailedAck struct {
	Seq uint64 `json:"seq"`
}

// GiveBack tells the coordinator that the replica abandons execution Seq
// without a failure: the batch is to be leased again at once. JSON payload.
type GiveBack struct {
	Seq uint64 `json:"seq"`
}

// Drop tells a replica to stop working on execution Seq. JSON payload.
type Drop struct {
	Seq uint64 `json:"seq"`
}

// Finish tells a replica that its node is complete. JSON payload "{}".
type Finish struct{}

// ExtMetric is one extension metric in a STATS frame.
type ExtMetric struct {
	Name  string  `json:"name"`
	Kind  string  `json:"kind"`  // counter|gauge
	Value float64 `json:"value"` // counter: the sum since the last STATS; gauge: the last value
}

// Stats is what the shim reports since its last STATS. JSON payload.
type Stats struct {
	Replayed uint64      `json:"replayed,omitempty"` // bytes discarded while replaying, since the last STATS
	Metrics  []ExtMetric `json:"metrics,omitempty"`
}

// LogBatch is a chunk of the log lines of the shim's node attempt, in
// order of Seq. Attempt and Slot are what the shim knows of its attempt
// and replica slot, for debugging (zero and empty when it does not know
// them): the coordinator files the lines under its session's run, node,
// attempt and slot, never under these. JSON payload.
type LogBatch struct {
	Attempt int32         `json:"attempt,omitempty"`
	Slot    string        `json:"slot,omitempty"`
	Lines   []rec.LogLine `json:"lines"`
}

// SampleBatch is a chunk of the resource samples of the shim's node
// attempt, in order of Seq; Attempt and Slot as in LogBatch. JSON payload.
type SampleBatch struct {
	Attempt int32        `json:"attempt,omitempty"`
	Slot    string       `json:"slot,omitempty"`
	Samples []rec.Sample `json:"samples"`
}

// ExtName reduces an extension metric's name to what is exported: ASCII
// letters lower-cased, every other byte outside [a-z0-9_] replaced by "_",
// cut to names.MaxExtNameBytes bytes. Distinct names may reduce to one,
// which is then one series.
func ExtName(name string) string {
	n := min(len(name), names.MaxExtNameBytes)
	var b []byte // nil while name[:i] needs no change
	for i := range n {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '_':
			if b == nil {
				continue
			}
		case c >= 'A' && c <= 'Z':
			c += 'a' - 'A'
		default:
			c = '_'
		}
		if b == nil {
			b = append(make([]byte, 0, n), name[:i]...)
		}
		b = append(b, c)
	}
	if b == nil {
		return name[:n]
	}
	return string(b)
}

// fixedLen is the payload length of Window, Ack and EOS.
const fixedLen = 1 + 8

// DataHeaderLen is what a DATA payload holds before the stream's bytes.
const DataHeaderLen = fixedLen

// Encode serialises msg into a frame, choosing the frame type from the Go
// type. msg may be a pointer to or a value of any message type. It returns
// ErrTooLarge if the payload would exceed MaxPayload.
func Encode(msg any) (Frame, error) {
	var (
		f   Frame
		err error
	)
	switch m := msg.(type) {
	case *Hello:
		f, err = encodeJSON(THello, m)
	case Hello:
		f, err = encodeJSON(THello, &m)
	case *HelloAck:
		f, err = encodeJSON(THelloAck, m)
	case HelloAck:
		f, err = encodeJSON(THelloAck, &m)
	case *Checkpoint:
		f, err = encodeJSON(TCheckpoint, m)
	case Checkpoint:
		f, err = encodeJSON(TCheckpoint, &m)
	case *ErrorMsg:
		f, err = encodeJSON(TError, m)
	case ErrorMsg:
		f, err = encodeJSON(TError, &m)
	case *Redirect:
		f, err = encodeJSON(TRedirect, m)
	case Redirect:
		f, err = encodeJSON(TRedirect, &m)
	case *Ready:
		f, err = encodeJSON(TReady, m)
	case Ready:
		f, err = encodeJSON(TReady, &m)
	case *Batch:
		f, err = encodeJSON(TBatch, m)
	case Batch:
		f, err = encodeJSON(TBatch, &m)
	case *InputDone:
		f, err = encodeJSON(TInputDone, m)
	case InputDone:
		f, err = encodeJSON(TInputDone, &m)
	case *Commit:
		f, err = encodeJSON(TCommit, m)
	case Commit:
		f, err = encodeJSON(TCommit, &m)
	case *Committed:
		f, err = encodeJSON(TCommitted, m)
	case Committed:
		f, err = encodeJSON(TCommitted, &m)
	case *BatchFailed:
		f, err = encodeJSON(TBatchFailed, m)
	case BatchFailed:
		f, err = encodeJSON(TBatchFailed, &m)
	case *BatchFailedAck:
		f, err = encodeJSON(TBatchFailedAck, m)
	case BatchFailedAck:
		f, err = encodeJSON(TBatchFailedAck, &m)
	case *GiveBack:
		f, err = encodeJSON(TGiveBack, m)
	case GiveBack:
		f, err = encodeJSON(TGiveBack, &m)
	case *Drop:
		f, err = encodeJSON(TDrop, m)
	case Drop:
		f, err = encodeJSON(TDrop, &m)
	case *Finish:
		f, err = encodeJSON(TFinish, m)
	case Finish:
		f, err = encodeJSON(TFinish, &m)
	case *Stats:
		f, err = encodeJSON(TStats, m)
	case Stats:
		f, err = encodeJSON(TStats, &m)
	case *LogBatch:
		f, err = encodeJSON(TLog, m)
	case LogBatch:
		f, err = encodeJSON(TLog, &m)
	case *SampleBatch:
		f, err = encodeJSON(TSample, m)
	case SampleBatch:
		f, err = encodeJSON(TSample, &m)
	case *Data:
		if m == nil {
			return Frame{}, fmt.Errorf("wire: encode nil %T", msg)
		}
		f = encodeData(*m)
	case Data:
		f = encodeData(m)
	case *Window:
		if m == nil {
			return Frame{}, fmt.Errorf("wire: encode nil %T", msg)
		}
		f = encodeFixed(TWindow, m.Port, m.Limit)
	case Window:
		f = encodeFixed(TWindow, m.Port, m.Limit)
	case *Ack:
		if m == nil {
			return Frame{}, fmt.Errorf("wire: encode nil %T", msg)
		}
		f = encodeFixed(TAck, m.Port, m.Durable)
	case Ack:
		f = encodeFixed(TAck, m.Port, m.Durable)
	case *EOS:
		if m == nil {
			return Frame{}, fmt.Errorf("wire: encode nil %T", msg)
		}
		f = encodeFixed(TEOS, m.Port, m.Bytes)
	case EOS:
		f = encodeFixed(TEOS, m.Port, m.Bytes)
	case *Ping, Ping:
		f = Frame{Type: TPing}
	default:
		return Frame{}, fmt.Errorf("wire: cannot encode %T", msg)
	}
	if err != nil {
		return Frame{}, err
	}
	if len(f.Payload) > MaxPayload {
		return Frame{}, fmt.Errorf("%w: %d bytes", ErrTooLarge, len(f.Payload))
	}
	return f, nil
}

// encodeJSON marshals a pointer to a JSON message. A nil pointer is rejected
// rather than encoded as "null".
func encodeJSON[T any](t Type, m *T) (Frame, error) {
	if m == nil {
		return Frame{}, fmt.Errorf("wire: encode nil %T", m)
	}
	p, err := json.Marshal(m)
	if err != nil {
		return Frame{}, fmt.Errorf("wire: encode %T: %w", m, err)
	}
	return Frame{Type: t, Payload: p}, nil
}

func encodeData(m Data) Frame {
	p := make([]byte, fixedLen+len(m.Bytes))
	p[0] = m.Port
	binary.BigEndian.PutUint64(p[1:fixedLen], m.Offset)
	copy(p[fixedLen:], m.Bytes)
	return Frame{Type: TData, Payload: p}
}

func encodeFixed(t Type, port uint8, v uint64) Frame {
	p := make([]byte, fixedLen)
	p[0] = port
	binary.BigEndian.PutUint64(p[1:], v)
	return Frame{Type: t, Payload: p}
}

// Decode parses f's payload into the message type for f.Type and returns a
// pointer to it. Malformed payloads and unknown types yield an error wrapping
// ErrProtocol.
func Decode(f Frame) (any, error) {
	switch f.Type {
	case THello:
		return decodeJSON[Hello](f)
	case THelloAck:
		return decodeJSON[HelloAck](f)
	case TCheckpoint:
		return decodeJSON[Checkpoint](f)
	case TError:
		return decodeJSON[ErrorMsg](f)
	case TRedirect:
		return decodeJSON[Redirect](f)
	case TReady:
		return decodeJSON[Ready](f)
	case TBatch:
		return decodeJSON[Batch](f)
	case TInputDone:
		return decodeJSON[InputDone](f)
	case TCommit:
		return decodeJSON[Commit](f)
	case TCommitted:
		return decodeJSON[Committed](f)
	case TBatchFailed:
		return decodeJSON[BatchFailed](f)
	case TBatchFailedAck:
		return decodeJSON[BatchFailedAck](f)
	case TGiveBack:
		return decodeJSON[GiveBack](f)
	case TDrop:
		return decodeJSON[Drop](f)
	case TFinish:
		return decodeJSON[Finish](f)
	case TStats:
		return decodeJSON[Stats](f)
	case TLog:
		return decodeJSON[LogBatch](f)
	case TSample:
		return decodeJSON[SampleBatch](f)
	case TData:
		if len(f.Payload) < fixedLen {
			return nil, payloadLenError(f, "at least", fixedLen)
		}
		return &Data{
			Port:   f.Payload[0],
			Offset: binary.BigEndian.Uint64(f.Payload[1:fixedLen]),
			Bytes:  f.Payload[fixedLen:],
		}, nil
	case TWindow, TAck, TEOS:
		if len(f.Payload) != fixedLen {
			return nil, payloadLenError(f, "exactly", fixedLen)
		}
		port, v := f.Payload[0], binary.BigEndian.Uint64(f.Payload[1:])
		switch f.Type {
		case TWindow:
			return &Window{Port: port, Limit: v}, nil
		case TAck:
			return &Ack{Port: port, Durable: v}, nil
		default:
			return &EOS{Port: port, Bytes: v}, nil
		}
	case TPing:
		if len(f.Payload) != 0 {
			return nil, payloadLenError(f, "exactly", 0)
		}
		return &Ping{}, nil
	default:
		return nil, fmt.Errorf("%w: unknown frame type %d", ErrProtocol, f.Type)
	}
}

func decodeJSON[T any](f Frame) (*T, error) {
	m := new(T)
	if err := json.Unmarshal(f.Payload, m); err != nil {
		return nil, fmt.Errorf("%w: frame type %d: %v", ErrProtocol, f.Type, err)
	}
	return m, nil
}

func payloadLenError(f Frame, rel string, want int) error {
	return fmt.Errorf("%w: frame type %d: payload is %d bytes, want %s %d",
		ErrProtocol, f.Type, len(f.Payload), rel, want)
}
