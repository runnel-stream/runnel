package wire

import (
	"bytes"
	"encoding/binary"
	"io"
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func randBytes(n int) []byte {
	r := rand.New(rand.NewPCG(1, uint64(n)))
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

func TestFrameRoundTrip(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, WriteFrame(&b, Frame{TData, []byte("hello")}))
	require.Equal(t, 1+4+5+4, b.Len())
	f, err := ReadFrame(&b)
	require.NoError(t, err)
	require.Equal(t, Frame{TData, []byte("hello")}, f)
}

func TestFrameCorruptionDetected(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, WriteFrame(&b, Frame{TData, []byte("hello")}))
	raw := b.Bytes()
	raw[6] ^= 0xFF
	_, err := ReadFrame(bytes.NewReader(raw))
	require.ErrorIs(t, err, ErrChecksum)
}

func TestFrameCorruptedTypeDetected(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, WriteFrame(&b, Frame{TData, []byte("hello")}))
	raw := b.Bytes()
	raw[0] = byte(TAck)
	_, err := ReadFrame(bytes.NewReader(raw))
	require.ErrorIs(t, err, ErrChecksum)
}

func TestFrameTooLarge(t *testing.T) {
	require.ErrorIs(t, WriteFrame(io.Discard, Frame{TData, make([]byte, MaxPayload+1)}), ErrTooLarge)

	// A header announcing MaxPayload+1 is rejected before the payload is read:
	// the reader holds only the 5 header bytes, so any attempt to read the
	// payload would surface io.ErrUnexpectedEOF instead of ErrTooLarge.
	hdr := make([]byte, 5)
	hdr[0] = byte(TData)
	binary.BigEndian.PutUint32(hdr[1:], MaxPayload+1)
	_, err := ReadFrame(bytes.NewReader(hdr))
	require.ErrorIs(t, err, ErrTooLarge)
}

func TestFrameEmptyPayload(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, WriteFrame(&b, Frame{TPing, nil}))
	require.Equal(t, 1+4+4, b.Len())
	f, err := ReadFrame(&b)
	require.NoError(t, err)
	require.Equal(t, Frame{TPing, nil}, f)
}

func TestReadFrameEOF(t *testing.T) {
	_, err := ReadFrame(bytes.NewReader(nil))
	require.ErrorIs(t, err, io.EOF)

	var b bytes.Buffer
	require.NoError(t, WriteFrame(&b, Frame{TData, []byte("hello")}))
	_, err = ReadFrame(bytes.NewReader(b.Bytes()[:b.Len()-1]))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestReadFrameTruncatedHeader(t *testing.T) {
	_, err := ReadFrame(bytes.NewReader([]byte{byte(TData), 0, 0}))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestReadFrameLimit(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, WriteFrame(&b, Frame{TData, randBytes(100)}))

	_, err := ReadFrameLimit(bytes.NewReader(b.Bytes()), 64)
	require.ErrorIs(t, err, ErrTooLarge)

	f, err := ReadFrameLimit(bytes.NewReader(b.Bytes()), 100)
	require.NoError(t, err)
	require.Equal(t, Frame{TData, randBytes(100)}, f)
}

func TestReadFrameDoesNotPreallocate(t *testing.T) {
	raw := make([]byte, 5+10)
	raw[0] = byte(TData)
	binary.BigEndian.PutUint32(raw[1:5], MaxPayload)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err := ReadFrame(bytes.NewReader(raw))
	runtime.ReadMemStats(&after)

	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
}

func TestReadFrameLargePayloadRoundTrip(t *testing.T) {
	payload := randBytes(1<<20 + 7)
	var b bytes.Buffer
	require.NoError(t, WriteFrame(&b, Frame{TData, payload}))
	f, err := ReadFrame(&b)
	require.NoError(t, err)
	require.Equal(t, Frame{TData, payload}, f)
}

func TestTypeValues(t *testing.T) {
	require.Equal(t, Type(1), THello)
	require.Equal(t, Type(10), TCheckpoint)
	require.Equal(t, Type(11), TReady)
	require.Equal(t, Type(12), TBatch)
	require.Equal(t, Type(13), TInputDone)
	require.Equal(t, Type(14), TCommit)
	require.Equal(t, Type(15), TCommitted)
	require.Equal(t, Type(16), TBatchFailed)
	require.Equal(t, Type(17), TDrop)
	require.Equal(t, Type(18), TFinish)
}

func TestCRC32CCombine(t *testing.T) {
	a, b := randBytes(1000), randBytes(70000)
	require.Equal(t, CRC32C(append(a, b...)), CRC32CCombine(CRC32C(a), CRC32C(b), int64(len(b))))
	require.Equal(t, CRC32C(a), CRC32CCombine(CRC32C(a), CRC32C(nil), 0))
}

func TestCRC32CUpdate(t *testing.T) {
	a, b := randBytes(1000), randBytes(3000)
	require.Equal(t, CRC32C(append(a, b...)), CRC32CUpdate(CRC32C(a), b))
	// Known check value for CRC-32C: "123456789" -> 0xE3069283.
	require.Equal(t, uint32(0xE3069283), CRC32C([]byte("123456789")))
}

// header is the header of a frame of type t that announces n bytes.
func header(t Type, n int) []byte {
	return binary.BigEndian.AppendUint32([]byte{byte(t)}, uint32(n))
}

func TestReadFrameFunc(t *testing.T) {
	limits := func(t Type) Limit {
		switch t {
		case TData:
			return Limit{Max: 300 << 10}
		case TLog:
			return Limit{Max: 1000, Skip: true}
		case TError:
			return Limit{Max: 1000, Clip: 100}
		}
		return Limit{}
	}
	frame := func(f Frame) []byte {
		var b bytes.Buffer
		require.NoError(t, WriteFrame(&b, f))
		return b.Bytes()
	}
	data := Frame{TData, randBytes(300 << 10)}
	f, skipped, err := ReadFrameFunc(bytes.NewReader(frame(data)), limits)
	require.NoError(t, err)
	require.Zero(t, skipped)
	require.Equal(t, data, f)
	f, _, err = ReadFrameFunc(bytes.NewReader(frame(Frame{Type: TPing})), limits)
	require.NoError(t, err)
	require.Equal(t, Frame{Type: TPing}, f)

	// Refused by the header alone.
	for _, h := range [][]byte{header(TData, 300<<10+1), header(TAck, 1), header(TLog, MaxPayload+1), header(TError, MaxPayload+1)} {
		f, _, err = ReadFrameFunc(bytes.NewReader(h), limits)
		require.ErrorIs(t, err, ErrTooLarge)
		require.Equal(t, Type(h[0]), f.Type)
	}

	// Dropped, and the next frame is read.
	r := bytes.NewReader(append(frame(Frame{TLog, randBytes(200 << 10)}), frame(data)...))
	f, skipped, err = ReadFrameFunc(r, limits)
	require.NoError(t, err)
	require.Equal(t, Frame{Type: TLog}, f)
	require.Equal(t, 200<<10, skipped)
	f, _, err = ReadFrameFunc(r, limits)
	require.NoError(t, err)
	require.Equal(t, data, f)

	// Cut: the other members are kept whatever the string holds.
	for _, text := range []string{"x", `"`, `\`, "\x01", "é", "😀", "<\"\\\n", "a\x01é\""} {
		for _, lead := range []string{"", "1", "12", "123", "1234", "12345"} {
			msg := ErrorMsg{Kind: "exit", Message: lead + strings.Repeat(text, 100<<10), ExitCode: 7}
			sent, err := Encode(&msg)
			require.NoError(t, err)
			f, _, err := ReadFrameFunc(bytes.NewReader(frame(sent)), limits)
			require.NoError(t, err)
			require.LessOrEqual(t, len(f.Payload), 200)
			m, err := Decode(f)
			require.NoError(t, err)
			got := m.(*ErrorMsg)
			require.Equal(t, []any{"exit", 7}, []any{got.Kind, got.ExitCode})
			kept := strings.TrimRight(got.Message, "\uFFFD")
			require.NotEmpty(t, kept)
			require.True(t, strings.HasPrefix(msg.Message, kept), "%q", kept)
		}
	}
	// Many strings, or a long number, do not get past the limit.
	for _, text := range []string{`{"kind":[` + strings.Repeat(`"x",`, 1000) + `""]}`, `{"exitCode":` + strings.Repeat("1", 5000) + `}`} {
		_, _, err = ReadFrameFunc(bytes.NewReader(frame(Frame{TError, []byte(text)})), limits)
		require.ErrorIs(t, err, ErrTooLarge)
	}

	// Checked and complete in every case.
	for _, f := range []Frame{{TData, randBytes(100)}, {TLog, randBytes(5000)}, {TError, bytes.Repeat([]byte{'"'}, 5000)}} {
		raw := frame(f)
		_, _, err = ReadFrameFunc(bytes.NewReader(raw[:len(raw)-1]), limits)
		require.Error(t, err)
		raw[len(raw)-1] ^= 1
		_, _, err = ReadFrameFunc(bytes.NewReader(raw), limits)
		require.Error(t, err)
	}
}
