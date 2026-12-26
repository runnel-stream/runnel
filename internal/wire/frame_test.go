package wire

import (
	"bytes"
	"encoding/binary"
	"io"
	"math/rand/v2"
	"runtime"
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
