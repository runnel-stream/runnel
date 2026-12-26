package main

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"io"
	"slices"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Bounds of one batch of messages. A small compressed one can unpack to
// gigabytes, and each message and each header, of a few bytes, costs the
// client some hundred bytes more.
const (
	maxUnpacked = 64 << 20
	maxInBatch  = 250_000 // messages and headers together
	// Of one message, in bytes: it is held several times over while its row
	// is made.
	maxMessage = 16 << 20
)

var (
	errUnpacked = errors.New("it unpacks to more than 64 MiB")
	errInBatch  = errors.New("it holds more than 250000 messages and headers")
	errMessage  = errors.New("the message has more than 16 MiB of key, value and headers")
	errXerial   = errors.New("its snappy framing is damaged")
)

// unpacker unpacks batches of at most max bytes. It is for one goroutine.
type unpacker struct {
	max  int
	zstd *zstd.Decoder
	// Of the batch at hand: whether it has the format from before Kafka
	// 0.11, and else how many messages it says it has.
	old   bool
	count int
	// refused is the bound the batch does not keep. The client's error does
	// not say so.
	refused error
}

func newUnpacker(max int) (*unpacker, error) {
	d, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true), zstd.WithDecoderMaxMemory(uint64(max)))
	return &unpacker{max: max, zstd: d}, err
}

// begin is called with a batch before the client gets it. It checks one that
// is not compressed; Decompress checks the others.
func (u *unpacker) begin(raw []byte) error {
	u.old, u.count, u.refused = raw[atMagic] != 2, 0, nil
	if u.old || len(raw) < headerSize {
		return nil // an old message that is not compressed is alone
	}
	u.count = int(int32(binary.BigEndian.Uint32(raw[atRecords:])))
	switch {
	case u.count > maxInBatch:
		return errInBatch
	case raw[atAttributes+1]&codecBits != 0:
		return nil
	case len(raw)-headerSize > u.max:
		return errUnpacked
	}
	return u.fits(raw[headerSize:])
}

// fits checks how many messages and headers there are in a batch's unpacked
// bytes, before the client makes room for them. It reads as the client does,
// up to where that stops, and takes a message's word for its headers, since
// the client does too. What is damaged is left for the client to refuse.
func (u *unpacker) fits(raw []byte) error {
	if u.old {
		for n := 0; len(raw) > atMagic; n++ {
			if n == maxInBatch {
				return errInBatch
			}
			size := int64(int32(binary.BigEndian.Uint32(raw[atLength:]))) + atLength + 4
			if size <= atMagic || size > int64(len(raw)) {
				break
			}
			raw = raw[size:]
		}
		return nil
	}
	total := u.count
	for range u.count {
		length, used := kbin.Varint(raw)
		if used <= 0 || length < 0 || int(length) > len(raw)-used {
			break
		}
		r := kbin.Reader{Src: raw[used : used+int(length)]}
		raw = raw[used+int(length):]
		r.Int8()        // attributes
		r.Varlong()     // time
		r.Varint()      // offset
		r.VarintBytes() // key
		r.VarintBytes() // value
		if n := r.VarintArrayLen(); n > 0 {
			total += int(n)
		}
		if total > maxInBatch {
			return errInBatch
		}
	}
	return nil
}

func (u *unpacker) Decompress(src []byte, codec kgo.CompressionCodecType) (out []byte, err error) {
	switch codec {
	case kgo.CodecNone:
		return src, nil
	case kgo.CodecGzip:
		r, gerr := gzip.NewReader(bytes.NewReader(src))
		if gerr != nil {
			return nil, gerr
		}
		out, err = u.all(r)
	case kgo.CodecLz4:
		out, err = u.all(lz4.NewReader(bytes.NewReader(src)))
	case kgo.CodecSnappy:
		out, err = u.snappy(src)
	case kgo.CodecZstd:
		out, err = u.zstd.DecodeAll(src, nil)
		if errors.Is(err, zstd.ErrDecoderSizeExceeded) || errors.Is(err, zstd.ErrWindowSizeExceeded) || err == nil && len(out) > u.max {
			err = errUnpacked
		}
	default:
		err = errors.New("unknown compression")
	}
	if err == nil {
		err = u.fits(out)
	}
	if errors.Is(err, errUnpacked) || errors.Is(err, errInBatch) {
		u.refused = err
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (u *unpacker) all(r io.Reader) ([]byte, error) {
	var b bytes.Buffer
	n, err := b.ReadFrom(io.LimitReader(r, int64(u.max)+1))
	if err == nil && n > int64(u.max) {
		err = errUnpacked
	}
	return b.Bytes(), err
}

// xerial starts the framing Java's client puts around snappy: 16 bytes,
// then blocks with their length before them.
var xerial = []byte{130, 'S', 'N', 'A', 'P', 'P', 'Y', 0}

func (u *unpacker) snappy(src []byte) (out []byte, err error) {
	if len(src) <= 16 || !bytes.HasPrefix(src, xerial) {
		return u.block(nil, src)
	}
	for src = src[16:]; len(src) > 0; {
		if len(src) < 4 {
			return nil, errXerial
		}
		n := binary.BigEndian.Uint32(src)
		src = src[4:]
		if uint64(n) > uint64(len(src)) {
			return nil, errXerial
		}
		if out, err = u.block(out, src[:n]); err != nil {
			return nil, err
		}
		src = src[n:]
	}
	return out, nil
}

// block adds what a snappy block holds to out. The block says its length,
// which is checked before room is made.
func (u *unpacker) block(out, src []byte) ([]byte, error) {
	n, err := s2.DecodedLen(src)
	if err != nil {
		return nil, err
	}
	if n > u.max-len(out) {
		return nil, errUnpacked
	}
	b, err := s2.Decode(nil, src)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return b, nil
	}
	return append(out, b...), nil
}

// batches are the batches of an answer for a partition, one after another:
// only one is unpacked at a time.
type batches struct {
	rp   kmsg.FetchResponseTopicPartition // with what is left of it
	rest []byte
}

func newBatches(rp *kmsg.FetchResponseTopicPartition) *batches {
	b := &batches{rp: *rp, rest: rp.RecordBatches}
	b.rp.AbortedTransactions = slices.Clone(rp.AbortedTransactions)
	return b
}

// Where a batch has its fields.
const (
	atLength     = 8 // of what follows the length
	atMagic      = 16
	atAttributes = 21
	atProducer   = 43
	atRecords    = 57
	headerSize   = 61
	codecBits    = 0x07
	controlBit   = 0x20
)

// next is the answer with only the next batch in it; nil at the end, which
// may cut a batch off. first is the batch's first offset, or that of an old
// message or set of them.
func (b *batches) next() (one *kmsg.FetchResponseTopicPartition, first int64) {
	if len(b.rest) <= atMagic {
		return nil, 0
	}
	size := int64(int32(binary.BigEndian.Uint32(b.rest[atLength:]))) + atLength + 4
	if size <= atMagic || size > int64(len(b.rest)) {
		return nil, 0
	}
	rp := b.rp
	rp.RecordBatches = b.rest[:size:size]
	b.rest = b.rest[size:]
	first = int64(binary.BigEndian.Uint64(rp.RecordBatches))
	if raw := rp.RecordBatches; raw[atMagic] == 2 && len(raw) >= headerSize && raw[atAttributes+1]&controlBit != 0 {
		b.ended(int64(binary.BigEndian.Uint64(raw[atProducer:])), first)
	}
	return &rp, first
}

// ended notes the end of a producer's transaction at an offset, for the
// batches after it. A producer has one transaction at a time, so when an
// aborted one began before, this is its end; without this the producer's
// later messages would count as aborted too.
func (b *batches) ended(producer, at int64) {
	found := -1
	for i, a := range b.rp.AbortedTransactions {
		if a.ProducerID == producer && a.FirstOffset < at && (found < 0 || a.FirstOffset < b.rp.AbortedTransactions[found].FirstOffset) {
			found = i
		}
	}
	if found >= 0 {
		// A new slice: the answer given out still has the old one.
		b.rp.AbortedTransactions = slices.Concat(b.rp.AbortedTransactions[:found], b.rp.AbortedTransactions[found+1:])
	}
}
