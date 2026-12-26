package stream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// Successor is the content of a successor key (SuccessorKey): what came
// after one epoch of a stream, either the start of the next epoch or the
// seal of the stream. Nothing follows an epoch but what its successor key
// says.
type Successor struct {
	Sealed bool
	Epoch  int    // a start: the epoch that follows
	At     uint64 // a start: its offset
	Length uint64 // a seal: the stream's length
	CRC    uint32 // a seal: its CRC-32C
}

// StartSuccessor is the successor saying that epoch starts at offset at.
func StartSuccessor(epoch int, at uint64) Successor {
	return Successor{Epoch: epoch, At: at}
}

// SealSuccessor is the successor saying that the stream is sealed at
// length bytes whose CRC-32C is crc.
func SealSuccessor(length uint64, crc uint32) Successor {
	return Successor{Sealed: true, Length: length, CRC: crc}
}

// Encode returns the body of a successor key: one line, "start <epoch>
// <offset>\n" or "sealed <bytes> <crc32c as %08x>\n". Each meaning has
// exactly one encoding, so equal content is a comparison of bytes.
func (s Successor) Encode() []byte {
	if s.Sealed {
		return fmt.Appendf(nil, "sealed %d %08x\n", s.Length, s.CRC)
	}
	return fmt.Appendf(nil, "start %d %d\n", s.Epoch, s.At)
}

// ParseSuccessor decodes the body of a successor key. It is strict: a body
// that is not exactly the encoding of what it parses to (leading zeros,
// extra spaces, upper-case hex, a missing newline) is an error, as is a
// start of an epoch below 1.
func ParseSuccessor(data []byte) (Successor, error) {
	bad := func() (Successor, error) {
		return Successor{}, fmt.Errorf("stream: malformed successor %q", data)
	}
	line, ok := strings.CutSuffix(string(data), "\n")
	if !ok {
		return bad()
	}
	f := strings.Split(line, " ")
	if len(f) != 3 {
		return bad()
	}
	var s Successor
	switch f[0] {
	case "start":
		epoch, err := strconv.Atoi(f[1])
		if err != nil || epoch < 1 {
			return bad()
		}
		at, err := strconv.ParseUint(f[2], 10, 64)
		if err != nil {
			return bad()
		}
		s = StartSuccessor(epoch, at)
	case "sealed":
		length, err := strconv.ParseUint(f[1], 10, 64)
		if err != nil {
			return bad()
		}
		crc, err := strconv.ParseUint(f[2], 16, 32)
		if err != nil {
			return bad()
		}
		s = SealSuccessor(length, uint32(crc))
	default:
		return bad()
	}
	if !bytes.Equal(s.Encode(), data) {
		return bad()
	}
	return s, nil
}

// readSuccessor returns what pred's key says, found=false when objs (a
// listing of the port) does not hold the key. It never writes.
func readSuccessor(ctx context.Context, s objstore.Store, prefix string, k Key, objs []objstore.ObjectInfo, pred int) (got Successor, found bool, err error) {
	key := SuccessorKey(prefix, k, pred)
	if !slices.ContainsFunc(objs, func(o objstore.ObjectInfo) bool { return o.Key == key }) {
		return Successor{}, false, nil
	}
	data, _, err := s.Get(ctx, key)
	if err != nil {
		return Successor{}, false, fmt.Errorf("stream: read %s: %w", key, err)
	}
	if got, err = ParseSuccessor(data); err != nil {
		return Successor{}, false, fmt.Errorf("stream: %s: %w", key, err)
	}
	return got, true, nil
}

// String describes s for errors: "the start of epoch N at A" or "the seal
// at L bytes, crc C".
func (s Successor) String() string {
	if s.Sealed {
		return fmt.Sprintf("the seal at %d bytes, crc %08x", s.Length, s.CRC)
	}
	return fmt.Sprintf("the start of epoch %d at %d", s.Epoch, s.At)
}

// claimSuccessor creates the successor key of pred saying want, and returns
// what the key says once it exists: want when it was created (or an
// earlier try of the same content landed), else what another writer put
// there first. It is not written through putObject: losing the key is an
// ordinary outcome and never fences the Log. Any other failure, a failed
// read of the existing key and a body that does not parse are retried with
// putObject's backoff until ctx ends, then returned: the key may exist and
// say anything, so the caller stays pending. The caller holds the write
// token, not l.mu.
func (l *Log) claimSuccessor(ctx context.Context, pred int, want Successor) (got Successor, err error) {
	key := SuccessorKey(l.prefix, l.key, pred)
	data := want.Encode()
	crc := wire.CRC32C(data)
	delay := initialBackoff
	for {
		err := l.store.PutIfAbsent(ctx, key, data, crc)
		if err == nil {
			return want, nil
		}
		if errors.Is(err, objstore.ErrExists) {
			body, _, gerr := l.store.Get(ctx, key)
			if gerr == nil {
				got, perr := ParseSuccessor(body)
				if perr == nil {
					return got, nil
				}
				err = fmt.Errorf("%s: %w", key, perr)
			} else {
				err = fmt.Errorf("read %s: %w", key, gerr)
			}
		}
		if cerr := ctx.Err(); cerr != nil {
			return Successor{}, fmt.Errorf("stream: successor of epoch %d: %s: %w (last error: %v)", pred, key, cerr, err)
		}
		if serr := l.opts.Sleep(ctx, delay); serr != nil {
			return Successor{}, fmt.Errorf("stream: successor of epoch %d: %s: %w (last error: %v)", pred, key, serr, err)
		}
		delay = min(delay*2, maxBackoff)
	}
}

// completeStart completes m, a start that pred's successor key announces
// and whose writer may have died before its marker: it lists the port and
// writes m's marker, the same conditional create m's own writer would have
// made, only when the listing holds no sealed.json, its newest epoch is
// still pred and m's marker is not in it. Otherwise it writes nothing: a
// key whose predecessor is no longer the newest epoch is never completed.
// A failure is returned; the caller stays pending. The caller holds the
// write token, not l.mu.
func (l *Log) completeStart(ctx context.Context, pred int, m Successor) error {
	what := fmt.Sprintf("stream: completing the start of epoch %d at %d after epoch %d", m.Epoch, m.At, pred)
	objs, err := l.store.List(ctx, PortPrefix(l.prefix, l.key))
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	l.mu.Lock()
	known := l.knownStartLocked()
	l.mu.Unlock()
	ix, _, err := l.view(ctx, objs, known)
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	sealed, marker := SealedKey(l.prefix, l.key), EpochKey(l.prefix, l.key, m.Epoch, m.At)
	if ix.MaxEpoch != pred || slices.ContainsFunc(objs, func(o objstore.ObjectInfo) bool { return o.Key == sealed || o.Key == marker }) {
		return nil
	}
	if err := l.putObject(ctx, marker, nil); err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	return nil
}

// settleHeld settles p, the Log's pending start, by reading the store; the
// only thing it may write is the missing marker of a start that p.pred's
// successor key says happened. applied reports whether p was applied (its
// marker is in the store, or the key holds exactly p); otherwise p is
// dropped and the view of a fresh listing adopted (or the Log fenced, as
// Refresh fences it, which is returned). A failed read or write leaves p
// pending and is returned. The caller holds the write token, not l.mu.
func (l *Log) settleHeld(ctx context.Context, p epochStart) (applied bool, err error) {
	what := fmt.Sprintf("stream: settling the start of epoch %d at %d", p.epoch, p.at)
	port := PortPrefix(l.prefix, l.key)
	objs, err := l.store.List(ctx, port)
	if err != nil {
		return false, fmt.Errorf("%s: %w", what, err)
	}
	marker := EpochKey(l.prefix, l.key, p.epoch, p.at)
	if slices.ContainsFunc(objs, func(o objstore.ObjectInfo) bool { return o.Key == marker }) {
		l.applyPendingStart(p) // it landed
		return true, nil
	}
	got, found, err := readSuccessor(ctx, l.store, l.prefix, l.key, objs, p.pred)
	if err != nil {
		return false, fmt.Errorf("%s: %w", what, err)
	}
	switch {
	case found && got == StartSuccessor(p.epoch, p.at):
		// The key decided for p; only its record is missing.
		if err := l.putObject(ctx, marker, nil); err != nil {
			return false, fmt.Errorf("%s: %w", what, err)
		}
		l.applyPendingStart(p)
		return true, nil
	case found && !got.Sealed:
		if err := l.completeStart(ctx, p.pred, got); err != nil {
			return false, err
		}
		if objs, err = l.store.List(ctx, port); err != nil {
			return false, fmt.Errorf("%s: %w", what, err)
		}
	}
	// p did not happen (the key says something else) or never will (there
	// is no key, and a key that lands late is completed by whoever next
	// follows p.pred). It is dropped and the view just listed adopted at
	// once, as Refresh would adopt it: until now p clamped Release, and
	// keeping the old view after dropping it would let a Release rise past
	// where the store differs from it.
	l.mu.Lock()
	known := l.knownStartLocked()
	l.mu.Unlock()
	ix, _, err := l.view(ctx, objs, known)
	if err != nil {
		return false, fmt.Errorf("%s: %w", what, err)
	}
	sealed, err := readSealed(ctx, l.store, l.prefix, l.key, objs, ix)
	if err != nil {
		return false, fmt.Errorf("%s: %w", what, err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.startPending = nil
	if !l.refreshableLocked() {
		return false, nil // closed meanwhile
	}
	return false, l.adoptLocked(ix, sealed)
}

// sealLost ends a pending seal of epoch whose successor key holds got, not
// want: a start of a newer epoch, which is completed if it needs it and
// refuses the seal, or a seal with other values, which fences the Log.
// Either way the Log is fenced and nothing is released; a failure to
// complete the start leaves the seal pending (its retry meets the same
// key). The caller holds the write token, not l.mu.
func (l *Log) sealLost(ctx context.Context, epoch int, want, got Successor) error {
	var err error
	if got.Sealed {
		err = fmt.Errorf("%w: %s holds %s, this seal is %s",
			ErrFenced, SuccessorKey(l.prefix, l.key, epoch), got, want)
	} else {
		if cerr := l.completeStart(ctx, epoch, got); cerr != nil {
			return cerr // pending
		}
		// The same text as the listing's refusal (sealedBody).
		err = fmt.Errorf("%w: seal of epoch %d of %s/%s is refused: epoch %d started in the store (%w)",
			ErrSealRefused, epoch, l.key.Node, l.key.Port, got.Epoch, ErrFenced)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.fenced, l.sealPending = true, false
	l.notifyLocked()
	return err
}
