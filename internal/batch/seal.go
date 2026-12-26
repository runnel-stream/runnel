package batch

import (
	"context"
	"errors"
	"fmt"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// sealedKey is the key of the port's sealed.json, as for any stream.
func (o *Output) sealedKey() string { return stream.SealedKey(o.k.Prefix, o.streamKey()) }

// Seal writes port's sealed.json, in the format and at the key of an
// ordinary stream's: the released length and the CRC-32C of the whole
// released stream, which is the newest release record's running checksum
// (the CRC of the empty stream for an empty one). It reads nothing: on a
// port o already knows sealed (from OpenOutput or an earlier Seal) it only
// compares. Repeating it is success; a sealed.json with other values is an
// error. Afterwards o reports Sealed and reads at the end return
// stream.ErrEOF.
func Seal(ctx context.Context, s objstore.Store, k Key, port string, o *Output) error {
	if k != o.k || port != o.port {
		return fmt.Errorf("batch: seal %s/%s with the output of %s/%s", k.Node, port, o.k.Node, o.port)
	}
	key := o.sealedKey()
	o.mu.Lock()
	if err := o.broken; err != nil {
		o.mu.Unlock()
		return err
	}
	end, crc := o.end, o.crc
	sealed, sealLen, sealCRC := o.sealed, o.sealLen, o.sealCRC
	o.mu.Unlock()
	if sealed {
		return sameMarker(key, sealLen, sealCRC, end, crc)
	}
	body, err := stream.SealedMarker(end, crc)
	if err != nil {
		return err
	}
	switch err := s.PutIfAbsent(ctx, key, body, wire.CRC32C(body)); {
	case errors.Is(err, objstore.ErrExists):
		data, _, err := s.Get(ctx, key)
		if err != nil {
			return fmt.Errorf("batch: read %s: %w", key, err)
		}
		length, got, err := stream.ParseSealedMarker(data)
		if err != nil {
			return fmt.Errorf("batch: %s: %w", key, err)
		}
		if err := sameMarker(key, length, got, end, crc); err != nil {
			return err
		}
	case err != nil:
		return fmt.Errorf("batch: write %s: %w", key, err)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.sealed, o.sealLen, o.sealCRC = true, end, crc
	o.notifyLocked()
	return nil
}

// sameMarker reports an error unless the marker at key records the
// released output's length and checksum.
func sameMarker(key string, length uint64, crc uint32, end uint64, want uint32) error {
	if length != end || crc != want {
		return fmt.Errorf("batch: %s records %d bytes, crc32c %08x; the released output is %d bytes, crc32c %08x: %w", key, length, crc, end, want, ErrConflict)
	}
	return nil
}
