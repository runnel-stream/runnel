// Package soak is the stream of the soak run's source, test/progs/soaksrc,
// as a pure function of (seed, offset), and the line its digesting sink,
// test/progs/digest, writes at the end of its input: so that a test knows
// what the run must produce without reading the stream.
package soak

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"strconv"

	"k8s.io/apimachinery/pkg/api/resource"
)

// DefaultLine is soaksrc's default line length, the LF included.
const DefaultLine = 256

// Source is the stream soaksrc writes for a seed: lines of Line bytes, the
// last one an LF and the others lowercase letters drawn from a PCG seeded
// with (Seed, line number), so that any line can be made without the ones
// before it.
type Source struct {
	Seed uint64
	Line int // at least 2
}

// Fill fills p with the stream's bytes from offset off.
func (s Source) Fill(p []byte, off uint64) {
	l := uint64(s.Line)
	line := make([]byte, s.Line)
	n := off / l
	pos := off % l
	for len(p) > 0 {
		if pos == 0 && uint64(len(p)) >= l {
			s.line(p[:l], n)
			p = p[l:]
		} else {
			s.line(line, n)
			c := copy(p, line[pos:])
			p = p[c:]
			pos = 0
		}
		n++
	}
}

// line makes line number n into b, of Line bytes.
func (s Source) line(b []byte, n uint64) {
	var rng rand.PCG
	rng.Seed(s.Seed, n)
	var bits uint64
	var left int // letters still in bits
	last := len(b) - 1
	for i := range last {
		if left == 0 {
			// 26^13 < 2^64: thirteen letters per draw.
			bits, left = rng.Uint64(), 13
		}
		b[i] = 'a' + byte(bits%26)
		bits /= 26
		left--
	}
	b[last] = '\n'
}

// Digest is the hex SHA-256 of the stream's first n bytes.
func (s Source) Digest(n uint64) string {
	h := sha256.New()
	buf := make([]byte, 1<<20/s.Line*s.Line)
	for off := uint64(0); off < n; {
		b := buf[:min(uint64(len(buf)), n-off)]
		s.Fill(b, off)
		h.Write(b)
		off += uint64(len(b))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Digest is the hex SHA-256 of the first n bytes soaksrc writes for seed
// with its default line length.
func Digest(seed, n uint64) string {
	return Source{Seed: seed, Line: DefaultLine}.Digest(n)
}

// Quantity is a flag holding a byte count written as a Kubernetes quantity
// ("16Mi", "4Gi", "1048576").
type Quantity uint64

func (q *Quantity) String() string { return strconv.FormatUint(uint64(*q), 10) }

func (q *Quantity) Set(s string) error {
	v, err := resource.ParseQuantity(s)
	if err != nil {
		return err
	}
	n, ok := v.AsInt64()
	if !ok || n < 0 {
		return fmt.Errorf("%q is not a byte count", s)
	}
	*q = Quantity(n)
	return nil
}

// Result is the line digest writes at the end of an input of n bytes whose
// SHA-256 is hexDigest.
func Result(hexDigest string, n uint64) string {
	return fmt.Sprintf("%s %d\n", hexDigest, n)
}
