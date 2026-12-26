package telemetry

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"math/rand/v2"
	"sync"

	"go.opentelemetry.io/otel/trace"

	"runnel.stream/runnel/internal/tracing"
)

// idGenerator gives a span the ids tracing.Emit chose for it (tracing.IDs
// of the start context), and random ids to every other span.
type idGenerator struct {
	mu  sync.Mutex
	rnd *rand.ChaCha8
}

func newIDGenerator() *idGenerator {
	var seed [32]byte
	_, _ = crand.Read(seed[:])
	return &idGenerator{rnd: rand.NewChaCha8(seed)}
}

// NewIDs is asked for a root span's ids.
func (g *idGenerator) NewIDs(ctx context.Context) (trace.TraceID, trace.SpanID) {
	if t, s, ok := tracing.IDs(ctx); ok {
		return t, s
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	var t trace.TraceID
	for !t.IsValid() {
		binary.BigEndian.PutUint64(t[:8], g.rnd.Uint64())
		binary.BigEndian.PutUint64(t[8:], g.rnd.Uint64())
	}
	return t, g.spanIDLocked()
}

// NewSpanID is asked for the id of a span under a parent.
func (g *idGenerator) NewSpanID(ctx context.Context, _ trace.TraceID) trace.SpanID {
	if _, s, ok := tracing.IDs(ctx); ok {
		return s
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.spanIDLocked()
}

func (g *idGenerator) spanIDLocked() trace.SpanID {
	var s trace.SpanID
	for !s.IsValid() {
		binary.BigEndian.PutUint64(s[:], g.rnd.Uint64())
	}
	return s
}
