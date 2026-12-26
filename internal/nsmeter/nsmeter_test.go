package nsmeter

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"runnel.stream/runnel/internal/names"
)

// scopes is a MeterProvider that records the scopes asked for.
type scopes struct {
	noop.MeterProvider
	mu   sync.Mutex
	seen []string
}

func (s *scopes) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	s.mu.Lock()
	s.seen = append(s.seen, name)
	s.mu.Unlock()
	return s.MeterProvider.Meter(name, opts...)
}

func TestOneMeterPerNamespace(t *testing.T) {
	mp := &scopes{}
	m := New(mp)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, ns := range []string{"a", "b", "a"} {
				require.NotNil(t, m.For(ns))
			}
		}()
	}
	wg.Wait()
	require.ElementsMatch(t, []string{names.MeterScopeNamespacePrefix + "a", names.MeterScopeNamespacePrefix + "b"}, mp.seen)
}
