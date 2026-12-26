// Package nsmeter hands out one OpenTelemetry meter per Kubernetes
// namespace. Every instrument labelled with a namespace is created on its
// namespace's meter, so that the metrics SDK's series limit per instrument
// is a budget of that namespace: one namespace with too many series
// overflows only its own. It imports the OpenTelemetry API only.
package nsmeter

import (
	"sync"

	"go.opentelemetry.io/otel/metric"

	"runnel.stream/runnel/internal/names"
)

// Meters hands out one meter per namespace, on the scope
// names.MeterScopeNamespacePrefix + namespace. Meters are kept for the life
// of the process: the set of namespaces is the cluster administrator's.
type Meters struct {
	mp metric.MeterProvider

	mu     sync.Mutex
	meters map[string]metric.Meter
}

// New returns the Meters of mp.
func New(mp metric.MeterProvider) *Meters {
	return &Meters{mp: mp, meters: map[string]metric.Meter{}}
}

// For returns namespace's meter, the same one for the same namespace. It is
// safe for concurrent use.
func (m *Meters) For(namespace string) metric.Meter {
	m.mu.Lock()
	defer m.mu.Unlock()
	if mt, ok := m.meters[namespace]; ok {
		return mt
	}
	mt := m.mp.Meter(names.MeterScopeNamespacePrefix + namespace)
	m.meters[namespace] = mt
	return mt
}
