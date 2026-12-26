package operator

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	"runnel.stream/runnel/internal/notify"
)

// removalCache records the informers a gatedStarter removes.
type removalCache struct {
	cache.Cache
	mu      sync.Mutex
	removed []client.Object
}

func (c *removalCache) RemoveInformer(_ context.Context, obj client.Object) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removed = append(c.removed, obj)
	return nil
}

func (c *removalCache) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.removed)
}

// starterManager is just enough of a manager for a gatedStarter: its
// cache and a logger whose lines are kept.
type starterManager struct {
	ctrl.Manager
	cache *removalCache
	mu    sync.Mutex
	lines []string
}

func (m *starterManager) GetCache() cache.Cache { return m.cache }

func (m *starterManager) GetLogger() logr.Logger {
	return funcr.New(func(prefix, args string) {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.lines = append(m.lines, args)
	}, funcr.Options{})
}

func (m *starterManager) log() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return strings.Join(m.lines, "\n")
}

// failOnce runs s, whose controller never starts, until one start failed.
func failOnce(t *testing.T, s *gatedStarter) {
	t.Helper()
	s.servable = func(context.Context) string { return "" }
	s.build = func(ctrl.Manager) (controller.Controller, error) { return nil, errors.New("no start") }
	s.every = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Start(ctx) }()
	require.Eventually(t, func() bool { return s.failed.Load() >= 1 }, waitTimeout, waitTick)
	cancel()
	<-done
}

// TestDeliveryStarterRemovesNoInformer: a failed start of the delivery
// controller removes no informer (the Notifier informer is the Notifier
// controller's, the Run informer the Run controller's), and its lines say
// controller=delivery; the Notifier controller's failed start removes its
// own informer.
func TestDeliveryStarterRemovesNoInformer(t *testing.T) {
	m := &starterManager{cache: &removalCache{}}
	d := (&DeliveryReconciler{Notify: notify.NewClient(notify.Options{})}).starter(m)
	failOnce(t, d)
	require.Zero(t, m.cache.count(), "the delivery starter removed an informer")
	require.Contains(t, m.log(), `"controller"="delivery"`)
	require.NotContains(t, m.log(), `"controller"="notifier"`)

	m = &starterManager{cache: &removalCache{}}
	n := (&NotifierReconciler{}).starter(m)
	failOnce(t, n)
	require.Equal(t, 1, m.cache.count())
	require.Contains(t, m.log(), `"controller"="notifier"`)
}
