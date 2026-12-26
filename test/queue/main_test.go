// Package queue joins the real pieces of a queue below kind: the real
// storage (internal/queue/bucket) on an in-memory object store with
// injected faults, the real HTTP handlers and clients of the queue API
// and of the dispatch routes, and the real dispatcher (the operator's
// QueueReconciler) on an envtest API server, with a stand-in for the Run
// controller. It tries to break the two promises: no acknowledged item is
// lost; no item has two runs in progress at once.
//
// Only envtest: no kubeconfig is ever read, no kind, no Docker.
package queue

import (
	"fmt"
	"os"
	"testing"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"runnel.stream/runnel/test/envtest"
)

// server is the one API server of this test binary; every test works in a
// namespace of its own.
var server *envtest.Server

func TestMain(m *testing.M) {
	log.SetLogger(logr.Discard())
	s, err := envtest.StartServer()
	if err != nil {
		fmt.Fprintln(os.Stderr, "envtest:", err)
		os.Exit(1)
	}
	server = s
	code := m.Run()
	if err := s.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, "envtest:", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}
