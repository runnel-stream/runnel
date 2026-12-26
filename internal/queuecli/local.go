package queuecli

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"

	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/local"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pki"
	"runnel.stream/runnel/internal/queueapi"
)

// accessGuide is where a user reads how to make the service account.
const accessGuide = `"Access" in docs/guide/queues.md`

// caTimeout bounds one read of the coordinator's CA bundle, and
// forwardTimeout one opening of the port-forward.
const (
	caTimeout      = 30 * time.Second
	forwardTimeout = 30 * time.Second
)

// newForwarder port-forwards to a ready coordinator pod of the local cluster.
func newForwarder(cfg *rest.Config) consolecli.Opener {
	return &consolecli.KubeForwarder{Config: cfg, App: names.CoordinatorName, Port: names.APIPort, Local: true}
}

// resolveLocal is the target of --local: the coordinator of the cluster of
// `runnel up`, through a port-forward that main closes, with tokens minted
// for the service account c names. Only the local cluster's kubeconfig is
// read, and nothing is asked of a cluster before the guard has accepted it.
func (s *sys) resolveLocal(ctx context.Context, c *connFlags) (*target, error) {
	cluster, err := (&local.ClusterFlags{Local: true}).Target()
	if err != nil {
		return nil, &exitError{exitFailed, err.Error()}
	}
	cfg, err := cluster.RESTConfig()
	if err != nil {
		return nil, &exitError{exitFailed, err.Error()}
	}
	consolecli.QuietClientGo()
	cfg.WarningHandler = rest.NoWarnings{}
	core, err := corev1client.NewForConfig(cfg)
	if err != nil {
		return nil, &exitError{exitFailed, err.Error()}
	}
	m := s.minterOf(ctx, core, c.namespace, c.serviceAccount)
	if _, err := m.token(); err != nil {
		return nil, unreachablef("minting a token for the service account %s/%s of the local cluster: %v; how to make the account and give it a queue role: %s",
			c.namespace, c.serviceAccount, err, accessGuide)
	}
	// Read again for every connection, as --ca-file is.
	tlsConfig := func() (*tls.Config, error) {
		cctx, cancel := context.WithTimeout(ctx, caTimeout)
		defer cancel()
		cm, err := core.ConfigMaps(names.SystemNamespace).Get(cctx, names.CABundleConfigMap, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("reading the coordinator's CA from the ConfigMap %s/%s: %w", names.SystemNamespace, names.CABundleConfigMap, err)
		}
		pool, err := pki.Pool([]byte(cm.Data[names.CABundleKey]))
		if err != nil {
			return nil, fmt.Errorf("the coordinator's CA in the ConfigMap %s/%s: %w", names.SystemNamespace, names.CABundleConfigMap, err)
		}
		return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool, ServerName: names.CoordinatorServerName}, nil
	}
	if _, err := tlsConfig(); err != nil {
		return nil, unreachablef("%v", err)
	}
	tn := &tunnel{opener: s.forwarder(cfg)}
	addr, err := tn.addr(ctx)
	if err != nil {
		return nil, unreachablef("connecting to the coordinator of the local cluster: %v", err)
	}
	s.tunnel = tn
	hc := queueapi.HTTPClient(tlsConfig)
	hc.Transport.(*http.Transport).DialTLSContext = tn.dialer(tlsConfig)
	return &target{baseURL: "https://" + addr, namespace: c.namespace, token: m.token, tlsConfig: tlsConfig, http: hc}, nil
}

// tunnel is the port-forward to the coordinator, opened again when it has
// ended: a push that waits outlives the coordinator's pod.
type tunnel struct {
	opener consolecli.Opener

	mu     sync.Mutex
	open   bool
	closed bool
	fw     consolecli.Forward
}

// addr is the local address of a live forward, opening one when there is
// none.
func (tn *tunnel) addr(ctx context.Context) (string, error) {
	tn.mu.Lock()
	defer tn.mu.Unlock()
	if tn.closed {
		return "", net.ErrClosed
	}
	if tn.open {
		select {
		case <-tn.fw.Done:
			tn.stop()
		default:
			return tn.fw.Addr, nil
		}
	}
	ctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	fw, err := tn.opener.Open(ctx)
	if err != nil {
		return "", err
	}
	tn.fw, tn.open = fw, true
	return fw.Addr, nil
}

// dialer connects through the forward, whatever address it is asked for.
// A forward that does not connect is given up.
func (tn *tunnel) dialer(tlsConfig func() (*tls.Config, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, _ string) (net.Conn, error) {
		cfg, err := tlsConfig()
		if err != nil {
			return nil, err
		}
		addr, err := tn.addr(ctx)
		if err != nil {
			return nil, err
		}
		conn, err := (&tls.Dialer{Config: cfg}).DialContext(ctx, network, addr)
		if err != nil {
			tn.giveUp(addr)
			return nil, err
		}
		return conn, nil
	}
}

// giveUp stops the forward at addr, if it is still the current one.
func (tn *tunnel) giveUp(addr string) {
	tn.mu.Lock()
	defer tn.mu.Unlock()
	if tn.open && tn.fw.Addr == addr {
		tn.stop()
	}
}

// stop ends the current forward; tn.mu is held.
func (tn *tunnel) stop() {
	if tn.open {
		tn.fw.Stop()
		tn.open = false
	}
}

// close ends the forward for good.
func (tn *tunnel) close() {
	tn.mu.Lock()
	defer tn.mu.Unlock()
	tn.stop()
	tn.closed = true
}
