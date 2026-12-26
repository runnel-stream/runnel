package consolecli

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"

	"runnel.stream/runnel/internal/install"
	"runnel.stream/runnel/internal/names"
)

// Forwarder opens a connection to the console's loopback listener,
// typically a kube port-forward. Forward returns the local address
// (host:port) and a stop function that tears that connection down; stop
// may be called more than once.
type Forwarder interface {
	Forward(ctx context.Context) (localAddr string, stop func(), err error)
}

// Forward is one open port-forward.
type Forward struct {
	Addr string // the local address, host:port
	// Stop tears the forward down; it may be called more than once.
	Stop func()
	// Done is closed once the forward has ended: Stop was called, or the
	// connection to the pod was lost (the pod restarted, say). A client
	// that checks it before sending reopens instead of writing into a
	// forward that can no longer reach the console.
	Done <-chan struct{}
}

// Opener opens forwards that report their end; KubeForwarder is one.
type Opener interface {
	Open(ctx context.Context) (Forward, error)
}

// KubeForwarder port-forwards to a Ready console pod in
// names.SystemNamespace, pod port names.ConsoleUIPort. The listener there
// binds the pod's loopback only, so the forward goes to the pod, never to
// a Service. With App set it goes to another of Runnel's Deployments.
type KubeForwarder struct {
	Config *rest.Config
	// App is the app.kubernetes.io/name of the pods (their Deployment's
	// name, in deploy/base) and Port the pod port; empty: the console's.
	App  string
	Port int
	// Local says that the cluster is the one of `runnel up`, for the advice
	// in errors.
	Local bool
}

func podReady(p *corev1.Pod) bool {
	if p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// Forward opens a port-forward from a random port on 127.0.0.1.
func (f *KubeForwarder) Forward(ctx context.Context) (string, func(), error) {
	fw, err := f.Open(ctx)
	if err != nil {
		return "", nil, err
	}
	return fw.Addr, fw.Stop, nil
}

// Open is Forward that also reports when the forward ends: client-go's
// ForwardPorts returns when it is stopped or loses its connection to the
// pod (it closes that connection on any forwarding error).
func (f *KubeForwarder) Open(ctx context.Context) (Forward, error) {
	addr, stop, done, err := f.open(ctx)
	if err != nil {
		return Forward{}, err
	}
	return Forward{Addr: addr, Stop: stop, Done: done}, nil
}

func (f *KubeForwarder) open(ctx context.Context) (string, func(), <-chan struct{}, error) {
	ns, app, port := names.SystemNamespace, f.App, f.Port
	if app == "" {
		app, port = names.ConsoleName, names.ConsoleUIPort
	}
	what := strings.TrimPrefix(app, names.Product+"-")
	cs, err := kubernetes.NewForConfig(f.Config)
	if err != nil {
		return "", nil, nil, err
	}
	pods, err := cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: labels.SelectorFromSet(labels.Set{"app.kubernetes.io/name": app}).String()})
	if err != nil {
		return "", nil, nil, fmt.Errorf("list the %s's pods in %s: %w%s", what, ns, err, stoppedHint(f.Local))
	}
	var pod *corev1.Pod
	for i := range pods.Items {
		if podReady(&pods.Items[i]) {
			pod = &pods.Items[i]
			break
		}
	}
	if pod == nil {
		return "", nil, nil, fmt.Errorf("no ready %s pod in namespace %s: is Runnel installed (%s)?", what, ns, install.InstallCommand(f.Local))
	}
	rt, upgrader, err := spdy.RoundTripperFor(f.Config)
	if err != nil {
		return "", nil, nil, err
	}
	u := cs.CoreV1().RESTClient().Post().Resource("pods").Namespace(ns).Name(pod.Name).SubResource("portforward").URL()
	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: rt}, http.MethodPost, u)
	stopCh, readyCh := make(chan struct{}), make(chan struct{})
	pf, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"},
		[]string{"0:" + strconv.Itoa(port)}, stopCh, readyCh, io.Discard, io.Discard)
	if err != nil {
		return "", nil, nil, err
	}
	errCh := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		errCh <- pf.ForwardPorts()
		close(done)
	}()
	select {
	case <-readyCh:
	case err := <-errCh:
		return "", nil, nil, fmt.Errorf("port-forward to pod %s: %w", pod.Name, err)
	case <-ctx.Done():
		close(stopCh)
		return "", nil, nil, ctx.Err()
	}
	ports, err := pf.GetPorts()
	if err != nil || len(ports) == 0 {
		close(stopCh)
		return "", nil, nil, fmt.Errorf("port-forward to pod %s: no local port: %v", pod.Name, err)
	}
	var once sync.Once
	stop := func() { once.Do(func() { close(stopCh) }) }
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(int(ports[0].Local))), stop, done, nil
}
