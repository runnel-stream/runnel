package queuecli

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/clientcmd"

	"runnel.stream/runnel/internal/names"
)

// envQueueToken is the variable that may hold a token for the coordinator.
const envQueueToken = names.EnvPrefix + "QUEUE_TOKEN"

// Minted tokens: how long they live, how long before their end a new one is
// minted, and how long one TokenRequest may take.
const (
	mintLifetime = 10 * time.Minute
	mintMargin   = 2 * time.Minute
	mintTimeout  = 30 * time.Second
)

// connFlags are the connection flags every command takes.
type connFlags struct {
	namespace, coordinator, caFile, serverName, tokenFile string
	kubeconfig, context, serviceAccount                   string
	local                                                 bool
}

func (c *connFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&c.namespace, "namespace", "", "the queue's namespace")
	fs.StringVar(&c.coordinator, "coordinator", "", "the coordinator's URL")
	fs.StringVar(&c.caFile, "ca-file", "", "the CA bundle of the coordinator's certificate")
	fs.StringVar(&c.serverName, "server-name", "", "the name in the coordinator's certificate")
	fs.StringVar(&c.tokenFile, "token-file", "", "a file holding a token for the coordinator")
	fs.StringVar(&c.kubeconfig, "kubeconfig", "", "the kubeconfig to mint a token through")
	fs.StringVar(&c.context, "context", "", "the context of --kubeconfig to use")
	fs.StringVar(&c.serviceAccount, "service-account", "", "the service account to mint a token for")
	fs.BoolVar(&c.local, "local", false, "use the local cluster of runnel up")
}

// check decides the usage errors that follow from the flags alone, before
// any file is opened.
func (c *connFlags) check() error {
	if c.local {
		return c.checkLocal()
	}
	if (c.kubeconfig == "") != (c.context == "") {
		return usagef("--kubeconfig and --context go together: the tool uses only the context you name, of the file you name")
	}
	if c.kubeconfig != "" && c.serviceAccount == "" {
		return usagef("--kubeconfig and --context mint a token for a service account: give --service-account")
	}
	if c.serviceAccount != "" && c.kubeconfig == "" {
		return usagef("--service-account needs --kubeconfig and --context to mint its token")
	}
	if c.tokenFile != "" && c.kubeconfig != "" {
		return usagef("--token-file and --kubeconfig both give a token: give one of them")
	}
	return nil
}

// checkLocal is check with --local, which gives everything but the
// namespace and the service account.
func (c *connFlags) checkLocal() error {
	switch {
	case c.kubeconfig != "" || c.context != "" || c.coordinator != "":
		return usagef("--local cannot be combined with --kubeconfig, --context or --coordinator")
	case c.caFile != "" || c.serverName != "":
		return usagef("--local gives the coordinator's CA and name: leave out --ca-file and --server-name")
	case c.tokenFile != "":
		return usagef("--local mints a token for --service-account: leave out --token-file")
	case c.serviceAccount == "":
		return usagef("--local mints a token for a service account of the queue's namespace: give --service-account; how to make one and give it a queue role: %s", accessGuide)
	case c.namespace == "":
		return usagef("no namespace: give --namespace, the queue's namespace")
	}
	return nil
}

// explicit reports whether a flag names the coordinator or the caller;
// --namespace alone does not.
func (c *connFlags) explicit() bool {
	return c.coordinator != "" || c.caFile != "" || c.serverName != "" || c.tokenFile != "" ||
		c.kubeconfig != "" || c.context != "" || c.serviceAccount != ""
}

// target is where the coordinator is and who the caller is.
type target struct {
	baseURL   string
	namespace string
	token     func() (string, error)
	// fixedToken: the token comes from the environment and cannot change,
	// so a refusal of it is final; a token file (read again for every
	// request) or a minted token may be renewed.
	fixedToken bool
	tlsConfig  func() (*tls.Config, error) // nil for http
	// http, when set, reaches baseURL in place of a client of tlsConfig.
	http *http.Client
}

// resolve finds the coordinator and the caller: from the flags, or, inside a
// pod and without such flags, from the pod. It never reads a kubeconfig
// other than the one --kubeconfig names, and never acts on any context but
// the one --context names; --local names the local cluster's (resolveLocal).
func (s *sys) resolve(ctx context.Context, c *connFlags) (*target, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	if c.local {
		return s.resolveLocal(ctx, c)
	}
	podToken := filepath.Join(s.root, filepath.FromSlash(names.TokenFile))
	if !c.explicit() && s.exists(podToken) {
		return s.inPod(podToken, c.namespace)
	}
	if c.coordinator == "" {
		return nil, usagef("no coordinator: give --coordinator URL (from a workstation, a port forward to the coordinator's port %d), or run inside a pipeline's pod", names.APIPort)
	}
	u, err := url.Parse(c.coordinator)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, usagef("--coordinator %q: not an http or https URL", c.coordinator)
	}
	if u.Scheme == "http" && (c.caFile != "" || c.serverName != "") {
		return nil, usagef("--ca-file and --server-name are for an https --coordinator")
	}
	if c.namespace == "" {
		return nil, usagef("no namespace: give --namespace, the queue's namespace")
	}
	if u.Scheme == "http" && !loopback(u.Hostname()) {
		fmt.Fprintf(s.stderr, "runnel: warning: --coordinator %s is plain http off this machine: the token is sent unencrypted\n", clean(c.coordinator, maxPrinted))
	}
	t := &target{baseURL: c.coordinator, namespace: c.namespace}
	if u.Scheme == "https" {
		if c.caFile != "" {
			if _, err := s.caPool(c.caFile); err != nil {
				return nil, usagef("--ca-file: %v", err)
			}
		}
		t.tlsConfig = s.tlsConfig(c.caFile, c.serverName)
	}
	switch {
	case c.tokenFile != "":
		if _, err := s.readToken(c.tokenFile); err != nil {
			return nil, usagef("--token-file: %v", err)
		}
		f := c.tokenFile
		t.token = func() (string, error) { return s.readToken(f) }
	case c.kubeconfig != "":
		m, err := s.newMinter(ctx, c.kubeconfig, c.context, c.namespace, c.serviceAccount)
		if err != nil {
			return nil, err
		}
		if _, err := m.token(); err != nil {
			return nil, unreachablef("minting a token for the service account %s/%s through the context %q: %v", c.namespace, c.serviceAccount, c.context, err)
		}
		t.token = m.token
	default:
		tok := strings.TrimSpace(s.getenv(envQueueToken))
		if tok == "" {
			return nil, usagef("no token: give --token-file F, set %s, or give --kubeconfig F --context C --service-account SA", envQueueToken)
		}
		t.token = func() (string, error) { return tok, nil }
		t.fixedToken = true
	}
	return t, nil
}

// inPod is the target of a pipeline's pod: the token the operator mounts
// for the shim, read again for every request since it rotates, the
// coordinator the shim is told of, and the namespace the token names
// unless namespace overrides it.
func (s *sys) inPod(tokenFile, namespace string) (*target, error) {
	tok, err := s.readToken(tokenFile)
	if err != nil {
		return nil, unreachablef("inside a pod: %v", err)
	}
	if namespace == "" {
		if namespace, err = tokenNamespace(tok); err != nil {
			return nil, unreachablef("inside a pod: the token at %s: %v", tokenFile, err)
		}
	}
	t := &target{namespace: namespace, token: func() (string, error) { return s.readToken(tokenFile) }}
	port := strconv.Itoa(names.APIPort)
	if ca := s.getenv(names.EnvCAFile); ca != "" {
		sn := s.getenv(names.EnvServerName)
		if sn == "" {
			return nil, unreachablef("inside a pod: %s is set but %s is not", names.EnvCAFile, names.EnvServerName)
		}
		t.baseURL = "https://" + net.JoinHostPort(sn, port)
		t.tlsConfig = s.tlsConfig(ca, sn)
		return t, nil
	}
	host := addrHost(s.getenv(names.EnvCoordinatorAddr))
	if host == "" {
		return nil, unreachablef("inside a pod: %s is not set", names.EnvCoordinatorAddr)
	}
	t.baseURL = "http://" + net.JoinHostPort(host, port)
	return t, nil
}

// loopback reports whether host is this machine.
func loopback(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// addrHost is the host of an address host:port, or of a URL.
func addrHost(addr string) string {
	addr = strings.TrimSpace(addr)
	if strings.Contains(addr, "://") {
		if u, err := url.Parse(addr); err == nil {
			return u.Hostname()
		}
		return ""
	}
	if h, _, err := net.SplitHostPort(addr); err == nil {
		return h
	}
	return strings.Trim(addr, "[]")
}

// tokenNamespace is the namespace a service-account token names. The token
// is not verified here (the coordinator does that); its claims only tell
// which namespace the caller is in.
func tokenNamespace(tok string) (string, error) {
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return "", errors.New("not a JWT")
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return "", fmt.Errorf("its claims: %w", err)
	}
	var claims struct {
		Kubernetes struct {
			Namespace string `json:"namespace"`
		} `json:"kubernetes.io"`
		Sub string `json:"sub"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return "", fmt.Errorf("its claims: %w", err)
	}
	if ns := claims.Kubernetes.Namespace; ns != "" {
		return ns, nil
	}
	const prefix = "system:serviceaccount:"
	if rest, ok := strings.CutPrefix(claims.Sub, prefix); ok {
		if ns, name, ok := strings.Cut(rest, ":"); ok && ns != "" && name != "" {
			return ns, nil
		}
	}
	return "", errors.New("its claims name no namespace: give --namespace")
}

// readToken reads a token file.
func (s *sys) readToken(path string) (string, error) {
	b, err := s.readFile(path)
	if err != nil {
		return "", err
	}
	tok := string(bytes.TrimSpace(b))
	if tok == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return tok, nil
}

// caPool reads a CA bundle.
func (s *sys) caPool(path string) (*x509.CertPool, error) {
	b, err := s.readFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b) {
		return nil, fmt.Errorf("%s holds no PEM certificate", path)
	}
	return pool, nil
}

// tlsConfig is the TLS configuration of every new connection: the bundle
// at caFile, read again each time so that a renewed bundle is picked up
// (empty: the system's roots), and serverName (empty: the URL's host).
func (s *sys) tlsConfig(caFile, serverName string) func() (*tls.Config, error) {
	return func() (*tls.Config, error) {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: serverName}
		if caFile != "" {
			pool, err := s.caPool(caFile)
			if err != nil {
				return nil, err
			}
			cfg.RootCAs = pool
		}
		return cfg, nil
	}
}

// minter mints tokens for the coordinator's audience for one service
// account, and mints a new one before the last ends.
type minter struct {
	ctx    context.Context // the command's: a TokenRequest ends with it
	clock  clock
	tokens corev1client.ServiceAccountInterface
	sa     string

	mu  sync.Mutex
	tok string
	end time.Time
}

// newMinter builds a minter from the file kubeconfig and its context
// contextName only: the file is read by itself, never merged with another,
// and its current context is ignored.
func (s *sys) newMinter(ctx context.Context, kubeconfig, contextName, namespace, sa string) (*minter, error) {
	raw, err := s.readFile(kubeconfig)
	if err != nil {
		return nil, usagef("--kubeconfig: %v", err)
	}
	cfg, err := clientcmd.Load(raw)
	if err != nil {
		return nil, usagef("--kubeconfig %s: %v", kubeconfig, err)
	}
	for _, c := range cfg.Clusters {
		c.LocationOfOrigin = kubeconfig
	}
	for _, a := range cfg.AuthInfos {
		a.LocationOfOrigin = kubeconfig
	}
	if err := clientcmd.ResolveLocalPaths(cfg); err != nil {
		return nil, usagef("--kubeconfig %s: %v", kubeconfig, err)
	}
	if _, ok := cfg.Contexts[contextName]; !ok {
		return nil, usagef("--kubeconfig %s has no context %q", kubeconfig, contextName)
	}
	cfg.CurrentContext = contextName
	rc, err := clientcmd.NewNonInteractiveClientConfig(*cfg, contextName, &clientcmd.ConfigOverrides{}, nil).ClientConfig()
	if err != nil {
		return nil, usagef("--kubeconfig %s, context %q: %v", kubeconfig, contextName, err)
	}
	core, err := corev1client.NewForConfig(rc)
	if err != nil {
		return nil, usagef("--kubeconfig %s, context %q: %v", kubeconfig, contextName, err)
	}
	return s.minterOf(ctx, core, namespace, sa), nil
}

// minterOf is a minter through core.
func (s *sys) minterOf(ctx context.Context, core corev1client.CoreV1Interface, namespace, sa string) *minter {
	return &minter{ctx: ctx, clock: s.clock, tokens: core.ServiceAccounts(namespace), sa: sa}
}

// token returns the current token, minting a new one when it is near its
// end.
func (m *minter) token() (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.tok != "" && m.clock.Now().Before(m.end.Add(-mintMargin)) {
		return m.tok, nil
	}
	ctx, cancel := context.WithTimeout(m.ctx, mintTimeout)
	defer cancel()
	secs := int64(mintLifetime / time.Second)
	start := m.clock.Now()
	tr, err := m.tokens.CreateToken(ctx, m.sa, &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{Audiences: []string{names.TokenAudience}, ExpirationSeconds: &secs},
	}, metav1.CreateOptions{})
	if err != nil {
		return "", err
	}
	if tr.Status.Token == "" {
		return "", errors.New("the API server answered no token")
	}
	m.tok, m.end = tr.Status.Token, start.Add(mintLifetime)
	return m.tok, nil
}
