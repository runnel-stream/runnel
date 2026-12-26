package shim

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"k8s.io/utils/clock"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/tlsutil"
)

// Credential kinds, as pipeline.NeedGCP, NeedAWS and NeedStatic (not
// imported: the shim stays free of the API packages).
const (
	kindGCP    = "gcp"
	kindAWS    = "aws"
	kindStatic = "static"
)

const (
	// credRefreshMargin is how long before its expiry a credential is
	// minted again, or half its lifetime if that is shorter.
	credRefreshMargin = 5 * time.Minute
	// A failed mint is tried again after credBackoffMin, doubling up to
	// credBackoffMax; a refusal waits credBackoffMax at once.
	credBackoffMin = time.Second
	credBackoffMax = 30 * time.Second
	// brokerTimeout bounds one mint: longer than the broker's own write
	// timeout (45 s), so that the broker's answer, not ours, ends a slow
	// mint.
	brokerTimeout  = 60 * time.Second
	brokerMintPath = "/v1/mint"
	// maxBrokerAnswer caps what is read of the broker's answer.
	maxBrokerAnswer = 1 << 20
)

// CredentialRef is one credential of the node: its kind and the name of
// the Credential the operator chose for it (names.EnvCredentials holds a
// JSON list of them). Never a value.
type CredentialRef struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// ParseCredentials parses names.EnvCredentials: a JSON list of
// CredentialRef, one per kind (gcp, aws or static), each name usable as a
// file name. Empty: none.
func ParseCredentials(v string) ([]CredentialRef, error) {
	if strings.TrimSpace(v) == "" {
		return nil, nil
	}
	var refs []CredentialRef
	if err := json.Unmarshal([]byte(v), &refs); err != nil {
		return nil, fmt.Errorf("not a JSON list of {kind, name}: %w", err)
	}
	seen := map[string]bool{}
	for _, r := range refs {
		switch r.Kind {
		case kindGCP, kindAWS, kindStatic:
		default:
			return nil, fmt.Errorf("unknown credential kind %q", r.Kind)
		}
		if seen[r.Kind] {
			return nil, fmt.Errorf("two %s credentials", r.Kind)
		}
		seen[r.Kind] = true
		if !fileName(r.Name) {
			return nil, fmt.Errorf("%s credential name %q is not a file name", r.Kind, r.Name)
		}
	}
	return refs, nil
}

// minted is a credential as the broker gives it: broker.Minted's wire
// form, duplicated here so that the shim does not import the broker.
type minted struct {
	AccessKeyID         string            `json:"accessKeyId,omitzero"`
	SecretAccessKey     string            `json:"secretAccessKey,omitzero"`
	SessionToken        string            `json:"sessionToken,omitzero"`
	Token               string            `json:"token,omitzero"`
	ServiceAccountEmail string            `json:"serviceAccountEmail,omitzero"`
	ProjectID           string            `json:"projectId,omitzero"`
	Values              map[string]string `json:"values,omitempty"`
	Expiry              time.Time         `json:"expiry,omitzero"`
}

// mintRequest is the body of a mint, as broker.readBody takes it.
type mintRequest struct {
	Kind string `json:"kind"`
}

// credServer serves the node's credentials to its program: an AWS
// container-credentials endpoint and a GCE metadata-server stand-in on
// 127.0.0.1, and files. One goroutine per credential mints it from the
// broker and mints it again before it expires.
type credServer struct {
	clk    clock.Clock
	bearer string // the aws endpoint's per-pod secret
	addr   string // 127.0.0.1:<port>
	srv    *http.Server
	broker *brokerClient
	out    io.Writer // the node's log (the shim's stderr)

	tokensDir, credentialsDir string

	entries map[string]*credEntry // by kind
	order   []string              // kinds, as listed

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// credEntry is one credential's state, shared by its refresh loop and the
// handlers.
type credEntry struct {
	ref       CredentialRef
	ready     chan struct{} // closed once the first mint was tried
	readyOnce sync.Once

	mu      sync.Mutex
	cur     *minted
	lastErr string // the reason of the last failure; "" after a success
	logged  string // the failure last logged; "" when none stands
	// fileLogged is the failure to write the token file last logged.
	fileLogged string
	expired    bool // cur expired, its file removed, and that logged
}

// newCredServer starts the credential server of o.Credentials, listening
// on 127.0.0.1, and its refresh loops; nil when there are none.
func newCredServer(o Options) (*credServer, error) {
	if len(o.Credentials) == 0 {
		return nil, nil
	}
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	cs := &credServer{
		clk:            o.credClock,
		bearer:         hex.EncodeToString(secret),
		addr:           ln.Addr().String(),
		broker:         newBrokerClient(o.BrokerAddr, o.CAFile, o.brokerTokenFile),
		out:            o.Stderr,
		tokensDir:      o.tokensDir,
		credentialsDir: o.credentialsDir,
		entries:        map[string]*credEntry{},
	}
	for _, r := range o.Credentials {
		cs.entries[r.Kind] = &credEntry{ref: r, ready: make(chan struct{})}
		cs.order = append(cs.order, r.Kind)
	}
	cs.noteAWSIdentity() // once, before the refresh loops write to the log
	cs.srv = &http.Server{Handler: cs, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = cs.srv.Serve(ln) }()
	ctx, cancel := context.WithCancel(context.Background())
	cs.cancel = cancel
	for _, k := range cs.order {
		cs.wg.Add(1)
		go func(e *credEntry) {
			defer cs.wg.Done()
			cs.refresh(ctx, e)
		}(cs.entries[k])
	}
	return cs, nil
}

// waitFirst waits until every credential's first mint was tried (it may
// have failed: its loop goes on trying), or ctx ends, so that a program
// that reads its files at start finds them.
func (cs *credServer) waitFirst(ctx context.Context) {
	for _, k := range cs.order {
		select {
		case <-cs.entries[k].ready:
		case <-ctx.Done():
			return
		}
	}
}

// close stops the refresh loops and the server.
func (cs *credServer) close() {
	cs.cancel()
	_ = cs.srv.Close()
	cs.wg.Wait()
}

// awsIdentityKeys are the variables that name another AWS identity than
// the node's credential and that the AWS SDKs prefer to the container
// endpoint. A node with an aws credential must act as that credential, so
// its program gets none of them, whether the platform injected them, the
// image has them or the node's env sets them (the shim cannot tell).
// These are the ones known for the Go, Python (botocore), JavaScript and
// Java SDKs and the AWS CLI. AWS_SHARED_CREDENTIALS_FILE and BOTO_CONFIG
// are set to noAWSKeysFile instead (env).
// AWS_CONFIG_FILE is not one: it also carries other settings, and
// credential_process in such a file is a documented way to the credential.
var awsIdentityKeys = []string{
	// Static keys, which come first in every SDK, and their old names.
	"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_CREDENTIAL_EXPIRATION",
	"AWS_ACCESS_KEY", "AWS_SECRET_KEY", "AWS_SECURITY_TOKEN",
	// A web identity, as EKS injects it for service accounts.
	"AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_ROLE_SESSION_NAME",
	// A profile, whose own keys come first.
	"AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_SHARED_CREDENTIALS_FILE",
	// Another container endpoint, or another token for the shim's.
	"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
	// Older key files that botocore still reads before the endpoint.
	"AWS_CREDENTIAL_FILE", "BOTO_CONFIG",
	// A Bedrock API key, which Bedrock clients send instead of signing.
	"AWS_BEARER_TOKEN_BEDROCK",
}

// noAWSKeysFile is the program's AWS_SHARED_CREDENTIALS_FILE and
// BOTO_CONFIG: the clients take it for an empty or a missing file. Without
// the variables they would read ~/.aws/credentials, and botocore
// /etc/boto.cfg and ~/.boto, whose keys come before the endpoint.
const noAWSKeysFile = "/dev/null"

// childEnvKeys are the variables env sets or overrides for kind, plus
// those that would take precedence over them in the clients
// (awsIdentityKeys). For gcp there are none of the latter:
// GOOGLE_APPLICATION_CREDENTIALS, which no platform injects, still wins.
var childEnvKeys = map[string][]string{
	kindAWS: append([]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_AUTHORIZATION_TOKEN"}, awsIdentityKeys...),
	kindGCP: {"GCE_METADATA_HOST", "GCE_METADATA_IP", "GCE_METADATA_ROOT"},
}

// dropEnv reports whether the program's inherited variable key gives way
// to the server's.
func (cs *credServer) dropEnv(key string) bool {
	if cs == nil {
		return false
	}
	for _, k := range cs.order {
		for _, v := range childEnvKeys[k] {
			if v == key {
				return true
			}
		}
	}
	return false
}

// noteAWSIdentity names in the node's log, never with their values, the
// inherited variables that an aws credential takes from the program: the
// awsIdentityKeys as not passed on, the endpoint's own two (which EKS Pod
// Identity injects as well) as replaced. One that has the shim's value
// already is not named; nothing is written when none is left, or the node
// has no aws credential.
func (cs *credServer) noteAWSIdentity() {
	e := cs.entries[kindAWS]
	if e == nil {
		return
	}
	own := map[string]string{}
	for _, kv := range cs.env() {
		k, v, _ := strings.Cut(kv, "=")
		own[k] = v
	}
	var dropped, replaced []string
	for _, k := range childEnvKeys[kindAWS] {
		was, set := os.LookupEnv(k)
		v, given := own[k]
		switch {
		case !set || (given && was == v):
		case slices.Contains(awsIdentityKeys, k):
			dropped = append(dropped, k)
		default:
			replaced = append(replaced, k)
		}
	}
	msg := "the node's own credential is used"
	if len(dropped) > 0 {
		slices.Sort(dropped)
		msg += "; not passed on to the program: " + strings.Join(dropped, ", ")
	}
	if len(replaced) > 0 {
		slices.Sort(replaced)
		msg += "; replaced: " + strings.Join(replaced, ", ")
	}
	if len(dropped)+len(replaced) > 0 {
		cs.say(e, msg)
	}
}

// env is what the program is given to find its credentials.
func (cs *credServer) env() []string {
	if cs == nil {
		return nil
	}
	var env []string
	for _, k := range cs.order {
		switch k {
		case kindAWS:
			env = append(env, "AWS_CONTAINER_CREDENTIALS_FULL_URI=http://"+cs.addr+awsPath,
				"AWS_CONTAINER_AUTHORIZATION_TOKEN="+cs.bearer,
				"AWS_SHARED_CREDENTIALS_FILE="+noAWSKeysFile,
				"BOTO_CONFIG="+noAWSKeysFile)
		case kindGCP:
			// GCE_METADATA_ROOT is the name the gcloud CLI reads (and an
			// older name the Python library still honours).
			env = append(env, "GCE_METADATA_HOST="+cs.addr, "GCE_METADATA_IP="+cs.addr, "GCE_METADATA_ROOT="+cs.addr)
		}
	}
	return env
}

// ServeHTTP routes to the endpoints of the node's kinds.
func (cs *credServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if e := cs.entries[kindAWS]; e != nil && r.URL.Path == awsPath {
		cs.serveAWS(w, r, e)
		return
	}
	if e := cs.entries[kindGCP]; e != nil && (r.URL.Path == "/" || strings.HasPrefix(r.URL.Path, metadataPrefix)) {
		cs.serveGCP(w, r, e)
		return
	}
	http.NotFound(w, r)
}

// current is the credential to serve now, or why there is none: it waits
// for the first mint (until ctx ends) and never gives an expired one.
func (cs *credServer) current(ctx context.Context, e *credEntry) (*minted, string) {
	select {
	case <-e.ready:
	case <-ctx.Done():
		return nil, "the request ended before the first mint"
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.cur != nil && (e.cur.Expiry.IsZero() || cs.clk.Now().Before(e.cur.Expiry)) {
		return e.cur, ""
	}
	switch {
	case e.lastErr != "":
		return nil, e.lastErr
	case e.cur != nil:
		return nil, "the credential expired and no new one is minted yet"
	}
	return nil, "no credential minted yet"
}

// note writes the failure reason to the node's log as
// "credential <kind>: <reason>", once per change of reason; e.mu is held.
// Reasons never hold credential values.
func (cs *credServer) note(e *credEntry, reason string) {
	if e.logged == reason {
		return
	}
	e.logged = reason
	cs.say(e, reason)
}

// say writes "credential <kind>: <msg>" to the node's log.
func (cs *credServer) say(e *credEntry, msg string) {
	_, _ = fmt.Fprintf(cs.out, "credential %s: %s\n", e.ref.Kind, msg)
}

// refresh mints e's credential, then again before each expiry, until ctx
// ends. A failure is tried again with backoff while the cached credential
// is served until it expires. A credential without expiry (static values)
// is minted once.
func (cs *credServer) refresh(ctx context.Context, e *credEntry) {
	defer e.markReady()
	if reason := cs.broker.setupErr; reason != "" {
		// Nothing would change by trying again.
		e.mu.Lock()
		e.lastErr = reason
		cs.note(e, reason)
		e.mu.Unlock()
		return
	}
	var backoff time.Duration
	lastReason := ""
	for {
		m, ferr := cs.broker.mint(ctx, e.ref.Kind)
		if ctx.Err() != nil {
			return
		}
		now := cs.clk.Now()
		if ferr == nil {
			ferr = cs.accept(e, m, now)
		}
		var wait time.Duration
		if ferr == nil {
			backoff, lastReason = 0, ""
			if m.Expiry.IsZero() {
				e.markReady()
				return
			}
			life := m.Expiry.Sub(now)
			wait = life - min(credRefreshMargin, life/2)
		} else {
			switch {
			case ferr.permanent:
				backoff = credBackoffMax
			case ferr.reason != lastReason || backoff == 0:
				backoff = credBackoffMin // a new failure starts afresh
			default:
				backoff = min(2*backoff, credBackoffMax)
			}
			if ferr.retryAfter > backoff {
				backoff = min(ferr.retryAfter, credBackoffMax)
			}
			lastReason = ferr.reason
			wait = backoff
			e.mu.Lock()
			e.lastErr = ferr.reason
			cs.note(e, ferr.reason)
			e.mu.Unlock()
		}
		e.markReady()
		if !cs.sleep(ctx, e, now.Add(wait)) {
			return
		}
	}
}

func (e *credEntry) markReady() { e.readyOnce.Do(func() { close(e.ready) }) }

// accept checks m and makes it e's credential, writing its files. A
// static credential whose files cannot be written is a failure.
func (cs *credServer) accept(e *credEntry, m *minted, now time.Time) *mintError {
	if reason := checkMinted(e.ref.Kind, m, now); reason != "" {
		return &mintError{reason: reason}
	}
	err := cs.writeFiles(e.ref, m)
	if err != nil && e.ref.Kind == kindStatic {
		return &mintError{reason: err.Error()}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	switch {
	case err != nil && err.Error() != e.fileLogged:
		cs.say(e, err.Error()) // the endpoints serve it all the same
		e.fileLogged = err.Error()
	case err == nil:
		e.fileLogged = ""
	}
	e.cur, e.lastErr, e.expired = m, "", false
	if e.logged != "" {
		cs.say(e, "minted again")
		e.logged = ""
	}
	return nil
}

// checkMinted is why m is not a credential of kind, valid at now; "" if
// it is.
func checkMinted(kind string, m *minted, now time.Time) string {
	switch kind {
	case kindAWS:
		if m.AccessKeyID == "" || m.SecretAccessKey == "" || m.SessionToken == "" {
			return "the broker's answer lacks aws keys or a session token"
		}
	case kindGCP:
		if m.Token == "" {
			return "the broker's answer lacks an access token"
		}
	case kindStatic:
		if len(m.Values) == 0 {
			return "the broker's answer has no values"
		}
		for k := range m.Values {
			if !fileName(k) {
				return fmt.Sprintf("value %q is not a file name", k)
			}
		}
		if m.Expiry.IsZero() {
			return ""
		}
	}
	switch {
	case m.Expiry.IsZero():
		return "the broker's answer has no expiry"
	case !now.Before(m.Expiry):
		return "the broker gave a credential that has expired already"
	}
	return ""
}

// sleep waits until the clock reaches until, or ctx ends (false). Should
// the cached credential expire first, its token file is removed and that
// logged when it does.
func (cs *credServer) sleep(ctx context.Context, e *credEntry, until time.Time) bool {
	for {
		now := cs.clk.Now()
		e.mu.Lock()
		var expiry time.Time
		if e.cur != nil && !e.expired {
			expiry = e.cur.Expiry
		}
		e.mu.Unlock()
		if !expiry.IsZero() && !now.Before(expiry) {
			cs.expire(e)
			continue
		}
		at := until
		if !expiry.IsZero() && expiry.Before(until) {
			at = expiry
		}
		if !now.Before(at) {
			return true
		}
		t := cs.clk.NewTimer(at.Sub(now))
		select {
		case <-t.C():
		case <-ctx.Done():
			t.Stop()
			return false
		}
		if at.Equal(until) {
			return true
		}
	}
}

// expire marks e's cached credential expired: its token file goes, and
// the node's log says so.
func (cs *credServer) expire(e *credEntry) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.expired = true
	cs.removeTokenFile(e.ref.Kind)
	cs.say(e, "the cached credential expired at "+e.cur.Expiry.UTC().Format(time.RFC3339)+"; none is served until the broker mints one")
}

// mintError is a failed mint: its reason for the node's log, whether
// trying again soon is pointless (a refusal), and the broker's
// Retry-After.
type mintError struct {
	reason     string
	permanent  bool
	retryAfter time.Duration
}

// brokerClient mints from the broker over HTTP(S), verifying it with the
// Runnel CA, with the pod's projected token read again for every mint
// (the kubelet rotates it).
type brokerClient struct {
	url       string // the mint URL
	tokenFile string
	hc        *http.Client
	// setupErr is why no mint can be tried (no address, https without a
	// CA file); "" when it can.
	setupErr string
}

func newBrokerClient(addr, caFile, tokenFile string) *brokerClient {
	b := &brokerClient{tokenFile: tokenFile}
	u, err := url.Parse(addr)
	switch {
	case addr == "":
		b.setupErr = names.EnvBrokerAddr + " is not set"
		return b
	case err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "":
		b.setupErr = fmt.Sprintf("the broker address %q is not an http(s) URL", addr)
		return b
	case u.Scheme == "https" && caFile == "":
		b.setupErr = fmt.Sprintf("the broker address %s is https but %s is not set", addr, names.EnvCAFile)
		return b
	}
	b.url = strings.TrimSuffix(addr, "/") + brokerMintPath
	tr := &http.Transport{
		Proxy:               nil, // the broker is in the cluster
		MaxIdleConns:        2,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
	}
	if u.Scheme == "https" {
		// The bundle is read again for every connection, as the
		// coordinator's dialer does, so a renewed CA is picked up.
		config := tlsutil.ClientConfig(caFile, u.Hostname())
		d := &net.Dialer{Timeout: 10 * time.Second}
		tr.DialTLSContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			cfg, err := config()
			if err != nil {
				return nil, err
			}
			c, err := d.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			tc := tls.Client(c, cfg)
			if err := tc.HandshakeContext(ctx); err != nil {
				_ = c.Close()
				return nil, err
			}
			return tc, nil
		}
	}
	b.hc = &http.Client{Timeout: brokerTimeout, Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return b
}

// mint asks the broker for a credential of kind.
func (b *brokerClient) mint(ctx context.Context, kind string) (*minted, *mintError) {
	tok, err := os.ReadFile(b.tokenFile)
	if err != nil {
		return nil, &mintError{reason: fmt.Sprintf("reading the broker token: %v", err)}
	}
	token := strings.TrimSpace(string(tok))
	if token == "" {
		return nil, &mintError{reason: "the broker token file " + b.tokenFile + " is empty"}
	}
	body, _ := json.Marshal(mintRequest{Kind: kind})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.url, strings.NewReader(string(body)))
	if err != nil {
		return nil, &mintError{reason: err.Error(), permanent: true}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := b.hc.Do(req)
	if err != nil {
		return nil, &mintError{reason: "cannot reach the broker: " + err.Error()}
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBrokerAnswer))
	if err != nil {
		return nil, &mintError{reason: "reading the broker's answer: " + err.Error()}
	}
	if resp.StatusCode == http.StatusOK {
		var m minted
		if json.Unmarshal(data, &m) != nil {
			// The error could quote the body, which holds secrets.
			return nil, &mintError{reason: "the broker's answer is not a credential"}
		}
		return &m, nil
	}
	var e struct {
		Error string `json:"error"`
	}
	msg := http.StatusText(resp.StatusCode)
	if json.Unmarshal(data, &e) == nil && e.Error != "" {
		msg = e.Error
	}
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		// Most likely the kubelet rotating the token: read again next time.
		return nil, &mintError{reason: "the broker did not accept the pod's token: " + msg}
	case http.StatusForbidden:
		return nil, &mintError{reason: "refused: " + msg, permanent: true}
	case http.StatusBadRequest:
		return nil, &mintError{reason: "the broker rejected the request: " + msg, permanent: true}
	case http.StatusServiceUnavailable:
		me := &mintError{reason: "the broker is unavailable: " + msg}
		if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && s > 0 {
			me.retryAfter = time.Duration(s) * time.Second
		}
		return nil, me
	}
	return nil, &mintError{reason: fmt.Sprintf("the broker answered %d: %s", resp.StatusCode, msg)}
}
