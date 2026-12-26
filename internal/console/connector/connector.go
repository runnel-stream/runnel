package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/hashicorp/yamux"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/platformurl"
)

// The Global Constraints' timings: what a zero Config field means.
const (
	defaultPoll       = 30 * time.Second
	defaultMinBackoff = time.Second
	defaultMaxBackoff = 60 * time.Second
	defaultKeepAlive  = 20 * time.Second

	// resetAfter is how long a tunnel must have lasted for the backoff to
	// start again at MinBackoff.
	resetAfter = 60 * time.Second
	// dialTimeout bounds one WebSocket handshake.
	dialTimeout = 30 * time.Second
	// The loopback listener's limits (console/server's Start), for the
	// requests relayed over the tunnel: readHeaderTimeout bounds the headers
	// of one request, idleTimeout a kept-alive connection between requests,
	// maxHeaderBytes the headers' size. There is no write timeout, as event
	// streams last.
	readHeaderTimeout = 10 * time.Second
	idleTimeout       = 2 * time.Minute
	maxHeaderBytes    = 64 << 10
)

// Config configures a Connector.
type Config struct {
	Reader    client.Reader // mgr.GetAPIReader(): Secrets are never cached
	Namespace string        // --system-namespace
	Handler   http.Handler  // ui.Handler()
	Token     func() string // ui.Token
	Version   string
	Log       *slog.Logger
	// HTTPClient dials the platform; nil is http.DefaultClient's. Either
	// way, redirects are not followed.
	HTTPClient *http.Client
	// Tests shorten these; zero means the Global Constraints' values.
	Poll, MinBackoff, MaxBackoff, KeepAlive time.Duration
}

// Connector dials out to the hosted platform named by the Secret
// names.PlatformSecret and serves the console's handler, through Local,
// over the tunnel: the platform opens a yamux stream per HTTP/1.1
// connection. It reconnects with backoff, and follows the Secret: a
// changed URL or credential, or a deleted Secret, closes the tunnel. It
// runs on the elected leader only.
type Connector struct {
	c   Config
	log *slog.Logger // with component=platform
	raw *slog.Logger // as given; Local adds the component itself
}

// New returns a Connector for c.
func New(c Config) *Connector {
	if c.Poll <= 0 {
		c.Poll = defaultPoll
	}
	if c.MinBackoff <= 0 {
		c.MinBackoff = defaultMinBackoff
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = defaultMaxBackoff
	}
	if c.MaxBackoff < c.MinBackoff {
		c.MaxBackoff = c.MinBackoff
	}
	if c.KeepAlive <= 0 {
		c.KeepAlive = defaultKeepAlive
	}
	raw := c.Log
	if raw == nil {
		raw = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Connector{c: c, log: raw.With("component", "platform"), raw: raw}
}

// NeedLeaderElection is true: only the leader keeps a tunnel.
func (*Connector) NeedLeaderElection() bool { return true }

// platform is what the Secret names.
type platform struct {
	url        string // scheme://host, as platformurl.Base returns it
	origin     string // the same: the frame-ancestors source
	credential string
}

// unusable is a Secret that names no platform to dial: absent, incomplete
// or with an invalid url. Its message is logged, once per change.
type unusable struct{ msg string }

const msgNoPlatform = "no platform configured"

func (e *unusable) Error() string { return e.msg }

// read reads the Secret through the API reader. An *unusable error means
// there is no platform; any other is the API's.
func (c *Connector) read(ctx context.Context) (platform, error) {
	var s corev1.Secret
	err := c.c.Reader.Get(ctx, client.ObjectKey{Namespace: c.c.Namespace, Name: names.PlatformSecret}, &s)
	switch {
	case apierrors.IsNotFound(err):
		return platform{}, &unusable{msgNoPlatform}
	case err != nil:
		return platform{}, err
	}
	// install's checks; the error never quotes the url.
	base, err := platformurl.Base(string(s.Data[names.PlatformKeyURL]))
	if err != nil {
		return platform{}, &unusable{"invalid platform url: " + err.Error()}
	}
	cred := string(s.Data[names.PlatformKeyCredential])
	if cred == "" {
		return platform{}, &unusable{"platform secret has no credential"}
	}
	return platform{url: base, origin: base, credential: cred}, nil
}

// errRefused is a dial the platform answered 401: a bad credential.
var errRefused = errors.New("credential refused")

// Start keeps a tunnel to the platform until ctx ends; it returns nil.
func (c *Connector) Start(ctx context.Context) error {
	backoff := c.c.MinBackoff
	note := ""        // the last Secret problem logged
	refusedCred := "" // the credential of the current streak of 401s
	for ctx.Err() == nil {
		p, err := c.read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			var u *unusable
			msg := "platform secret unreadable"
			if errors.As(err, &u) {
				msg = u.msg
			}
			if msg != note {
				note = msg
				switch {
				case u != nil && msg == msgNoPlatform:
					c.log.Info(msg, "secret", c.c.Namespace+"/"+names.PlatformSecret)
				case u != nil:
					c.log.Warn(msg, "secret", c.c.Namespace+"/"+names.PlatformSecret)
				default:
					c.log.Error(msg, "secret", c.c.Namespace+"/"+names.PlatformSecret, "err", err)
				}
			}
			refusedCred = ""
			sleep(ctx, c.c.Poll)
			continue
		}
		note = ""

		began := time.Now()
		connected, err := c.connect(ctx, p)
		if ctx.Err() != nil {
			break
		}
		var wait time.Duration
		switch {
		case errors.Is(err, errRefused):
			if p.credential != refusedCred {
				refusedCred = p.credential
				c.log.Warn("credential refused; run runnel install with a new --platform-token", "url", p.url)
			}
			wait = jitter(c.c.MaxBackoff)
		case connected:
			refusedCred = ""
			if time.Since(began) >= resetAfter {
				backoff = c.c.MinBackoff
			}
			wait = jitter(backoff)
			backoff = min(2*backoff, c.c.MaxBackoff)
			c.log.Info("platform tunnel closed", "url", p.url, "err", err, "retry", wait.Round(time.Millisecond))
		default:
			wait = jitter(backoff)
			backoff = min(2*backoff, c.c.MaxBackoff)
			c.log.Info("platform dial failed", "url", p.url, "err", err, "retry", wait.Round(time.Millisecond))
		}
		if c.pause(ctx, wait, p) {
			backoff = c.c.MinBackoff // the Secret changed: try it now
		}
	}
	return nil
}

// pause waits d, or until ctx ends, or until the Secret names another
// platform or credential (then it reports true).
func (c *Connector) pause(ctx context.Context, d time.Duration, p platform) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	tick := time.NewTicker(c.c.Poll)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return false
		case <-tick.C:
			if q, err := c.read(ctx); err == nil && q != p {
				return true
			}
		}
	}
}

// connect dials the platform and serves the tunnel until it closes. It
// reports whether the tunnel was established; errRefused is a 401.
func (c *Connector) connect(ctx context.Context, p platform) (bool, error) {
	dctx, cancel := context.WithTimeout(ctx, dialTimeout)
	hc := http.Client{}
	if c.c.HTTPClient != nil {
		hc = *c.c.HTTPClient
	}
	// The credential goes to the Secret's platform only.
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	conn, resp, err := websocket.Dial(dctx, p.url+names.PlatformConnectPath, &websocket.DialOptions{
		HTTPClient: &hc,
		HTTPHeader: http.Header{
			"Authorization":            {"Bearer " + p.credential},
			names.HeaderConsoleVersion: {c.c.Version},
		},
	})
	cancel()
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusUnauthorized {
			return false, errRefused
		}
		return false, err
	}

	cfg := yamux.DefaultConfig()
	cfg.KeepAliveInterval = c.c.KeepAlive
	cfg.LogOutput = nil
	cfg.Logger = slog.NewLogLogger(c.log.Handler(), slog.LevelDebug)
	// NetConn closes the WebSocket when ctx ends.
	sess, err := yamux.Server(websocket.NetConn(ctx, conn, websocket.MessageBinary), cfg)
	if err != nil {
		conn.CloseNow()
		return false, fmt.Errorf("tunnel: %w", err)
	}
	c.log.Info("platform connected", "url", p.url)

	wctx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.watch(wctx, sess, p)
	}()
	srv := &http.Server{
		Handler:           Local(c.c.Handler, c.c.Token, p.origin, c.raw),
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
		ErrorLog:          slog.NewLogLogger(c.log.Handler(), slog.LevelDebug),
	}
	err = srv.Serve(sess) // returns once the session no longer accepts
	_ = srv.Close()
	_ = sess.Close()
	stop()
	wg.Wait()
	return true, err
}

// watch closes sess when ctx ends, or when the Secret, read every Poll,
// is gone or names another platform or credential. A failed read keeps
// the tunnel.
func (c *Connector) watch(ctx context.Context, sess *yamux.Session, p platform) {
	tick := time.NewTicker(c.c.Poll)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = sess.Close()
			return
		case <-sess.CloseChan():
			return
		case <-tick.C:
			q, err := c.read(ctx)
			var u *unusable
			switch {
			case errors.As(err, &u):
				c.log.Info("platform secret gone; closing the tunnel", "reason", u.msg)
			case err == nil && q != p:
				c.log.Info("platform secret changed; closing the tunnel")
			default:
				continue
			}
			_ = sess.Close()
			return
		}
	}
}

// jitter is d ±20%.
func jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*rand.Float64()))
}

// sleep waits d or until ctx ends.
func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
