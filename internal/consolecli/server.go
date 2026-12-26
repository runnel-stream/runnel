package consolecli

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// LinkTTL is how long a launch link stays valid if nobody opens it.
const LinkTTL = 10 * time.Minute

// CSP allows only this origin and no framing, as the console itself sends;
// inline styles are allowed (React Flow and CodeMirror set them), scripts
// are not.
const CSP = "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; frame-ancestors 'none'"

// CookieName is per port: cookies are not port-scoped, so two consoles open
// at once (two clusters, say) would otherwise overwrite each other's
// session.
func CookieName(port int) string { return "runnel_console_" + strconv.Itoa(port) }

// newSecret returns 32 random bytes, hex-encoded.
func newSecret() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// securityHeaders sets the headers every response carries; the proxy sets
// them again over the console's.
func securityHeaders(h http.Header) {
	h.Set("Content-Security-Policy", CSP)
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Cache-Control", "no-store")
}

// HandlerConfig is what the guarded server needs.
type HandlerConfig struct {
	Port  int              // the port it listens on, for the Host and Origin checks
	Proxy http.Handler     // the console, for every path: it serves the UI and the API
	Now   func() time.Time // default time.Now
}

// Handler is the local server in front of the console: the Host must name
// it (DNS-rebinding guard), a foreign Origin is refused, the browser must
// hold the session cookie, which it gets once by opening the single-use
// launch link (?key=), and no request may come from another site. Everything else goes to the proxy.
type Handler struct {
	cfg     HandlerConfig
	hosts   map[string]bool
	origins map[string]bool
	cookie  string
	session string // the cookie value; never printed, never in a URL

	mu      sync.Mutex
	key     string // current launch key; "" once used
	expires time.Time
}

// NewHandler returns the guarded handler. Call NewLink for the key to put
// in the printed URL.
func NewHandler(cfg HandlerConfig) (*Handler, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	session, err := newSecret()
	if err != nil {
		return nil, err
	}
	p := strconv.Itoa(cfg.Port)
	return &Handler{
		cfg:     cfg,
		hosts:   map[string]bool{"127.0.0.1:" + p: true, "localhost:" + p: true},
		origins: map[string]bool{"http://127.0.0.1:" + p: true, "http://localhost:" + p: true},
		cookie:  CookieName(cfg.Port),
		session: session,
	}, nil
}

// NewLink issues a fresh single-use launch key, valid for LinkTTL, and
// invalidates any earlier one that has not been used.
func (h *Handler) NewLink() (string, error) {
	k, err := newSecret()
	if err != nil {
		return "", err
	}
	h.mu.Lock()
	h.key, h.expires = k, h.cfg.Now().Add(LinkTTL)
	h.mu.Unlock()
	return k, nil
}

// redeem consumes the launch key if it matches and has not expired.
func (h *Handler) redeem(key string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.key == "" || !h.cfg.Now().Before(h.expires) {
		return false
	}
	if subtle.ConstantTimeCompare([]byte(key), []byte(h.key)) != 1 {
		return false
	}
	h.key = ""
	return true
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	securityHeaders(w.Header())
	if !h.hosts[strings.ToLower(r.Host)] {
		http.Error(w, "forbidden: host", http.StatusForbidden)
		return
	}
	if o := r.Header.Get("Origin"); o != "" && !h.origins[strings.ToLower(o)] {
		http.Error(w, "forbidden: cross-origin request", http.StatusForbidden)
		return
	}
	if crossSite(r) {
		http.Error(w, "forbidden: cross-site request", http.StatusForbidden)
		return
	}
	signedIn := h.hasSession(r)
	if r.URL.Query().Has("key") {
		if r.Method != http.MethodGet {
			// Only a GET redeems the key: a HEAD (a link preview, a
			// prefetch) would burn it without the user seeing the page.
			http.Error(w, "unauthorised: open the link in a browser", http.StatusUnauthorized)
			return
		}
		h.login(w, r, signedIn)
		return
	}
	if !signedIn {
		http.Error(w, "unauthorised: open the link runnel console printed", http.StatusUnauthorized)
		return
	}
	h.cfg.Proxy.ServeHTTP(w, r)
}

func (h *Handler) hasSession(r *http.Request) bool {
	c, err := r.Cookie(h.cookie)
	return err == nil && subtle.ConstantTimeCompare([]byte(c.Value), []byte(h.session)) == 1
}

// login trades the launch key for the session cookie and redirects to the
// same URL without the key, so it does not stay in the address bar or the
// history. A browser that already has the session (a reload of the link)
// is just redirected.
func (h *Handler) login(w http.ResponseWriter, r *http.Request, signedIn bool) {
	q := r.URL.Query()
	if !signedIn {
		if !h.redeem(q.Get("key")) {
			http.Error(w, "unauthorised: this link was already used or has expired; press Enter in the terminal running runnel console for a new one", http.StatusUnauthorized)
			return
		}
		http.SetCookie(w, &http.Cookie{
			Name: h.cookie, Value: h.session, Path: "/",
			HttpOnly: true, SameSite: http.SameSiteStrictMode,
		})
	}
	q.Del("key")
	loc := r.URL.EscapedPath()
	if loc == "" || !strings.HasPrefix(loc, "/") || strings.HasPrefix(loc, "//") || strings.HasPrefix(loc, "/\\") {
		loc = "/" // never an open redirect
	}
	if enc := q.Encode(); enc != "" {
		loc += "?" + enc
	}
	w.Header().Set("Location", loc)
	w.WriteHeader(http.StatusSeeOther)
}

// crossSite reports whether the browser says a request came from another
// site or origin, whatever the method: a page elsewhere has no business
// here, not even with a GET (a cross-site GET could still read an SSE
// stream's timing, or burn a launch key). Requests without the header
// (curl, old browsers) pass: they still need the cookie, which
// SameSite=Strict keeps off cross-site requests.
func crossSite(r *http.Request) bool {
	s := r.Header.Get("Sec-Fetch-Site")
	return s != "" && s != "same-origin" && s != "none"
}
