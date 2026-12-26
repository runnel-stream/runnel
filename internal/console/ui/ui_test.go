package ui

import (
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/console/server"
)

const token = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// newBareServer is a console Server with nothing registered, its token
// file in a temporary directory.
func newBareServer(t *testing.T) *server.Server {
	t.Helper()
	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte(token+"\n"), 0o600))
	return server.New(server.Config{Addr: "127.0.0.1:0", TokenFile: file, Version: "v-test"})
}

// newServer is a console Server with the embedded UI registered.
func newServer(t *testing.T) http.Handler {
	t.Helper()
	s := newBareServer(t)
	Register(s)
	return s.Handler()
}

// newTestDistServer is a console Server serving testDist as the UI.
func newTestDistServer(t *testing.T) http.Handler {
	t.Helper()
	s := newBareServer(t)
	register(s, testDist)
	return s.Handler()
}

// get sends GET p to h, as the local proxy would; withToken false sends
// no Authorization header.
func get(t *testing.T, h http.Handler, p string, withToken bool) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, p, nil)
	r.Host = "127.0.0.1:8081"
	if withToken {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

// testDist is a built dist/ in miniature.
var testDist = fstest.MapFS{
	"index.html": {Data: []byte(`<!doctype html><link rel="stylesheet" crossorigin href="./assets/index-abc123.css">` +
		`<script type="module" crossorigin src="./assets/index-abc123.js"></script><div id="root"></div>`)},
	"assets/index-abc123.js":   {Data: []byte(`console.log("app")`)},
	"assets/index-abc123.css":  {Data: []byte(`body{}`)},
	"assets/font-abc123.woff2": {Data: []byte("wOF2")},
	"assets/logo-abc123.svg":   {Data: []byte("<svg/>")},
	"assets/x.map":             {Data: []byte(`{}`)},
}

func TestUIServesIndexAtRoot(t *testing.T) {
	for name, h := range map[string]http.Handler{"embedded": newServer(t), "built": newTestDistServer(t)} {
		w := get(t, h, "/", true)
		require.Equal(t, http.StatusOK, w.Code, name)
		require.Equal(t, "text/html; charset=utf-8", w.Header().Get("Content-Type"), name)
		require.Equal(t, "no-cache", w.Header().Get("Cache-Control"), name)
		require.Equal(t, "nosniff", w.Header().Get("X-Content-Type-Options"), name)
		require.Contains(t, w.Header().Get("Content-Security-Policy"), "default-src 'self'", name)
		require.NotEmpty(t, w.Body.String(), name)
	}
	want, err := fs.ReadFile(Files, "index.html")
	require.NoError(t, err)
	require.Equal(t, string(want), get(t, newServer(t), "/", true).Body.String())
	require.Contains(t, get(t, newTestDistServer(t), "/", true).Body.String(), `<div id="root">`)
}

func TestUIBehindGuard(t *testing.T) {
	h := newTestDistServer(t)
	// No token, no page.
	require.Equal(t, http.StatusUnauthorized, get(t, h, "/", false).Code)
	require.Equal(t, http.StatusUnauthorized, get(t, h, "/assets/index-abc123.js", false).Code)

	// The API's routes are not shadowed; the old /next/ is gone.
	require.Equal(t, http.StatusOK, get(t, h, "/api/ping", true).Code)
	require.Equal(t, http.StatusNotFound, get(t, h, "/next/", true).Code)
	require.Equal(t, http.StatusNotFound, get(t, h, "/next", true).Code)
}

func TestUIContentTypes(t *testing.T) {
	h := newTestDistServer(t)
	for p, want := range map[string]string{
		"/":                         "text/html; charset=utf-8",
		"/index.html":               "text/html; charset=utf-8",
		"/assets/index-abc123.js":   "text/javascript; charset=utf-8",
		"/assets/index-abc123.css":  "text/css; charset=utf-8",
		"/assets/font-abc123.woff2": "font/woff2",
		"/assets/logo-abc123.svg":   "image/svg+xml",
	} {
		w := get(t, h, p, true)
		require.Equal(t, http.StatusOK, w.Code, p)
		require.Equal(t, want, w.Header().Get("Content-Type"), p)
	}
}

func TestUIAssetsImmutable(t *testing.T) {
	h := newTestDistServer(t)
	w := get(t, h, "/assets/index-abc123.js", true)
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "public, max-age=31536000, immutable", w.Header().Get("Cache-Control"))
	require.Equal(t, `console.log("app")`, w.Body.String())

	// index.html is revalidated on every load.
	for _, p := range []string{"/", "/index.html"} {
		require.Equal(t, "no-cache", get(t, h, p, true).Header().Get("Cache-Control"), p)
	}
}

func TestUIUnknownExtension404(t *testing.T) {
	// The handler itself: the mux would first redirect /../embed.go.
	h := serveFS(testDist)
	for _, p := range []string{"/assets/x.map", "/../embed.go", "/assets/", "/missing.js", "/ui_test.go", "/nothing"} {
		require.Equal(t, http.StatusNotFound, get(t, h, p, true).Code, p)
	}
}

// The platform serves the console under /c/<slug>/ with the prefix
// stripped: the index must name its assets relatively.
func TestUIThroughPrefix(t *testing.T) {
	for name, srv := range map[string]http.Handler{"embedded": newServer(t), "built": newTestDistServer(t)} {
		h := http.StripPrefix("/c/acme", srv)
		w := get(t, h, "/c/acme/", true)
		require.Equal(t, http.StatusOK, w.Code, name)
		body := w.Body.String()
		require.NotContains(t, body, `src="/`, name)
		require.NotContains(t, body, `href="/`, name)
	}
	h := http.StripPrefix("/c/acme", newTestDistServer(t))
	require.Contains(t, get(t, h, "/c/acme/", true).Body.String(), `src="./assets/index-abc123.js"`)
	w := get(t, h, "/c/acme/assets/index-abc123.js", true)
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "public, max-age=31536000, immutable", w.Header().Get("Cache-Control"))
}

func TestBuiltFalseForPlaceholder(t *testing.T) {
	placeholder := fstest.MapFS{"index.html": {Data: []byte("<!doctype html>\n" + placeholderMarker + "\n<p>UI not built</p>")}}
	require.False(t, built(placeholder))
	require.True(t, built(testDist))
	require.False(t, built(fstest.MapFS{}))
	// Built() reads the embedded dist/, whichever it holds.
	require.NotPanics(t, func() { Built() })
}

// The committed dist/index.html must be the placeholder: a local build
// overwrites it, and that file must never be committed.
func TestCommittedIndexIsPlaceholder(t *testing.T) {
	const file = "internal/console/ui/dist/index.html"
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	if out, err := exec.Command("git", "rev-parse", "--is-inside-work-tree").Output(); err != nil || strings.TrimSpace(string(out)) != "true" {
		t.Skip("not in a git work tree")
	}
	if exec.Command("git", "cat-file", "-e", "HEAD:"+file).Run() != nil {
		t.Skip(file + " is not committed yet")
	}
	out, err := exec.Command("git", "show", "HEAD:"+file).Output()
	require.NoError(t, err)
	require.Contains(t, string(out), placeholderMarker, "the committed %s is a build, not the placeholder", file)
}

// builtFiles is every embedded file of the given extensions, by path; it
// skips the test when dist/ holds the placeholder.
func builtFiles(t *testing.T, exts ...string) map[string]string {
	t.Helper()
	if !Built() {
		t.Skip("dist/ holds the placeholder; run make web")
	}
	out := map[string]string{}
	require.NoError(t, fs.WalkDir(Files, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		for _, e := range exts {
			if path.Ext(p) == e {
				b, err := fs.ReadFile(Files, p)
				out[p] = string(b)
				return err
			}
		}
		return nil
	}))
	require.NotEmpty(t, out, "no built %v", exts)
	return out
}

// The CSP's font-src 'self' has no data:, so a build must not inline
// fonts (Vite's assetsInlineLimit).
func TestBuiltInlinesNoFonts(t *testing.T) {
	for p, body := range builtFiles(t, ".css", ".js") {
		require.NotContains(t, body, "data:font", "%s inlines a font as data:", p)
	}
}

// The built index names only embedded files, relatively.
func TestBuiltIndexRefsEmbedded(t *testing.T) {
	index := builtFiles(t, ".html")["index.html"]
	require.Contains(t, index, `<div id="root">`)
	attr := regexp.MustCompile(`(?i)\b(src|href)\s*=\s*"([^"]*)"`)
	refs := attr.FindAllStringSubmatch(index, -1)
	require.NotEmpty(t, refs)
	for _, m := range refs {
		ref := m[2]
		require.False(t, strings.HasPrefix(ref, "/") || strings.Contains(ref, ":"), "index.html: %s=%q is not relative", m[1], ref)
		_, err := fs.Stat(Files, path.Clean(ref))
		require.NoError(t, err, "index.html: %s=%q is not embedded", m[1], ref)
	}
}

// evalAllowed are the uses of eval( or new Function( a build may hold,
// each an exact snippet (40 bytes either side) with the reason it never
// runs. Empty: the build has none.
var evalAllowed = map[string]string{}

// The CSP has no 'unsafe-inline' or 'unsafe-eval' for scripts: the index
// holds no inline script and no built script evaluates strings.
func TestBuiltNoInlineScriptOrEval(t *testing.T) {
	index := builtFiles(t, ".html")["index.html"]
	script := regexp.MustCompile(`(?is)<script\b([^>]*)>`)
	tags := script.FindAllStringSubmatch(index, -1)
	require.NotEmpty(t, tags, "index.html has no script")
	for _, m := range tags {
		require.Regexp(t, `\bsrc\s*=`, m[1], "index.html has an inline script: %s", m[0])
	}
	require.NotRegexp(t, `(?i)\son[a-z]+\s*=`, index, "index.html has an inline event handler")

	use := regexp.MustCompile(`\b(?:eval|new\s+Function)\s*\(`)
	for p, body := range builtFiles(t, ".js") {
		for _, m := range use.FindAllStringIndex(body, -1) {
			s := body[max(0, m[0]-40):min(len(body), m[1]+40)]
			_, ok := evalAllowed[s]
			require.True(t, ok, "%s evaluates a string: %q", p, s)
		}
	}
}

// foreignAllowed are the absolute URLs a build may name, each with why it
// is inert (never fetched).
var foreignAllowed = map[string]string{
	// XML namespace identifiers React and the canvas use with
	// createElementNS and setAttributeNS.
	"http://www.w3.org/2000/svg":           "SVG namespace identifier",
	"http://www.w3.org/1999/xhtml":         "XHTML namespace identifier",
	"http://www.w3.org/1999/xlink":         "XLink namespace identifier",
	"http://www.w3.org/1998/Math/MathML":   "MathML namespace identifier",
	"http://www.w3.org/XML/1998/namespace": "XML namespace identifier",
	"http://www.w3.org/2000/xmlns/":        "xmlns namespace identifier",
	// Text of error messages, built into a string and thrown or logged.
	"https://react.dev/errors/":                                              "React's minified-error decoder link, in thrown messages",
	"https://${e}flow.dev/error#001":                                         "React Flow's error-help link, in a logged message",
	"https://github.com/date-fns/date-fns/blob/master/docs/unicodeTokens.md": "date-fns' format-token help, in a thrown message",
	// react-router 7 parses relative hrefs against a placeholder base
	// (new URL(href, "http://localhost")); nothing is fetched from it, and
	// the CSP would refuse it.
	"http://localhost": "react-router's placeholder base for URL parsing",
	"https://reactrouter.com/en/main/routers/picking-a-router.": "react-router's help link, in a thrown message",
	"https://github.com/ungap/url-search-params.":               "react-router's polyfill hint, in a logged warning",
	// React Flow's attribution link: the canvases set hideAttribution, so
	// it is never rendered; it would be a plain link, not a fetch.
	"https://reactflow.dev?utm_source=attribution": "React Flow attribution link, hidden by hideAttribution",
}

// The CSP allows only 'self': nothing in the build names another origin
// beyond the inert strings of foreignAllowed.
func TestBuiltNoForeignOrigins(t *testing.T) {
	url := regexp.MustCompile(`(?i)https?://[^\s"'` + "`" + `)<>\\]*`)
	for p, body := range builtFiles(t, ".js", ".css", ".html") {
		for _, u := range url.FindAllString(body, -1) {
			_, ok := foreignAllowed[u]
			require.True(t, ok, "%s names %q", p, u)
		}
		require.NotContains(t, body, "//cdn", p)
	}
}
