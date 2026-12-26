// Package ui is the console's browser UI: the React app in web/, built by
// `make web` (or the Dockerfile's web stage) into dist/, embedded in the
// binary and served at / behind the listener's guard. Without a build,
// dist/ holds a committed placeholder index.html, so `go build` and
// `go test` need no Node. Pages are hash routes (#/...) and every URL the
// app uses is relative (./assets/..., api/...), so it also works under the
// platform's path prefix.
package ui

import (
	"bytes"
	"embed"
	"io/fs"
	"net/http"
	"path"
	"strings"

	"runnel.stream/runnel/internal/console/server"
)

// dist is the UI's build. Without a build it holds only the committed
// placeholder index.html; all: keeps the embed valid whether dist/assets
// exists or not.
//
//go:embed all:dist
var dist embed.FS

// Files is the embedded dist/ directory.
var Files fs.FS = mustSub(dist, "dist")

// placeholderMarker marks the committed index.html that stands in for a
// build, so Go builds and tests work without Node.
const placeholderMarker = "<!-- runnel-ui-placeholder -->"

// contentTypes are the types of the files served; a file of any other
// extension (source maps, say) is not served.
var contentTypes = map[string]string{
	".html":  "text/html; charset=utf-8",
	".js":    "text/javascript; charset=utf-8",
	".css":   "text/css; charset=utf-8",
	".svg":   "image/svg+xml",
	".woff2": "font/woff2",
	".png":   "image/png",
	".ico":   "image/x-icon",
	".json":  "application/json",
}

// Register serves the UI at / on s, behind its guard. The API's routes are
// more specific and keep precedence.
func Register(s *server.Server) { register(s, Files) }

func register(s *server.Server, fsys fs.FS) { s.Handle("GET /", serveFS(fsys)) }

// Built reports whether the embedded dist/ is a real build rather than
// the placeholder.
func Built() bool { return built(Files) }

func built(fsys fs.FS) bool {
	b, err := fs.ReadFile(fsys, "index.html")
	return err == nil && !bytes.Contains(b, []byte(placeholderMarker))
}

// serveFS answers GET /<file> from fsys: index.html for /, a file of a
// known type, else 404. Files under assets/ carry a content hash in their
// name and are cached for good; everything else is revalidated on every
// load (no-cache), so a new console version is picked up at once.
func serveFS(fsys fs.FS) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(path.Clean("/"+r.URL.Path), "/")
		if name == "" {
			name = "index.html"
		}
		ct, ok := contentTypes[path.Ext(name)]
		if !ok {
			http.NotFound(w, r)
			return
		}
		b, err := fs.ReadFile(fsys, name)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		h := w.Header()
		h.Set("Content-Type", ct)
		if strings.HasPrefix(name, "assets/") {
			h.Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			h.Set("Cache-Control", "no-cache")
		}
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(b)
	})
}

func mustSub(fsys fs.FS, dir string) fs.FS {
	sub, err := fs.Sub(fsys, dir)
	if err != nil {
		panic(err)
	}
	return sub
}
