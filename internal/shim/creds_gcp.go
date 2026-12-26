package shim

import (
	"net/http"
	"strings"
)

// The GCE metadata server's paths the credential server stands in for
// (GCE_METADATA_HOST, GCE_METADATA_IP and GCE_METADATA_ROOT, the names the
// Google client libraries and the gcloud CLI read): what they read for
// application default credentials on GCE.
const (
	metadataPrefix   = "/computeMetadata/v1/"
	metadataAccounts = "instance/service-accounts/"
	metadataFlavor   = "Metadata-Flavor"
	// metadataScopes is what the scopes path answers. The token itself
	// carries the scopes the node's need asked for, which the shim is not
	// told; the clients only read this to show it.
	metadataScopes = "https://www.googleapis.com/auth/cloud-platform"
	// metadataNumericProject is what project/numeric-project-id answers:
	// a placeholder, not the project's number, which the broker does not
	// know. The gcloud CLI reads it only to tell that it runs on GCE (a
	// number), and the client libraries do not read it.
	metadataNumericProject = "0"
)

// serveGCP answers the metadata paths. As the real server does, it
// answers "/" to anyone (the clients' probe), refuses a request without
// the header Metadata-Flavor: Google, and refuses one that carries
// X-Forwarded-For (a request relayed by a proxy).
func (cs *credServer) serveGCP(w http.ResponseWriter, r *http.Request, e *credEntry) {
	w.Header().Set(metadataFlavor, "Google")
	if r.Header.Get("X-Forwarded-For") != "" {
		http.Error(w, "a request with X-Forwarded-For is refused", http.StatusForbidden)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "only GET", http.StatusMethodNotAllowed)
		return
	}
	if r.URL.Path == "/" {
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Header.Get(metadataFlavor) != "Google" {
		http.Error(w, `missing required header "Metadata-Flavor": "Google"`, http.StatusForbidden)
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, metadataPrefix)
	if rest == metadataAccounts || rest == "instance/service-accounts" {
		cs.serveGCPWith(w, r, e, func(m *minted) {
			writeText(w, "default/\n"+m.ServiceAccountEmail+"/\n")
		})
		return
	}
	if rest == "project/numeric-project-id" {
		cs.serveGCPWith(w, r, e, func(*minted) { writeText(w, metadataNumericProject) })
		return
	}
	if rest == "project/project-id" {
		cs.serveGCPWith(w, r, e, func(m *minted) {
			if m.ProjectID == "" {
				http.NotFound(w, r)
				return
			}
			writeText(w, m.ProjectID)
		})
		return
	}
	acct, item, ok := strings.Cut(strings.TrimPrefix(rest, metadataAccounts), "/")
	if !ok || !strings.HasPrefix(rest, metadataAccounts) {
		http.NotFound(w, r)
		return
	}
	cs.serveGCPWith(w, r, e, func(m *minted) {
		if acct != "default" && (m.ServiceAccountEmail == "" || acct != m.ServiceAccountEmail) {
			http.NotFound(w, r)
			return
		}
		switch item {
		case "token":
			secs := int64(m.Expiry.Sub(cs.clk.Now()).Seconds())
			writeCredJSON(w, http.StatusOK, map[string]any{"access_token": m.Token, "expires_in": secs, "token_type": "Bearer"})
		case "email":
			writeText(w, m.ServiceAccountEmail)
		case "scopes":
			writeText(w, metadataScopes+"\n")
		case "":
			if r.URL.Query().Get("recursive") == "true" {
				writeCredJSON(w, http.StatusOK, map[string]any{"aliases": []string{"default"},
					"email": m.ServiceAccountEmail, "scopes": []string{metadataScopes}})
				return
			}
			writeText(w, "aliases\nemail\nscopes\ntoken\n")
		default:
			http.NotFound(w, r)
		}
	})
}

// serveGCPWith calls serve with the current credential, or answers 503
// with the reason there is none.
func (cs *credServer) serveGCPWith(w http.ResponseWriter, r *http.Request, e *credEntry, serve func(*minted)) {
	m, reason := cs.current(r.Context(), e)
	if m == nil {
		http.Error(w, "credential gcp: "+reason, http.StatusServiceUnavailable)
		return
	}
	serve(m)
}

func writeText(w http.ResponseWriter, s string) {
	w.Header().Set("Content-Type", "application/text")
	_, _ = w.Write([]byte(s))
}
