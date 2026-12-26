package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	"golang.org/x/oauth2/jwt"
	"google.golang.org/api/googleapi"
	iamcredentials "google.golang.org/api/iamcredentials/v1"
	"google.golang.org/api/option"

	"runnel.stream/runnel/api/v1alpha1"
)

// gcpKeyFile is the Secret key of a service-account key file.
const gcpKeyFile = "key.json"

// scopeCloudPlatform is the scope of a gcp need that names none, and of
// the broker's own token for impersonation.
const scopeCloudPlatform = "https://www.googleapis.com/auth/cloud-platform"

// gcpKeyMinter mints gcp-key: an access token of the service-account key
// in the Secret's key.json, with the need's scopes.
type gcpKeyMinter struct{ src Sources }

func (m *gcpKeyMinter) Mint(ctx context.Context, _ *v1alpha1.Credential, secret map[string][]byte, req MintRequest) (*Minted, error) {
	key, err := keyFile(secret, true)
	if err != nil {
		return nil, err
	}
	conf, err := m.src.jwtConfig(key.raw, scopesOf(req))
	if err != nil {
		return nil, err
	}
	tok, err := conf.TokenSource(m.src.oauthContext(ctx)).Token()
	if err != nil {
		return nil, tokenError("google token", err)
	}
	return &Minted{Token: tok.AccessToken, ServiceAccountEmail: key.ClientEmail, ProjectID: key.ProjectID, Expiry: tok.Expiry}, nil
}

// gcpImpersonateMinter mints gcp-impersonate: an access token of
// spec.source.serviceAccount, generated with the broker's own identity
// (the Secret's key.json if there is one, else the broker pod's
// Application Default Credentials).
type gcpImpersonateMinter struct {
	src Sources

	mu  sync.Mutex
	adc oauth2.TokenSource // the broker's ADC, once found
}

func (m *gcpImpersonateMinter) Mint(ctx context.Context, cred *v1alpha1.Credential, secret map[string][]byte, req MintRequest) (*Minted, error) {
	target := cred.Spec.Source.ServiceAccount
	if target == "" {
		return nil, permanent("gcp-impersonate needs source.serviceAccount", nil)
	}
	base, err := m.baseTokenSource(ctx, secret)
	if err != nil {
		return nil, err
	}
	opts := []option.ClientOption{option.WithHTTPClient(&http.Client{
		Transport: &oauth2.Transport{Source: base, Base: m.src.HTTPClient.Transport},
		Timeout:   m.src.HTTPClient.Timeout,
	})}
	if m.src.IAMCredentialsEndpoint != "" {
		opts = append(opts, option.WithEndpoint(m.src.IAMCredentialsEndpoint))
	}
	svc, err := iamcredentials.NewService(ctx, opts...)
	if err != nil {
		return nil, transient("iamcredentials: client not made", err)
	}
	resp, err := svc.Projects.ServiceAccounts.GenerateAccessToken("projects/-/serviceAccounts/"+target,
		&iamcredentials.GenerateAccessTokenRequest{Scope: scopesOf(req), Lifetime: fmt.Sprintf("%ds", int(mintLifetime.Seconds()))}).
		Context(ctx).Do()
	if err != nil {
		return nil, iamError(err)
	}
	expiry, err := time.Parse(time.RFC3339, resp.ExpireTime)
	if err != nil {
		return nil, transient("iamcredentials generateAccessToken: answer has no expiry", err)
	}
	return &Minted{Token: resp.AccessToken, ServiceAccountEmail: target, ProjectID: saProject(target), Expiry: expiry}, nil
}

// baseTokenSource is the broker's own identity: secret's key file, or
// ADC.
func (m *gcpImpersonateMinter) baseTokenSource(ctx context.Context, secret map[string][]byte) (oauth2.TokenSource, error) {
	key, err := keyFile(secret, false)
	if err != nil {
		return nil, err
	}
	if key != nil {
		conf, err := m.src.jwtConfig(key.raw, []string{scopeCloudPlatform})
		if err != nil {
			return nil, err
		}
		return conf.TokenSource(m.src.oauthContext(ctx)), nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.adc == nil {
		// Background, not ctx: the token source outlives this mint and
		// refreshes on its own.
		creds, err := google.FindDefaultCredentials(m.src.oauthContext(context.Background()), scopeCloudPlatform)
		if err != nil {
			return nil, permanent("gcp-impersonate: the broker has no Google identity of its own (no key.json, no default credentials)", err)
		}
		m.adc = creds.TokenSource
	}
	return m.adc, nil
}

// serviceAccountKey is what the broker reads of a key file.
type serviceAccountKey struct {
	Type        string `json:"type"`
	ProjectID   string `json:"project_id"`
	ClientEmail string `json:"client_email"`
	raw         []byte
}

// keyFile is secret's key.json; nil when it has none and !required.
func keyFile(secret map[string][]byte, required bool) (*serviceAccountKey, error) {
	raw, ok := secret[gcpKeyFile]
	if !ok || len(raw) == 0 {
		if required {
			return nil, permanent("the Secret has no "+gcpKeyFile, nil)
		}
		return nil, nil
	}
	var k serviceAccountKey
	if err := json.Unmarshal(raw, &k); err != nil || k.Type != "service_account" || k.ClientEmail == "" {
		// Never the decoder's error: it may quote the material.
		return nil, permanent(gcpKeyFile+" is not a service-account key file", nil)
	}
	k.raw = raw
	return &k, nil
}

func (s Sources) jwtConfig(key []byte, scopes []string) (*jwt.Config, error) {
	conf, err := google.JWTConfigFromJSON(key, scopes...)
	if err != nil {
		return nil, permanent(gcpKeyFile+" is not a usable service-account key", nil)
	}
	if s.GoogleTokenURL != "" {
		conf.TokenURL = s.GoogleTokenURL
	}
	return conf, nil
}

// oauthContext is ctx with the Sources' client for oauth2's requests.
func (s Sources) oauthContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, oauth2.HTTPClient, s.HTTPClient)
}

func scopesOf(req MintRequest) []string {
	if len(req.Scopes) == 0 {
		return []string{scopeCloudPlatform}
	}
	return slices.Clone(req.Scopes)
}

// saProject is the project of a service account's e-mail
// name@project.iam.gserviceaccount.com; empty for other e-mails.
func saProject(email string) string {
	_, domain, ok := strings.Cut(email, "@")
	if !ok {
		return ""
	}
	p, ok := strings.CutSuffix(domain, ".iam.gserviceaccount.com")
	if !ok {
		return ""
	}
	return p
}

// tokenError is the SourceError of a failed token request: the OAuth
// error code only (its description may echo the assertion or the key).
func tokenError(what string, err error) error {
	var re *oauth2.RetrieveError
	if errors.As(err, &re) && re.Response != nil {
		code := re.ErrorCode
		if code == "" {
			// The JWT flow leaves the body unparsed.
			var body struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal(re.Body, &body)
			code = body.Error
		}
		return statusError(what, re.Response.StatusCode, oauthCode(code), err)
	}
	return unreachable(what, err)
}

// oauthCode is code if it is an RFC 6749 error code (a word of
// [a-z_]), else empty.
func oauthCode(code string) string {
	if code == "" || len(code) > 64 || strings.ContainsFunc(code, func(r rune) bool { return (r < 'a' || r > 'z') && r != '_' }) {
		return ""
	}
	return code
}

// iamError is the SourceError of a failed generateAccessToken: the
// status the API names (PERMISSION_DENIED, NOT_FOUND, ...), never its
// message.
func iamError(err error) error {
	const what = "iamcredentials generateAccessToken"
	var ge *googleapi.Error
	if !errors.As(err, &ge) {
		var re *oauth2.RetrieveError
		if errors.As(err, &re) {
			return tokenError("gcp-impersonate: broker's own google token", err)
		}
		return unreachable(what, err)
	}
	var body struct {
		Error struct {
			Status string `json:"status"`
		} `json:"error"`
	}
	_ = json.Unmarshal([]byte(ge.Body), &body)
	status := body.Error.Status
	if strings.ContainsFunc(status, func(r rune) bool { return (r < 'A' || r > 'Z') && r != '_' }) || len(status) > 64 {
		status = ""
	}
	return statusError(what, ge.Code, status, err)
}
