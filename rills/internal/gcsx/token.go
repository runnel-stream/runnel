package gcsx

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"syscall"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/auth/credentials"
	"cloud.google.com/go/storage"
)

// tokenError says why there is no token. It hides its cause, which may hold
// what a token server said, and which the storage client would take for a
// passing failure of a request.
type tokenError struct{ reason string }

func (e tokenError) Error() string {
	return "the node's Google credential could not produce a token: " + e.reason
}

var (
	// tokenRE is in the errors of getting a token or finding credentials,
	// which the client's libraries have no common type for.
	tokenRE = regexp.MustCompile(`(?i)fetch token|\b(oauth2(/google)?|auth|credentials|google): |default credentials` +
		`|invalid_(grant|client|scope|rapt|token)|unauthorized_client`)
	expiredRE = regexp.MustCompile(`(?i)invalid_grant|invalid_rapt|expired|revoked`)
	scopeRE   = regexp.MustCompile(`(?i)invalid_scope`)
)

// tokenReason tells why there is no token, without what a server said.
func tokenReason(err error) string {
	const needs = "credentials: {gcp: <name>}"
	var timeout interface{ Timeout() bool }
	switch text := err.Error(); {
	case strings.Contains(text, "could not find default credentials"):
		return "the node has no Google credential; it needs " + needs
	case scopeRE.MatchString(text):
		return "it does not allow the scope devstorage.read_write"
	case expiredRE.MatchString(text):
		return "it has expired or was revoked; renew it"
	case errors.Is(err, syscall.ECONNREFUSED), errors.As(err, &timeout) && timeout.Timeout():
		return "nothing answers where the node gets it; the node has no Google credential if it lacks " + needs
	}
	return "see the node's log lines starting \"credential gcp:\", and whether the Credential is granted to the project; " +
		"the node has no Google credential if it lacks " + needs
}

// tokens gets each token within a time. The libraries wait for a metadata
// server without end.
type tokens struct {
	auth.TokenProvider
	limit time.Duration
}

func (t tokens) Token(ctx context.Context) (*auth.Token, error) {
	tctx, cancel := context.WithTimeout(ctx, t.limit)
	defer cancel()
	tok, err := t.TokenProvider.Token(tctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, tokenError{tokenReason(err)}
	}
	return tok, nil
}

// findCredentials finds the environment's Google credential, each of whose
// tokens is had within limit or not at all. It asks for none yet.
func findCredentials(limit time.Duration) (*auth.Credentials, error) {
	found, err := credentials.DetectDefault(&credentials.DetectOptions{
		Scopes: []string{storage.ScopeReadWrite}, // for a key file; the node's credential has its own
	})
	if err != nil {
		return nil, tokenError{tokenReason(err)}
	}
	return auth.NewCredentials(&auth.CredentialsOptions{
		TokenProvider:          tokens{found, limit},
		JSON:                   found.JSON(),
		ProjectIDProvider:      auth.CredentialsPropertyFunc(found.ProjectID),
		QuotaProjectIDProvider: auth.CredentialsPropertyFunc(found.QuotaProjectID),
		UniverseDomainProvider: auth.CredentialsPropertyFunc(found.UniverseDomain),
	}), nil
}
